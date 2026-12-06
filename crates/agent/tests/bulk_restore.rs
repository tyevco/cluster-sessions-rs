//! `csess restore --crashed`: every crashed session at once, newest first,
//! stopping at herdr-cluster's quota and picking up where it stopped.

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::server::{AppState, router};
use csess_agent::bulk::{Launcher, load_pending, restore_crashed};
use csess_agent::cli::{ClientArgs, LaunchError};
use csess_agent::hydrator::RestoreOptions;
use csess_agent::tailer::{Tailer, TailerConfig};
use object_store::memory::InMemory;

const TOKEN: &str = "test-token";
const IDS: [&str; 3] = [
    "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10",
    "1d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e11",
    "2d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e12",
];

struct World {
    server: String,
    _tmp: tempfile::TempDir,
    base: PathBuf,
    new_cfg: PathBuf,
}

/// Three sessions backed up from pod w0, which then crashed.
async fn world() -> World {
    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let server = format!("http://{addr}");

    let tmp = tempfile::Builder::new().prefix("csess").tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let old_cfg = base.join("old-pod/.claude");
    let mut cfg = TailerConfig::new(server.clone(), "w0".into(), old_cfg.clone());
    cfg.token = Some(TOKEN.into());
    let mut t = Tailer::new(cfg).unwrap();
    for (i, id) in IDS.iter().enumerate() {
        let cwd = base.join(format!("workspace/app{i}"));
        let cwd = cwd.to_str().unwrap();
        let enc = cluster_sessions_proto::paths::encode_project_dir(cwd);
        let dir = old_cfg.join("projects").join(enc);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("{id}.jsonl"));
        std::fs::write(
            &path,
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{cwd}\",\"message\":{{\"content\":\"task {i}\"}}}}\n\
                 {{\"type\":\"agent-name\",\"agentName\":\"task-{i}\",\"sessionId\":\"{id}\"}}\n"
            ),
        )
        .unwrap();
        t.sync_path(&path).await.unwrap();
        // Distinct activity times: the newest is restored first.
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    state
        .catalog
        .lock()
        .unwrap()
        .mark_pod_crashed("w0")
        .unwrap();
    World {
        server,
        new_cfg: base.join("new-pod/.claude"),
        base,
        _tmp: tmp,
    }
}

fn client(w: &World) -> ClientArgs {
    ClientArgs {
        server: w.server.clone(),
        token: Some(TOKEN.into()),
        token_file: None,
        pod_name: Some("w1".into()),
    }
}

fn opts(w: &World) -> RestoreOptions {
    RestoreOptions {
        roots: vec![w.base.clone()],
        ..Default::default()
    }
}

/// Starts `room` sessions, then answers like herdr-cluster at quota.
struct FakeHc {
    room: RefCell<usize>,
    started: RefCell<Vec<(String, String)>>,
}

impl FakeHc {
    fn new(room: usize) -> Self {
        Self {
            room: RefCell::new(room),
            started: RefCell::new(Vec::new()),
        }
    }
}

impl Launcher for FakeHc {
    fn start(&self, _cwd: &Path, id: &str, name: &str) -> Result<String, LaunchError> {
        let mut room = self.room.borrow_mut();
        if *room == 0 {
            return Err(LaunchError::Quota(
                "alice has 2 live and 0 starting sessions; at most 2".into(),
            ));
        }
        *room -= 1;
        self.started.borrow_mut().push((id.into(), name.into()));
        Ok(format!("k3s/w1/t{}", self.started.borrow().len()))
    }
}

fn transcript_restored(w: &World, i: usize) -> bool {
    let cwd = w.base.join(format!("workspace/app{i}"));
    let enc = cluster_sessions_proto::paths::encode_project_dir(cwd.to_str().unwrap());
    w.new_cfg
        .join("projects")
        .join(enc)
        .join(format!("{}.jsonl", IDS[i]))
        .exists()
}

#[tokio::test]
async fn restores_every_crashed_session_once() {
    let w = world().await;
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        None,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(r.found, 3);
    assert!(r.failed.is_empty(), "{:?}", r.failed);
    // Newest first, each named after its session.
    let restored: Vec<_> = r.restored.iter().map(|p| p.id.as_str()).collect();
    assert_eq!(restored, [IDS[2], IDS[1], IDS[0]]);
    assert_eq!(r.restored[0].name, "task-2");
    assert!((0..3).all(|i| transcript_restored(&w, i)));
    assert!(r.started.is_empty() && r.pending.is_empty());

    // They are this pod's now, not crashed: a second run finds nothing.
    let again = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        None,
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(again.found, 0);
    assert!(again.restored.is_empty());
}

#[tokio::test]
async fn stops_at_the_quota_and_goes_on_later() {
    let w = world().await;
    let hc = FakeHc::new(1);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        Some(&hc),
        Utc::now(),
    )
    .await
    .unwrap();
    // One started; the second was restored but hit the quota; the third
    // was left crashed.
    assert_eq!(r.started.len(), 1);
    assert_eq!(hc.started.borrow()[0], (IDS[2].into(), "task-2".into()));
    assert!(r.stopped.as_deref().unwrap().contains("at most 2"));
    assert_eq!(r.restored.len(), 2);
    assert_eq!(r.left, 1);
    assert_eq!(r.pending.len(), 1);
    assert_eq!(r.pending[0].id, IDS[1]);
    assert_eq!(load_pending(&w.new_cfg), r.pending);
    assert!(!transcript_restored(&w, 0));

    // Still no room: nothing changes.
    let full = FakeHc::new(0);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        Some(&full),
        Utc::now(),
    )
    .await
    .unwrap();
    assert!(r.started.is_empty() && r.restored.is_empty());
    assert_eq!((r.found, r.left, r.pending.len()), (1, 1, 1));

    // Room again: the waiting one starts first, then the rest.
    let hc = FakeHc::new(10);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        Some(&hc),
        Utc::now(),
    )
    .await
    .unwrap();
    let started: Vec<_> = hc
        .started
        .borrow()
        .iter()
        .map(|(id, _)| id.clone())
        .collect();
    assert_eq!(started, [IDS[1], IDS[0]]);
    assert!(r.stopped.is_none() && r.pending.is_empty());
    assert!(load_pending(&w.new_cfg).is_empty());
    assert!(transcript_restored(&w, 0));

    // And a last run has nothing left to do.
    let hc = FakeHc::new(10);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        None,
        Some(&hc),
        Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(r.found, 0);
    assert!(hc.started.borrow().is_empty());
}

#[tokio::test]
async fn since_limits_it_to_recent_sessions() {
    let w = world().await;
    let later = Utc::now() + chrono::Duration::hours(2);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        Some(Duration::from_secs(3600)),
        None,
        later,
    )
    .await
    .unwrap();
    assert_eq!(r.found, 0);
    let r = restore_crashed(
        &client(&w),
        "w1",
        &w.new_cfg,
        &opts(&w),
        Some(Duration::from_secs(3 * 3600)),
        None,
        later,
    )
    .await
    .unwrap();
    assert_eq!(r.found, 3);
    assert_eq!(r.restored.len(), 3);
}
