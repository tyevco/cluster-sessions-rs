//! Stopping the daemon: SIGTERM ends it promptly, and lines written since
//! the last debounce still reach the server.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cluster_sessions_proto::SessionDetail;
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::server::{AppState, router};
use csess_agent::tailer::{Tailer, TailerConfig};
use object_store::memory::InMemory;

const ID: &str = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";
const TOKEN: &str = "test-token";

async fn start_server() -> String {
    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    format!("http://{addr}")
}

fn append(path: &Path, text: &str) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    f.write_all(text.as_bytes()).unwrap();
}

fn user(text: &str) -> String {
    format!(
        "{{\"type\":\"user\",\"cwd\":\"/nonexistent/app\",\"isSidechain\":false,\"message\":{{\"content\":\"{text}\"}}}}\n"
    )
}

async fn acked(server: &str) -> Option<u64> {
    let resp = reqwest::Client::new()
        .get(format!("{server}/v1/sessions/{ID}"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    if !resp.status().is_success() {
        return None;
    }
    let d: SessionDetail = resp.json().await.unwrap();
    Some(d.record.offset.acked_offset)
}

#[tokio::test]
async fn stopping_syncs_what_the_debounce_had_not_yet() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("projects/-nonexistent-app");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{ID}.jsonl"));
    append(&path, &user("one"));
    let first = std::fs::metadata(&path).unwrap().len();

    let mut cfg = TailerConfig::new(server.clone(), "herdr-worker-0".into(), home.path().into());
    cfg.token = Some(TOKEN.into());
    // Neither the debounce nor a rescan fires during the test: only the
    // final sync can upload the second line.
    cfg.debounce = Duration::from_secs(600);
    cfg.rescan_every = Duration::from_secs(600);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(Tailer::new(cfg).unwrap().run_until(async {
        let _ = stop_rx.await;
    }));

    let t0 = Instant::now();
    while acked(&server).await != Some(first) {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "first line never synced"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    append(&path, &user("two"));
    let len = std::fs::metadata(&path).unwrap().len();
    stop_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("run_until returned")
        .unwrap()
        .unwrap();
    assert_eq!(acked(&server).await, Some(len));
}

#[tokio::test]
async fn stopping_before_the_server_answers_returns_at_once() {
    let home = tempfile::tempdir().unwrap();
    // Nothing listens on port 9: the handshake retries forever.
    let cfg = TailerConfig::new(
        "http://127.0.0.1:9".into(),
        "herdr-worker-0".into(),
        home.path().into(),
    );
    let run = Tailer::new(cfg)
        .unwrap()
        .run_until(tokio::time::sleep(Duration::from_millis(300)));
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run_until returned")
        .unwrap();
}

#[cfg(unix)]
#[test]
fn sigterm_stops_the_daemon_promptly() {
    use std::process::{Command, Stdio};

    let home = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_csess-agent"))
        .args(["--server", "http://127.0.0.1:9", "daemon"])
        .env("HOME", home.path())
        .env("CLAUDE_CONFIG_DIR", home.path())
        .env("POD_NAME", "herdr-worker-0")
        .env_remove("CLUSTER_SESSIONS_TOKEN_FILE")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert!(child.try_wait().unwrap().is_none(), "daemon exited early");

    let t0 = Instant::now();
    assert!(
        Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "exit status {status}");
            break;
        }
        if t0.elapsed() > Duration::from_secs(5) {
            let _ = child.kill();
            panic!("still running 5 s after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
