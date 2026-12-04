//! The tailer against a real server over HTTP: incremental upload, partial
//! lines, agent restart, rewritten transcripts, and a second pod.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use cluster_sessions_proto::{BackupOffset, SessionDetail};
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

fn tailer(server: &str, pod: &str, config_dir: &Path) -> Tailer {
    let mut cfg = TailerConfig::new(server.into(), pod.into(), config_dir.into());
    cfg.token = Some(TOKEN.into());
    cfg.max_chunk = 64; // force several chunks per sync
    Tailer::new(cfg).unwrap()
}

fn transcript(config_dir: &Path) -> PathBuf {
    let dir = config_dir.join("projects/-workspace-app");
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(format!("{ID}.jsonl"))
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

async fn detail(server: &str) -> SessionDetail {
    reqwest::Client::new()
        .get(format!("{server}/v1/sessions/{ID}"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn user(cwd: &str, text: &str) -> String {
    format!(
        "{{\"type\":\"user\",\"cwd\":\"{cwd}\",\"gitBranch\":\"main\",\"isSidechain\":false,\"message\":{{\"content\":\"{text}\"}}}}\n"
    )
}

#[tokio::test]
async fn backs_up_incrementally_and_survives_restarts() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());

    append(&path, &user("/workspace/app", "fix the build"));
    append(
        &path,
        "{\"type\":\"ai-title\",\"aiTitle\":\"Fix the build\"}\n",
    );
    let complete = std::fs::metadata(&path).unwrap().len();
    append(
        &path,
        "{\"type\":\"assistant\",\"message\":{\"model\":\"m1\"",
    );

    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.handshake().await.unwrap();
    t.sync_all().await.unwrap();

    // Everything up to the half-written line is backed up, in several chunks.
    assert_eq!(
        t.position(&path),
        Some(BackupOffset {
            generation: 0,
            acked_offset: complete
        })
    );
    let d = detail(&server).await;
    assert_eq!(d.record.summary.as_deref(), Some("Fix the build"));
    assert_eq!(d.record.cwd, "/workspace/app");
    assert_eq!(d.record.offset.acked_offset, complete);

    // The line completes; only the new bytes go up.
    append(&path, "}}\n");
    t.sync_path(&path).await.unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    assert_eq!(t.position(&path).unwrap().acked_offset, len);
    assert_eq!(detail(&server).await.record.model.as_deref(), Some("m1"));

    // A restarted agent picks up the server's position and uploads nothing old.
    let mut t2 = tailer(&server, "herdr-worker-0", home.path());
    t2.handshake().await.unwrap();
    assert_eq!(t2.position(&path).unwrap().acked_offset, len);
    t2.sync_all().await.unwrap();
    assert_eq!(detail(&server).await.record.message_count, 2);

    // A rewritten (shorter) transcript starts generation 1.
    std::fs::write(&path, user("/workspace/app", "compacted")).unwrap();
    t2.sync_path(&path).await.unwrap();
    let d = detail(&server).await;
    assert_eq!(d.record.offset.generation, 1);
    assert_eq!(
        d.record.offset.acked_offset,
        std::fs::metadata(&path).unwrap().len()
    );
    assert_eq!(d.tail.len(), 1);
}

#[tokio::test]
async fn an_agent_without_state_resumes_from_the_server() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    append(&path, &user("/workspace/app", "one"));

    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.sync_path(&path).await.unwrap();
    let first = t.position(&path).unwrap();

    // A second agent that skipped the handshake starts at 0, gets a
    // duplicate ack, and carries on from the server's position.
    append(&path, &user("/workspace/app", "two"));
    let mut fresh = tailer(&server, "herdr-worker-1", home.path());
    fresh.sync_path(&path).await.unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    assert!(first.acked_offset < len);
    assert_eq!(fresh.position(&path).unwrap().acked_offset, len);

    let d = detail(&server).await;
    assert_eq!(d.record.pod_name, "herdr-worker-1");
    assert_eq!(d.pod_history, ["herdr-worker-0", "herdr-worker-1"]);
}

#[tokio::test]
async fn ignores_files_that_are_not_top_level_transcripts() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let sub = home.path().join(format!("projects/-workspace-app/{ID}"));
    std::fs::create_dir_all(&sub).unwrap();
    let nested = sub.join(format!("{ID}.jsonl"));
    append(&nested, "{}\n");

    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.sync_path(&nested).await.unwrap();
    assert_eq!(t.position(&nested), None);
}
