//! Compaction against the real server: many small chunks become one object
//! per stream, downloads stay byte-identical, and backup carries on after.

use std::path::Path;
use std::sync::Arc;

use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::server::{AppState, router};
use csess_agent::tailer::{Tailer, TailerConfig};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;

const ID: &str = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";
const TOKEN: &str = "t";

async fn get(server: &str, path: &str) -> Vec<u8> {
    reqwest::Client::new()
        .get(format!("{server}/v1{path}"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec()
}

async fn objects(store: &InMemory) -> usize {
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .len()
}

fn append(path: &Path, text: &str) {
    use std::io::Write;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
}

#[tokio::test]
async fn quiet_sessions_are_merged_into_one_object_per_stream() {
    let store = Arc::new(InMemory::new());
    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        store.clone(),
    ));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", l.local_addr().unwrap());
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("projects/-w");
    std::fs::create_dir_all(dir.join(ID).join("subagents")).unwrap();
    let t_path = dir.join(format!("{ID}.jsonl"));
    let s_path = dir.join(ID).join("subagents/agent-1.jsonl");
    for i in 0..40 {
        append(
            &t_path,
            &format!(
                "{{\"type\":\"user\",\"cwd\":\"/w\",\"message\":{{\"content\":\"line {i}\"}}}}\n"
            ),
        );
        append(&s_path, &format!("{{\"n\":{i}}}\n"));
    }
    let mut cfg = TailerConfig::new(server.clone(), "p".into(), home.path().into());
    cfg.token = Some(TOKEN.into());
    cfg.max_chunk = 128; // lots of chunks
    let mut t = Tailer::new(cfg).unwrap();
    t.sync_all().await.unwrap();

    let chunks_before = state.catalog.lock().unwrap().chunks(ID, 0).unwrap().len();
    let objects_before = objects(&store).await;
    assert!(chunks_before > 10, "{chunks_before}");

    // Active sessions are left alone.
    assert_eq!(
        cluster_sessions_server::compaction::round(&state, 50)
            .await
            .unwrap(),
        0
    );

    state
        .catalog
        .lock()
        .unwrap()
        .mark_idle(chrono::Utc::now() + chrono::Duration::seconds(1))
        .unwrap();
    assert_eq!(
        cluster_sessions_server::compaction::round(&state, 50)
            .await
            .unwrap(),
        2
    );

    assert_eq!(
        state.catalog.lock().unwrap().chunks(ID, 0).unwrap().len(),
        1
    );
    assert_eq!(
        get(&server, &format!("/sessions/{ID}/transcript")).await,
        std::fs::read(&t_path).unwrap()
    );
    assert_eq!(
        get(
            &server,
            &format!("/sessions/{ID}/file?path=subagents/agent-1.jsonl")
        )
        .await,
        std::fs::read(&s_path).unwrap()
    );
    let objects_after = objects(&store).await;
    assert_eq!(objects_after, 2, "one per stream, from {objects_before}");

    // A second round has nothing to do.
    assert_eq!(
        cluster_sessions_server::compaction::round(&state, 50)
            .await
            .unwrap(),
        0
    );

    // The session resumes: new lines go after the merged object.
    append(
        &t_path,
        "{\"type\":\"user\",\"cwd\":\"/w\",\"message\":{\"content\":\"back\"}}\n",
    );
    t.sync_all().await.unwrap();
    assert_eq!(
        get(&server, &format!("/sessions/{ID}/transcript")).await,
        std::fs::read(&t_path).unwrap()
    );
}

#[tokio::test]
async fn retention_deletes_what_it_drops_from_storage() {
    use cluster_sessions_server::retention::{Policy, round};
    let store = Arc::new(InMemory::new());
    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        store.clone(),
    ));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", l.local_addr().unwrap());
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("projects/-w");
    std::fs::create_dir_all(&dir).unwrap();
    let t_path = dir.join(format!("{ID}.jsonl"));
    append(
        &t_path,
        "{\"type\":\"user\",\"cwd\":\"/w\"}\n{\"type\":\"user\",\"cwd\":\"/w\"}\n",
    );
    let mut cfg = TailerConfig::new(server.clone(), "p".into(), home.path().into());
    cfg.token = Some(TOKEN.into());
    cfg.max_chunk = 32;
    let mut t = Tailer::new(cfg).unwrap();
    t.sync_all().await.unwrap();
    // Rewritten shorter: a new generation; the old one's chunks are dead weight.
    std::fs::write(&t_path, b"{\"type\":\"user\",\"cwd\":\"/w\"}\n").unwrap();
    t.sync_all().await.unwrap();
    let before = objects(&store).await;

    let keep = Policy {
        keep_checkpoints: 20,
        archive_after: None,
        delete_archived_after: None,
    };
    let o = round(&state, keep).await.unwrap();
    assert!(o.old_generation_blobs >= 2, "{o:?}");
    assert_eq!(objects(&store).await, before - o.old_generation_blobs);
    assert_eq!(
        get(&server, &format!("/sessions/{ID}/transcript")).await,
        std::fs::read(&t_path).unwrap()
    );

    // Crashed, archived, then deleted: nothing left anywhere.
    state.catalog.lock().unwrap().mark_pod_crashed("p").unwrap();
    let all = Policy {
        keep_checkpoints: 20,
        archive_after: Some(std::time::Duration::ZERO),
        delete_archived_after: Some(std::time::Duration::ZERO),
    };
    let o = round(&state, all).await.unwrap();
    assert_eq!((o.archived, o.deleted_sessions), (1, 1), "{o:?}");
    assert_eq!(objects(&store).await, 0);
}
