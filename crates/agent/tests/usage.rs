//! `GET /v1/usage` over what the tailer backed up: the transcript (its
//! sidechain lines too) and the subagent transcripts in the session's
//! folder, each reply counted once.

use std::sync::Arc;

use cluster_sessions_proto::{UsageGroup, UsageQuery, UsageReport};
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::server::{AppState, router};
use csess_agent::tailer::{Tailer, TailerConfig};
use object_store::memory::InMemory;

const ID: &str = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";
const TOKEN: &str = "test-token";

fn reply(id: &str, model: &str, sidechain: bool, input: u64, output: u64) -> String {
    format!(
        "{{\"type\":\"assistant\",\"isSidechain\":{sidechain},\"timestamp\":\"2026-12-04T10:00:00Z\",\
         \"message\":{{\"id\":\"{id}\",\"model\":\"{model}\",\"usage\":{{\"input_tokens\":{input},\
         \"output_tokens\":{output},\"cache_creation_input_tokens\":100,\"cache_read_input_tokens\":1000}}}}}}\n"
    )
}

async fn usage(server: &str, by: UsageGroup) -> UsageReport {
    reqwest::Client::new()
        .get(format!("{server}/v1/usage"))
        .query(&UsageQuery { since: None, by })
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

#[tokio::test]
async fn sums_transcripts_and_subagents_once_per_reply() {
    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let server = format!("http://{addr}");

    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("projects/-workspace-app");
    std::fs::create_dir_all(dir.join(ID).join("subagents")).unwrap();
    // Two lines of one reply, then a sidechain reply.
    let transcript = format!(
        "{{\"type\":\"user\",\"cwd\":\"/workspace/app\",\"message\":{{\"content\":\"go\"}}}}\n{}{}{}",
        reply("msg_1", "claude-opus-5-5", false, 10, 20),
        reply("msg_1", "claude-opus-5-5", false, 10, 20),
        reply("msg_2", "claude-haiku-4-5", true, 1, 2),
    );
    std::fs::write(dir.join(format!("{ID}.jsonl")), transcript).unwrap();
    std::fs::write(
        dir.join(ID).join("subagents/agent-1.jsonl"),
        reply("msg_3", "claude-haiku-4-5", true, 3, 4),
    )
    .unwrap();

    let mut cfg = TailerConfig::new(server.clone(), "w0".into(), home.path().into());
    cfg.token = Some(TOKEN.into());
    let mut t = Tailer::new(cfg).unwrap();
    t.handshake().await.unwrap();
    t.sync_all().await.unwrap();
    // A second pass uploads nothing new and counts nothing twice.
    t.sync_all().await.unwrap();

    let r = usage(&server, UsageGroup::Model).await;
    assert_eq!(r.total.messages, 3);
    assert_eq!(r.total.sessions, 1);
    assert_eq!(r.total.input_tokens, 14);
    assert_eq!(r.total.output_tokens, 26);
    assert_eq!(r.total.cache_creation_input_tokens, 300);
    assert_eq!(r.total.cache_read_input_tokens, 3000);
    let models: Vec<_> = r
        .rows
        .iter()
        .map(|r| (r.key.as_str(), r.messages))
        .collect();
    // Most tokens first (the cache reads dominate).
    assert_eq!(models, [("claude-haiku-4-5", 2), ("claude-opus-5-5", 1)]);

    let r = usage(&server, UsageGroup::Session).await;
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0].key, ID);
    assert_eq!(r.rows[0].label.as_deref(), Some("go"));
}
