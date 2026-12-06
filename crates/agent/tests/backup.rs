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

    // A restarted agent that skipped the handshake starts at 0, gets a
    // duplicate ack, and carries on from the server's position.
    append(&path, &user("/workspace/app", "two"));
    let mut fresh = tailer(&server, "herdr-worker-0", home.path());
    fresh.sync_path(&path).await.unwrap();
    let len = std::fs::metadata(&path).unwrap().len();
    assert!(first.acked_offset < len);
    assert_eq!(fresh.position(&path).unwrap().acked_offset, len);

    // Another pod holding a copy may not write to it: it is told so and
    // stops backing it up, without failing.
    append(&path, &user("/workspace/app", "three"));
    let mut other = tailer(&server, "herdr-worker-1", home.path());
    other.sync_path(&path).await.unwrap();
    other.sync_path(&path).await.unwrap();
    assert_eq!(other.position(&path).unwrap().acked_offset, 0);

    let d = detail(&server).await;
    assert_eq!(d.record.pod_name, "herdr-worker-0");
    assert_eq!(d.record.offset.acked_offset, len);
    assert_eq!(d.pod_history, ["herdr-worker-0"]);
}

#[tokio::test]
async fn ignores_files_outside_sessions() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let enc = home.path().join("projects/-workspace-app");
    std::fs::create_dir_all(enc.join("memory")).unwrap();
    // Claude Code's per-project notes and stray files are not sessions.
    for p in [
        enc.join("memory/notes.md"),
        enc.join("notes.jsonl"),
        enc.join("not-a-uuid/x.jsonl"),
    ] {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        append(&p, "{}\n");
        let mut t = tailer(&server, "herdr-worker-0", home.path());
        t.sync_path(&p).await.unwrap();
        assert_eq!(t.position(&p), None, "{}", p.display());
    }
}

fn git(dir: &Path, args: &[&str]) {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn checkpoints_follow_the_session_working_tree() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let repo = work.path().canonicalize().unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(
        &repo,
        &[
            "remote",
            "add",
            "origin",
            "git@github.com:o/oxide-route.git",
        ],
    );
    std::fs::write(repo.join("lib.rs"), "fn a() {}\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-q", "-m", "init"]);
    let cwd = repo.to_str().unwrap();

    let path = transcript(home.path());
    append(&path, &user(cwd, "start"));
    let mut t = tailer(&server, "herdr-worker-0", home.path());

    // First sync: backed up, and a clean checkpoint taken at once.
    t.sync_path(&path).await.unwrap();
    let d = detail(&server).await;
    assert_eq!(d.checkpoints.len(), 1);
    assert_eq!(
        d.record.repo_remote.as_deref(),
        Some("git@github.com:o/oxide-route.git")
    );
    assert!(d.record.head_commit.is_some());
    assert!(!d.record.has_dirty_patch);

    // More lines and an edit, but the 5-minute timer has not run out.
    std::fs::write(repo.join("lib.rs"), "fn a() { b() }\n").unwrap();
    std::fs::write(repo.join("new.rs"), "fn b() {}\n").unwrap();
    append(&path, &user(cwd, "edit"));
    t.sync_path(&path).await.unwrap();
    assert_eq!(detail(&server).await.checkpoints.len(), 1);

    // `csess snapshot` forces one: now dirty, with both blobs.
    assert!(t.snapshot_now(&path).await.unwrap());
    let d = detail(&server).await;
    assert_eq!(d.checkpoints.len(), 2);
    let newest = &d.checkpoints[0];
    assert!(newest.patch_bytes > 0 && newest.untracked_bytes > 0 && !newest.truncated);
    assert!(d.record.has_dirty_patch);

    // The repo filter finds the session.
    let found: Vec<cluster_sessions_proto::SessionRecord> = reqwest::Client::new()
        .get(format!("{server}/v1/sessions?repo=oxide-route"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
}

#[tokio::test]
async fn sessions_outside_git_get_no_checkpoint() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let plain = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    append(&path, &user(plain.path().to_str().unwrap(), "hi"));
    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.sync_path(&path).await.unwrap();
    assert!(!t.snapshot_now(&path).await.unwrap());
    assert!(detail(&server).await.checkpoints.is_empty());
}

#[tokio::test]
async fn the_server_rejects_bad_checkpoints() {
    use reqwest::multipart::{Form, Part};
    let server = start_server().await;
    let meta = |session: &str, patch_bytes: u64| {
        serde_json::json!({
            "session_id": session, "taken_at": "2026-12-04T20:00:00Z", "cwd": "/w", "repo_root": "/w",
            "repo_remote": null, "branch": null, "head_commit": null,
            "patch_bytes": patch_bytes, "untracked_bytes": 0, "truncated": false
        })
        .to_string()
    };
    let post = |form: Form| {
        let server = server.clone();
        async move {
            reqwest::Client::new()
                .post(format!("{server}/v1/sessions/{ID}/checkpoint"))
                .bearer_auth(TOKEN)
                .multipart(form)
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }
    };
    // Unknown session: 404, nothing stored.
    assert_eq!(post(Form::new().text("meta", meta(ID, 0))).await, 404);

    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    append(&path, &user("/w", "hi"));
    tailer(&server, "p", home.path())
        .sync_path(&path)
        .await
        .unwrap();

    let other = "11111111-2222-3333-4444-555555555555";
    assert_eq!(post(Form::new().text("meta", meta(other, 0))).await, 400);
    // Declared size doesn't match the part.
    let z = zstd::encode_all(&b"diff"[..], 0).unwrap();
    assert_eq!(
        post(
            Form::new()
                .text("meta", meta(ID, 1))
                .part("patch", Part::bytes(z.clone()))
        )
        .await,
        400
    );
    // Not zstd.
    assert_eq!(
        post(
            Form::new()
                .text("meta", meta(ID, 4))
                .part("patch", Part::bytes(b"diff".to_vec()))
        )
        .await,
        400
    );
    assert_eq!(post(Form::new()).await, 400);
    // Fields a restore would hand to git as options, or another transport.
    for (field, value) in [
        ("head_commit", "--upload-pack=touch /tmp/pwned"),
        ("branch", "--orphan"),
        ("repo_remote", "ext::sh -c touch% /tmp/pwned"),
        ("repo_remote", "/srv/local/repo.git"),
        ("repo_root", "/w/../etc"),
    ] {
        let mut m: serde_json::Value = serde_json::from_str(&meta(ID, 0)).unwrap();
        m[field] = value.into();
        assert_eq!(
            post(Form::new().text("meta", m.to_string())).await,
            400,
            "{field} = {value}"
        );
    }
    // A good one.
    let n = z.len() as u64;
    assert_eq!(
        post(
            Form::new()
                .text("meta", meta(ID, n))
                .part("patch", Part::bytes(z))
        )
        .await,
        204
    );
    assert_eq!(detail(&server).await.checkpoints.len(), 1);
}

#[tokio::test]
async fn a_dead_agent_crashes_its_sessions_and_a_live_one_revives_them() {
    use cluster_sessions_proto::SessionStatus;
    use cluster_sessions_server::watcher::sweep;
    use std::time::Duration;

    let state = Arc::new(AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    append(&path, &user("/w", "hi"));
    let daemon = |home: PathBuf| {
        let mut cfg = TailerConfig::new(server.clone(), "herdr-worker-0".into(), home);
        cfg.token = Some(TOKEN.into());
        cfg.heartbeat_every = Duration::from_millis(100);
        cfg.debounce = Duration::from_millis(100);
        tokio::spawn(Tailer::new(cfg).unwrap().run())
    };
    let timeout = Duration::from_millis(600);
    let idle = Duration::from_secs(3600);
    let status = || async { detail(&server).await.record.status };

    let first = daemon(home.path().to_path_buf());
    for _ in 0..50 {
        if detail_opt(&server).await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Heartbeats keep it alive across sweeps.
    tokio::time::sleep(Duration::from_millis(900)).await;
    sweep(&state, timeout, idle).unwrap();
    assert_eq!(status().await, SessionStatus::Active);

    // The agent dies: after the timeout, its session is crashed.
    first.abort();
    tokio::time::sleep(Duration::from_millis(900)).await;
    sweep(&state, timeout, idle).unwrap();
    assert_eq!(status().await, SessionStatus::Crashed);

    // A new agent and a new line bring it back.
    let second = daemon(home.path().to_path_buf());
    append(&path, &user("/w", "back"));
    let mut revived = false;
    for _ in 0..50 {
        if status().await == SessionStatus::Active {
            revived = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    second.abort();
    assert!(revived, "session should be active again");
}

async fn detail_opt(server: &str) -> Option<SessionDetail> {
    let r = reqwest::Client::new()
        .get(format!("{server}/v1/sessions/{ID}"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .ok()?;
    r.status().is_success().then_some(())?;
    r.json().await.ok()
}

async fn server_files(server: &str) -> Vec<cluster_sessions_proto::SessionFile> {
    reqwest::Client::new()
        .get(format!("{server}/v1/sessions/{ID}/files"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn server_file(server: &str, path: &str) -> Vec<u8> {
    reqwest::Client::new()
        .get(format!("{server}/v1/sessions/{ID}/file"))
        .query(&[("path", path)])
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn the_session_folder_is_backed_up_file_by_file() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    let folder = path.with_extension("");
    std::fs::create_dir_all(folder.join("subagents")).unwrap();
    std::fs::create_dir_all(folder.join("tool results")).unwrap();
    let sub = folder.join("subagents/agent-1.jsonl");
    let meta = folder.join("subagents/agent-1.meta.json");
    let out = folder.join("tool results/naïve.txt");

    // A folder file before the transcript exists on the server: skipped for now.
    append(&sub, "{\"type\":\"user\"}\n");
    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.sync_path(&sub).await.unwrap();
    assert_eq!(t.position(&sub).unwrap().acked_offset, 0);

    append(&path, &user("/w", "hi"));
    append(&sub, "{\"type\":\"assistant\",\"partial");
    std::fs::write(&meta, b"{\"description\":\"first\"}").unwrap();
    std::fs::write(&out, vec![7u8; 200]).unwrap();
    t.sync_all().await.unwrap();

    let files = server_files(&server).await;
    let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "subagents/agent-1.jsonl",
            "subagents/agent-1.meta.json",
            "tool results/naïve.txt"
        ]
    );
    // JSON Lines: complete lines only, like the transcript.
    assert_eq!(
        server_file(&server, "subagents/agent-1.jsonl").await,
        b"{\"type\":\"user\"}\n"
    );
    // Other files: whole, wherever they end (200 bytes > the 64-byte test chunk).
    assert_eq!(
        server_file(&server, "tool results/naïve.txt").await,
        vec![7u8; 200]
    );

    // The line completes; a JSON file is rewritten (same length).
    append(&sub, "}\n");
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(&meta, b"{\"description\":\"again\"}").unwrap();
    t.sync_all().await.unwrap();
    assert_eq!(
        server_file(&server, "subagents/agent-1.jsonl").await,
        std::fs::read(&sub).unwrap()
    );
    assert_eq!(
        server_file(&server, "subagents/agent-1.meta.json").await,
        b"{\"description\":\"again\"}"
    );

    // A restarted agent uploads nothing old and stays in step.
    let mut t2 = tailer(&server, "herdr-worker-0", home.path());
    t2.handshake().await.unwrap();
    t2.sync_all().await.unwrap();
    let after: Vec<(String, u64)> = server_files(&server)
        .await
        .into_iter()
        .map(|f| (f.path, f.len))
        .collect();
    assert_eq!(after[0].1, std::fs::metadata(&sub).unwrap().len());
}

#[tokio::test]
async fn a_pod_uses_its_own_token_file_re_read_on_every_request() {
    use cluster_sessions_server::auth::StaticVerifier;
    let mut state = AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    );
    state.verifier = Some(Arc::new(StaticVerifier::new([
        ("projected-1", "herdr-worker-0"),
        ("projected-2", "herdr-worker-0"),
    ])));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(state);
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let home = tempfile::tempdir().unwrap();
    let token_file = home.path().join("token");
    std::fs::write(&token_file, "projected-1\n").unwrap();
    let path = transcript(home.path());
    append(&path, &user("/workspace/app", "one"));
    let mut cfg = TailerConfig::new(server.clone(), "herdr-worker-0".into(), home.path().into());
    cfg.token_file = Some(token_file.clone());
    let mut t = Tailer::new(cfg).unwrap();
    t.handshake().await.unwrap();
    t.sync_path(&path).await.unwrap();

    // The kubelet rotates the token: the next request reads the new one.
    std::fs::write(&token_file, "projected-2").unwrap();
    append(&path, &user("/workspace/app", "two"));
    t.sync_path(&path).await.unwrap();
    let d = detail(&server).await;
    assert_eq!(d.record.pod_name, "herdr-worker-0");
    assert_eq!(d.record.message_count, 2);

    // A stale or foreign token is refused.
    std::fs::write(&token_file, "projected-1-expired").unwrap();
    append(&path, &user("/workspace/app", "three"));
    assert!(t.sync_path(&path).await.is_err());
}

#[tokio::test]
async fn a_folder_in_the_session_folder_is_not_synced_as_a_file() {
    let server = start_server().await;
    let home = tempfile::tempdir().unwrap();
    let path = transcript(home.path());
    append(&path, &user("/w", "hi"));
    let dir = path.with_extension("").join("subagents");
    std::fs::create_dir_all(&dir).unwrap();
    let mut t = tailer(&server, "herdr-worker-0", home.path());
    t.sync_all().await.unwrap();
    // What the watcher reports when Claude Code creates the folder.
    t.sync_path(&dir).await.unwrap();
    assert!(t.position(&dir).is_none());
}
