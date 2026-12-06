//! Restore, end to end over HTTP with real git: a session works in a clone
//! with uncommitted changes, is backed up and checkpointed on one "pod", and
//! is rebuilt from the server on another (a fresh Claude config dir).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::server::{AppState, router};
use csess_agent::cli::{ClientArgs, restore_into};
use csess_agent::hydrator::RestoreOptions;
use csess_agent::tailer::{Tailer, TailerConfig};
use object_store::memory::InMemory;

const ID: &str = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";
const TOKEN: &str = "test-token";

async fn start_server() -> (String, Arc<AppState>) {
    let mut state = AppState::new(
        TOKEN.into(),
        Catalog::open_in_memory().unwrap(),
        Arc::new(InMemory::new()),
    );
    // The test remotes are bare repos on disk.
    state.allow_local_remotes = true;
    state.verifier = Some(Arc::new(
        cluster_sessions_server::auth::StaticVerifier::new([("tok-w0", "w0"), ("tok-w1", "w1")]),
    ));
    let state = Arc::new(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), state)
}

fn git(dir: &Path, args: &[&str]) -> String {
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
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

struct World {
    server: String,
    state: Arc<AppState>,
    _tmp: tempfile::TempDir,
    /// Everything lives below it: the allowed restore root.
    base: PathBuf,
    /// The session's working tree (its cwd).
    work: PathBuf,
    /// Claude config dirs of the old and the new pod.
    old_cfg: PathBuf,
    new_cfg: PathBuf,
    transcript: Vec<u8>,
    head: String,
}

/// A pushed `main`, then uncommitted work: an edit, a staged new file and an
/// untracked file. Optionally an unpushed commit first.
async fn world(unpushed_commit: bool) -> World {
    let (server, state) = start_server().await;
    // Not tempdir(): its `.tmpXXXX` name is a dot-folder, which a restore
    // refuses to rebuild a working tree in.
    let tmp = tempfile::Builder::new().prefix("csess").tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    let remote = base.join("remote.git");
    std::fs::create_dir_all(&remote).unwrap();
    git(&remote, &["init", "-q", "--bare", "-b", "main"]);
    let work = base.join("workspace/app");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "-q", "-b", "main"]);
    git(
        &work,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    std::fs::write(work.join("lib.rs"), "fn a() {}\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-q", "-m", "init"]);
    git(&work, &["push", "-q", "origin", "main"]);
    if unpushed_commit {
        std::fs::write(work.join("local.rs"), "fn local() {}\n").unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "not pushed"]);
    }
    let head = git(&work, &["rev-parse", "HEAD"]);
    std::fs::write(work.join("lib.rs"), "fn a() { b() }\n").unwrap();
    std::fs::write(work.join("staged.rs"), "fn s() {}\n").unwrap();
    git(&work, &["add", "staged.rs"]);
    std::fs::write(work.join("notes.md"), "todo\n").unwrap();

    // The old pod: a transcript in that cwd, backed up and checkpointed.
    let old_cfg = base.join("old-pod/.claude");
    let enc = cluster_sessions_proto::paths::encode_project_dir(work.to_str().unwrap());
    let dir = old_cfg.join("projects").join(&enc);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{ID}.jsonl"));
    let cwd = work.to_str().unwrap();
    // A subagent's transcript in the session's folder.
    std::fs::create_dir_all(dir.join(ID).join("subagents")).unwrap();
    std::fs::write(
        dir.join(ID).join("subagents/agent-7.jsonl"),
        b"{\"type\":\"user\",\"message\":{\"content\":\"sub\"}}\n",
    )
    .unwrap();
    let transcript = format!(
        "{{\"type\":\"user\",\"cwd\":\"{cwd}\",\"message\":{{\"content\":\"add b\"}}}}\n\
         {{\"type\":\"assistant\",\"cwd\":\"{cwd}\",\"message\":{{\"model\":\"m\",\"content\":[{{\"type\":\"text\",\"text\":\"done\"}}]}}}}\n\
         {{\"type\":\"agent-name\",\"agentName\":\"add-b\",\"sessionId\":\"{ID}\"}}\n"
    )
    .into_bytes();
    std::fs::write(&path, &transcript).unwrap();
    let mut cfg = TailerConfig::new(server.clone(), "w0".into(), old_cfg.clone());
    cfg.token = Some(TOKEN.into());
    let mut t = Tailer::new(cfg).unwrap();
    t.sync_path(&path).await.unwrap();
    t.sync_all().await.unwrap();
    assert!(t.snapshot_now(&path).await.unwrap());

    World {
        server,
        state,
        new_cfg: base.join("new-pod/.claude"),
        base: base.clone(),
        _tmp: tmp,
        work,
        old_cfg,
        transcript,
        head,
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

fn opts(w: &World, no_git_patch: bool) -> RestoreOptions {
    RestoreOptions {
        no_git_patch,
        roots: vec![w.base.clone()],
        home: None,
        allow_local_remotes: true,
        reassign_owner: false,
    }
}

fn crash_old_pod(w: &World) {
    w.state
        .catalog
        .lock()
        .unwrap()
        .mark_pod_crashed("w0")
        .unwrap();
}

fn restored_transcript(w: &World) -> Vec<u8> {
    let enc = cluster_sessions_proto::paths::encode_project_dir(w.work.to_str().unwrap());
    std::fs::read(
        w.new_cfg
            .join("projects")
            .join(enc)
            .join(format!("{ID}.jsonl")),
    )
    .unwrap()
}

#[tokio::test]
async fn rebuilds_the_tree_and_transcript_on_a_new_pod() {
    let w = world(false).await;
    crash_old_pod(&w);
    // The new pod has neither the repo nor the transcript.
    std::fs::remove_dir_all(&w.work).unwrap();

    let (id, report) = restore_into(
        &client(&w),
        &ID[..8],
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    assert_eq!(id, ID);
    assert_eq!(report.recovery, None, "{:#?}", report.steps);
    // Named after the session, for `--launch`'s terminal.
    assert_eq!(report.session_name.as_deref(), Some("add-b"));

    assert_eq!(git(&w.work, &["rev-parse", "HEAD"]), w.head);
    assert_eq!(git(&w.work, &["symbolic-ref", "--short", "HEAD"]), "main");
    assert_eq!(
        std::fs::read_to_string(w.work.join("lib.rs")).unwrap(),
        "fn a() { b() }\n"
    );
    assert_eq!(
        std::fs::read_to_string(w.work.join("staged.rs")).unwrap(),
        "fn s() {}\n"
    );
    assert_eq!(
        std::fs::read_to_string(w.work.join("notes.md")).unwrap(),
        "todo\n"
    );
    assert_eq!(restored_transcript(&w), w.transcript);
    assert_ne!(w.old_cfg, w.new_cfg);
    // The session's folder came back too.
    let enc = cluster_sessions_proto::paths::encode_project_dir(w.work.to_str().unwrap());
    let sub = w
        .new_cfg
        .join("projects")
        .join(enc)
        .join(ID)
        .join("subagents/agent-7.jsonl");
    assert!(std::fs::read_to_string(sub).unwrap().contains("\"sub\""));
    assert!(
        report
            .steps
            .iter()
            .any(|s| s.contains("restored 1 file(s) of the session's folder")),
        "{:#?}",
        report.steps
    );
}

#[tokio::test]
async fn never_touches_a_dirty_repo_already_there() {
    let w = world(false).await;
    crash_old_pod(&w);
    // Someone else's work in progress at the same path.
    std::fs::write(w.work.join("lib.rs"), "fn mine() {}\n").unwrap();

    let (_, report) = restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(w.work.join("lib.rs")).unwrap(),
        "fn mine() {}\n"
    );
    let saved = report.recovery.expect("uncommitted work saved aside");
    assert!(
        std::fs::read_to_string(&saved)
            .unwrap()
            .contains("fn a() { b() }")
    );
    // notes.md already existed there: kept, not overwritten.
    assert!(
        report
            .steps
            .iter()
            .any(|s| s.contains("kept 1 that already existed")),
        "{:#?}",
        report.steps
    );
    assert_eq!(restored_transcript(&w), w.transcript);
}

#[tokio::test]
async fn unpushed_commits_come_back_from_the_checkpoint() {
    let w = world(true).await;
    crash_old_pod(&w);
    std::fs::remove_dir_all(&w.work).unwrap();

    let (_, report) = restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    assert!(
        report
            .steps
            .iter()
            .any(|s| s.contains("restored 1 unpushed commit")),
        "{:#?}",
        report.steps
    );
    assert_eq!(report.recovery, None, "{:#?}", report.steps);
    // The unpushed commit, the branch at it, and the work on top.
    assert_eq!(git(&w.work, &["rev-parse", "HEAD"]), w.head);
    assert_eq!(git(&w.work, &["symbolic-ref", "--short", "HEAD"]), "main");
    assert_eq!(
        std::fs::read_to_string(w.work.join("local.rs")).unwrap(),
        "fn local() {}\n"
    );
    assert_eq!(
        std::fs::read_to_string(w.work.join("lib.rs")).unwrap(),
        "fn a() { b() }\n"
    );
    assert_eq!(restored_transcript(&w), w.transcript);
}

#[tokio::test]
async fn a_repo_without_a_remote_is_rebuilt_from_its_commits() {
    let w = world(false).await;
    // No remote at all: two local commits, then uncommitted work.
    let lonely = w.work.parent().unwrap().join("lonely");
    std::fs::create_dir_all(&lonely).unwrap();
    git(&lonely, &["init", "-q", "-b", "trunk"]);
    std::fs::write(lonely.join("a.txt"), "one\n").unwrap();
    git(&lonely, &["add", "."]);
    git(&lonely, &["commit", "-q", "-m", "one"]);
    std::fs::write(lonely.join("a.txt"), "two\n").unwrap();
    git(&lonely, &["commit", "-q", "-am", "two"]);
    let head = git(&lonely, &["rev-parse", "HEAD"]);
    std::fs::write(lonely.join("a.txt"), "three\n").unwrap();

    // A second session in that folder, checkpointed on the old pod.
    let id = "11111111-2222-3333-4444-555555555555";
    let cwd = lonely.to_str().unwrap();
    let enc = cluster_sessions_proto::paths::encode_project_dir(cwd);
    let dir = w.old_cfg.join("projects").join(&enc);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{id}.jsonl"));
    std::fs::write(
        &path,
        format!("{{\"type\":\"user\",\"cwd\":\"{cwd}\",\"message\":{{\"content\":\"hi\"}}}}\n"),
    )
    .unwrap();
    let mut cfg = TailerConfig::new(w.server.clone(), "w0".into(), w.old_cfg.clone());
    cfg.token = Some(TOKEN.into());
    let mut t = Tailer::new(cfg).unwrap();
    t.sync_path(&path).await.unwrap();
    assert!(t.snapshot_now(&path).await.unwrap());
    crash_old_pod(&w);
    std::fs::remove_dir_all(&lonely).unwrap();

    let (_, report) = restore_into(
        &client(&w),
        id,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    assert!(
        report
            .steps
            .iter()
            .any(|s| s.contains("rebuilt the repo") && s.contains("2 saved commit")),
        "{:#?}",
        report.steps
    );
    assert_eq!(git(&lonely, &["rev-parse", "HEAD"]), head);
    assert_eq!(git(&lonely, &["symbolic-ref", "--short", "HEAD"]), "trunk");
    assert_eq!(git(&lonely, &["log", "--format=%s"]), "two\none");
    assert_eq!(
        std::fs::read_to_string(lonely.join("a.txt")).unwrap(),
        "three\n"
    );
    assert!(git(&lonely, &["remote"]).is_empty(), "no leftover origin");
}

#[tokio::test]
async fn refuses_a_session_still_live_elsewhere_unless_forced() {
    let w = world(false).await;
    std::fs::remove_dir_all(&w.work).unwrap();
    let err = restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("active on pod w0"), "{err}");
    assert!(!w.work.exists());

    let (_, report) = restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, true),
        true,
    )
    .await
    .unwrap();
    // --no-git-patch: HEAD only.
    assert_eq!(git(&w.work, &["rev-parse", "HEAD"]), w.head);
    assert_eq!(
        std::fs::read_to_string(w.work.join("lib.rs")).unwrap(),
        "fn a() {}\n"
    );
    assert!(report.steps.iter().any(|s| s.contains("--no-git-patch")));
}

#[tokio::test]
async fn restoring_twice_keeps_the_first_transcript() {
    let w = world(false).await;
    crash_old_pod(&w);
    std::fs::remove_dir_all(&w.work).unwrap();
    restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    // Same bytes: left alone.
    let (_, again) = restore_into(
        &client(&w),
        ID,
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap();
    assert!(
        again
            .steps
            .iter()
            .any(|s| s.contains("transcript already in place")),
        "{:#?}",
        again.steps
    );
    assert!(
        again
            .steps
            .iter()
            .any(|s| s.contains("with the session's uncommitted changes")),
        "{:#?}",
        again.steps
    );
    assert_eq!(again.recovery, None);
}

#[tokio::test]
async fn a_pod_restore_takes_the_session_over_but_never_from_a_live_pod() {
    let w = world(false).await;
    std::fs::remove_dir_all(&w.work).unwrap();
    // Pod w1, with its own token, can't even see a session live on w0.
    let mut pod = client(&w);
    pod.token = Some("tok-w1".into());
    let err = restore_into(&pod, ID, "w1", w.new_cfg.clone(), opts(&w, false), true)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("not found"), "{err}");
    assert!(!w.work.exists());

    crash_old_pod(&w);
    restore_into(&pod, ID, "w1", w.new_cfg.clone(), opts(&w, false), false)
        .await
        .unwrap();
    let owner = w.state.catalog.lock().unwrap().owner(ID).unwrap();
    assert_eq!(owner.as_deref(), Some("w1"));
    let history = w.state.catalog.lock().unwrap().pod_history(ID).unwrap();
    assert_eq!(history, ["w0", "w1"]);
}

#[tokio::test]
async fn an_ambiguous_prefix_lists_the_candidates_instead_of_guessing() {
    let w = world(false).await;
    crash_old_pod(&w);
    // Another session sharing the first eight characters, newer.
    let twin = "0d5c3f1e-0000-4000-8000-000000000000";
    w.state
        .catalog
        .lock()
        .unwrap()
        .commit_chunk(&cluster_sessions_server::catalog::ChunkCommit {
            session_id: twin,
            pod_name: "w9",
            node_name: None,
            encoded_cwd: "-w",
            generation: 0,
            offset_start: 0,
            offset_end: 1,
            blob_key: "x",
            meta: &Default::default(),
            owner_slug: None,
            now: chrono::Utc::now(),
        })
        .unwrap();
    let err = restore_into(
        &client(&w),
        &ID[..8],
        "w1",
        w.new_cfg.clone(),
        opts(&w, false),
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(err.contains("matches 2 sessions"), "{err}");
    assert!(err.contains(ID) && err.contains(twin), "{err}");
}
