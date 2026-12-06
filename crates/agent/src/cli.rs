//! The `csess` commands. `csess-agent` accepts the same ones plus `daemon`.

use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::{Args, Subcommand};
use cluster_sessions_proto::api::repo_name;
use cluster_sessions_proto::paths::is_uuid;
use cluster_sessions_proto::{SessionDetail, SessionQuery, SessionRecord, SessionStatus};

use cluster_sessions_proto::{
    DEFAULT_MAX_BUNDLE_BYTES, DEFAULT_MAX_PATCH_BYTES, DEFAULT_MAX_UNTRACKED_BYTES,
};

use crate::scan::scan_transcripts;

/// Largest transcript a restore downloads.
const MAX_RESTORE_TRANSCRIPT_BYTES: u64 = 1024 * 1024 * 1024;
/// Largest session-folder file a restore downloads.
const MAX_RESTORE_FILE_BYTES: u64 = 256 * 1024 * 1024;
use crate::tailer::{Tailer, TailerConfig, modified_within};

/// How to reach the server and who this pod is.
#[derive(Debug, Clone, Args)]
pub struct ClientArgs {
    #[arg(
        long,
        env = "CLUSTER_SESSIONS_URL",
        default_value = "http://cluster-sessions-server:9499",
        global = true
    )]
    pub server: String,

    #[arg(
        long,
        env = "CLUSTER_SESSIONS_TOKEN",
        hide_env_values = true,
        global = true
    )]
    pub token: Option<String>,

    /// A file holding the token, re-read on every request (in worker pods:
    /// the projected ServiceAccount token, audience `cluster-sessions`).
    /// Wins over `--token`.
    #[arg(long, env = "CLUSTER_SESSIONS_TOKEN_FILE", global = true)]
    pub token_file: Option<std::path::PathBuf>,

    /// This pod's name. Falls back to `HOSTNAME`.
    #[arg(long, env = "POD_NAME", global = true)]
    pub pod_name: Option<String>,
}

impl ClientArgs {
    pub fn pod_name(&self) -> Option<String> {
        self.pod_name
            .clone()
            .or_else(|| std::env::var("HOSTNAME").ok())
            .filter(|p| !p.is_empty())
    }
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// List sessions across the cluster, most recently active first.
    Ls {
        /// Only crashed sessions (resumable with `csess restore`).
        #[arg(long, conflicts_with = "active")]
        crashed: bool,
        #[arg(long)]
        active: bool,
        /// Repo name, e.g. `oxide-route` (or any remote URL of it).
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        pod: Option<String>,
        /// Text in the summary or working directory.
        #[arg(short, long)]
        query: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: u32,
        #[arg(long)]
        json: bool,
    },
    /// Show one session: pods, cwd, git state, backup offset, last turns.
    Inspect {
        /// A session id, or a unique prefix of one.
        session_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Back up and checkpoint sessions on this pod now (e.g. from a preStop hook).
    Snapshot {
        /// A session id or prefix; left out, every session written to in the
        /// last hour.
        session_id: Option<String>,
    },
    /// Rebuild a session on this pod (working tree + transcript), and
    /// optionally start it. To restore onto another pod, run it there:
    /// `hc run --on k3s --label herdr-cluster/on=<pod> csess restore <id>`.
    Restore {
        /// A session id, or a unique prefix of one.
        #[arg(required_unless_present = "crashed")]
        session_id: Option<String>,
        /// Instead of one session: every crashed session this pod may
        /// restore (its own, and its owner's), newest first. With
        /// --launch it stops at herdr-cluster's session quota; run it
        /// again later to go on.
        #[arg(long, conflicts_with_all = ["session_id", "force", "name"])]
        crashed: bool,
        /// With --crashed: only sessions active within this long (30m, 12h, 7d).
        #[arg(long, conflicts_with = "session_id", value_parser = crate::bulk::parse_duration)]
        since: Option<Duration>,
        /// Refuse unless this is the pod's name (a guard for scripts).
        #[arg(long)]
        target_pod: Option<String>,
        /// Restore the transcript and HEAD only, not uncommitted work.
        #[arg(long)]
        no_git_patch: bool,
        /// Restore even though the session still looks live on another pod.
        #[arg(long)]
        force: bool,
        /// Restore onto a pod of another owner; the session becomes that
        /// owner's (operator token only).
        #[arg(long)]
        reassign_owner: bool,
        /// Then start `claude --resume` in a new terminal on this pod (`hc run`).
        #[arg(long)]
        launch: bool,
        /// The terminal's name with --launch. Default: the session's own name
        /// (its `/rename` title, else its agent name), else `resume-<id>`.
        #[arg(long, requires = "launch")]
        name: Option<String>,
    },
}

pub async fn run(cmd: Command, client: &ClientArgs) -> anyhow::Result<()> {
    match cmd {
        Command::Ls {
            crashed,
            active,
            repo,
            pod,
            query,
            limit,
            json,
        } => {
            let status = if crashed {
                Some(SessionStatus::Crashed)
            } else if active {
                Some(SessionStatus::Active)
            } else {
                None
            };
            let q = SessionQuery {
                status,
                repo,
                branch: None,
                pod,
                q: query,
                limit: Some(limit),
                id_prefix: None,
            };
            let rows = Api::new(client)?.list(&q).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&rows)?);
            } else {
                print!("{}", format_table(&rows, Utc::now()));
            }
            Ok(())
        }
        Command::Inspect { session_id, json } => {
            let api = Api::new(client)?;
            let id = api.resolve(&session_id).await?;
            let d = api.detail(&id, 100).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&d)?);
            } else {
                print!("{}", format_detail(&d, Utc::now()));
            }
            Ok(())
        }
        Command::Snapshot { session_id } => snapshot(client, session_id.as_deref()).await,
        Command::Restore {
            session_id,
            crashed,
            since,
            target_pod,
            no_git_patch,
            force,
            reassign_owner,
            launch,
            name,
        } => {
            if crashed {
                return restore_all_crashed(
                    client,
                    target_pod.as_deref(),
                    since,
                    no_git_patch,
                    reassign_owner,
                    launch,
                )
                .await;
            }
            let session_id = session_id.expect("clap requires it without --crashed");
            restore(
                client,
                &session_id,
                target_pod.as_deref(),
                no_git_patch,
                force,
                reassign_owner,
                launch.then_some(name),
            )
            .await
        }
    }
}

/// `csess snapshot`: runs on the pod that holds the transcripts.
async fn snapshot(client: &ClientArgs, prefix: Option<&str>) -> anyhow::Result<()> {
    let pod = client
        .pod_name()
        .ok_or_else(|| anyhow::anyhow!("set POD_NAME (or HOSTNAME)"))?;
    let mut cfg = TailerConfig::new(client.server.clone(), pod, crate::claude_config_dir()?);
    cfg.token = client.token.clone();
    cfg.token_file = client.token_file.clone();
    let found = scan_transcripts(&cfg.config_dir)?;
    let targets: Vec<_> = match prefix {
        Some(p) => {
            let m: Vec<_> = found
                .into_iter()
                .filter(|f| f.transcript.session_id.starts_with(p))
                .collect();
            anyhow::ensure!(!m.is_empty(), "no session on this pod starts with {p}");
            anyhow::ensure!(
                m.len() == 1,
                "{p} matches {} sessions on this pod; give more of the id",
                m.len()
            );
            m
        }
        None => found
            .into_iter()
            .filter(|f| modified_within(&f.path, Duration::from_secs(3600)))
            .collect(),
    };
    if targets.is_empty() {
        println!("no session on this pod was written to in the last hour");
        return Ok(());
    }

    let mut tailer = Tailer::new(cfg)?;
    tailer.handshake().await?;
    let mut failed = 0;
    for f in targets {
        let id = &f.transcript.session_id;
        match tailer.snapshot_now(&f.path).await {
            Ok(true) => println!("{}  backed up, checkpoint stored", short(id)),
            Ok(false) => println!("{}  backed up, no git repo to checkpoint", short(id)),
            Err(e) => {
                failed += 1;
                eprintln!("{}  failed: {e:#}", short(id));
            }
        }
    }
    anyhow::ensure!(failed == 0, "{failed} session(s) failed");
    Ok(())
}

/// `csess restore`: runs on the pod the session should come back on.
/// `launch`: start it, in a terminal of that name if one is given.
async fn restore(
    client: &ClientArgs,
    prefix: &str,
    target_pod: Option<&str>,
    no_git_patch: bool,
    force: bool,
    reassign_owner: bool,
    launch: Option<Option<String>>,
) -> anyhow::Result<()> {
    let here = client.pod_name().unwrap_or_default();
    if let Some(t) = target_pod {
        anyhow::ensure!(
            t == here,
            "this is pod {here:?}, not {t:?}. Run it there:\n  hc run --on k3s --label herdr-cluster/on={t} csess restore {prefix}"
        );
    }
    let (id, report) = restore_into(
        client,
        prefix,
        &here,
        crate::claude_config_dir()?,
        crate::hydrator::RestoreOptions {
            reassign_owner,
            ..crate::hydrator::RestoreOptions::from_env(no_git_patch)
        },
        force,
    )
    .await?;
    println!(
        "restored {} on {}",
        short(&id),
        if here.is_empty() {
            "this machine"
        } else {
            &here
        }
    );
    for s in &report.steps {
        println!("  {s}");
    }
    let resume = resume_command(&report.cwd, &id);
    match launch {
        Some(name) => {
            let name = name.unwrap_or_else(|| terminal_name(report.session_name.as_deref(), &id));
            match start_resumed(&report.cwd, &id, &name) {
                Ok(started) => println!("started: {started}"),
                Err(e) => anyhow::bail!("{e}\nstart it yourself: {resume}"),
            }
        }
        None => println!("resume it with:\n  {resume}"),
    }
    Ok(())
}

/// `csess restore --crashed`.
async fn restore_all_crashed(
    client: &ClientArgs,
    target_pod: Option<&str>,
    since: Option<Duration>,
    no_git_patch: bool,
    reassign_owner: bool,
    launch: bool,
) -> anyhow::Result<()> {
    let here = client.pod_name().unwrap_or_default();
    if let Some(t) = target_pod {
        anyhow::ensure!(t == here, "this is pod {here:?}, not {t:?}");
    }
    let config_dir = crate::claude_config_dir()?;
    let opts = crate::hydrator::RestoreOptions {
        reassign_owner,
        ..crate::hydrator::RestoreOptions::from_env(no_git_patch)
    };
    let launcher = crate::bulk::HcLauncher;
    let r = crate::bulk::restore_crashed(
        client,
        &here,
        &config_dir,
        &opts,
        since,
        launch.then_some(&launcher as &dyn crate::bulk::Launcher),
        Utc::now(),
    )
    .await?;
    print!("{}", format_bulk(&r, launch));
    if let Some(m) = &r.stopped {
        anyhow::bail!(
            "stopped: herdr-cluster is at quota or capacity ({m}); {} crashed session(s) not \
             restored yet. Run `csess restore --crashed --launch` again when there is room",
            r.left
        );
    }
    anyhow::ensure!(r.failed.is_empty(), "{} session(s) failed", r.failed.len());
    Ok(())
}

fn format_bulk(r: &crate::bulk::BulkReport, launch: bool) -> String {
    let mut out = String::new();
    if r.found == 0 && r.started.is_empty() {
        out.push_str("no crashed sessions to restore\n");
    }
    for p in &r.restored {
        out.push_str(&format!("restored {}  {}\n", short(&p.id), p.name));
        if !launch {
            out.push_str(&format!("  resume: {}\n", resume_command(&p.cwd, &p.id)));
        }
    }
    for (id, how) in &r.started {
        out.push_str(&format!("started  {}  {how}\n", short(id)));
    }
    for (id, e) in &r.failed {
        out.push_str(&format!("failed   {}  {}\n", short(id), one_line(e, 200)));
    }
    if !r.pending.is_empty() {
        out.push_str(&format!(
            "{} restored session(s) wait to be started{}:\n",
            r.pending.len(),
            if launch {
                " when there is room"
            } else {
                " (rerun with --launch)"
            }
        ));
        for p in &r.pending {
            out.push_str(&format!("  {}\n", resume_command(&p.cwd, &p.id)));
        }
    }
    out.push_str(&format!(
        "{} found, {} restored, {} started, {} failed{}\n",
        r.found,
        r.restored.len(),
        r.started.len(),
        r.failed.len(),
        if r.left > 0 {
            format!(", {} left for later", r.left)
        } else {
            String::new()
        }
    ));
    out
}

fn resume_command(cwd: &std::path::Path, id: &str) -> String {
    format!(
        "cd {} && claude --resume {id}",
        shell_quote(&cwd.to_string_lossy())
    )
}

/// Longest terminal name `csess restore` gives.
const MAX_TERMINAL_NAME: usize = 48;

/// The terminal name for a resumed session: Claude Code's name for it,
/// made safe (letters, digits, `.`, `_` and `-`; other runs become one
/// `-`), else `resume-<id8>`.
pub fn terminal_name(session_name: Option<&str>, id: &str) -> String {
    let mut out = String::new();
    for c in session_name.unwrap_or_default().trim().chars() {
        if c.is_ascii_alphanumeric() || "._-".contains(c) {
            out.push(c);
        } else if !out.ends_with('-') {
            out.push('-');
        }
        if out.len() >= MAX_TERMINAL_NAME {
            break;
        }
    }
    let out = out.trim_matches(|c| c == '-' || c == '.');
    if out.is_empty() {
        format!("resume-{}", short(id))
    } else {
        out.to_owned()
    }
}

/// Why `hc run` did not start a resumed session.
#[derive(Debug)]
pub enum LaunchError {
    /// herdr-cluster refused: the owner is at their session quota, or no
    /// worker has room. Starting more now would fail the same way.
    Quota(String),
    Failed(String),
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Quota(m) => write!(f, "herdr-cluster is at quota or capacity: {m}"),
            Self::Failed(m) => write!(f, "hc run failed: {m}"),
        }
    }
}

impl std::error::Error for LaunchError {}

/// Classifies a failed `hc run --json`. herdr-cluster answers with a
/// structured error, printed either as `{"error":{"kind":..,"message":..}}`
/// or in the JSON-RPC shape `{"error":{"code":..,"message":..,"data":{"kind":..,"reason":..}}}`:
///
/// | kind | reason | means | here |
/// |---|---|---|---|
/// | `quota` | | the owner is at their session quota | [`LaunchError::Quota`] |
/// | `unavailable` | `capacity` | no worker had room | [`LaunchError::Quota`] |
/// | `at_capacity` | | the agent link is full | [`LaunchError::Quota`] |
/// | `unavailable` | `offline` | the pod is gone | [`LaunchError::Failed`] |
///
/// Output with no JSON error in it (an older hc) falls back to matching
/// the message text.
pub fn classify_hc_error(stdout: &str, stderr: &str) -> LaunchError {
    for text in [stderr, stdout] {
        if let Some((kind, reason, message)) = json_error(text) {
            let msg = match (&reason, message) {
                (_, Some(m)) => m,
                (Some(r), None) => format!("{kind} ({r})"),
                (None, None) => kind.clone(),
            };
            let quota = matches!(
                (kind.as_str(), reason.as_deref()),
                ("quota" | "at_capacity", _) | ("unavailable", Some("capacity"))
            );
            return if quota {
                LaunchError::Quota(msg)
            } else {
                LaunchError::Failed(format!(
                    "{msg} [{kind}{}]",
                    reason.map(|r| format!("/{r}")).unwrap_or_default()
                ))
            };
        }
    }
    let err = if stderr.trim().is_empty() {
        stdout.trim()
    } else {
        stderr.trim()
    }
    .to_owned();
    if is_quota_text(&err) {
        LaunchError::Quota(err)
    } else {
        LaunchError::Failed(err)
    }
}

/// `(kind, reason, message)` of the first JSON error object in `text`
/// (the whole text, or one of its lines).
fn json_error(text: &str) -> Option<(String, Option<String>, Option<String>)> {
    use serde_json::Value;
    let parse = |t: &str| serde_json::from_str::<Value>(t.trim()).ok();
    let v = parse(text).or_else(|| text.lines().find_map(|l| parse(l).filter(Value::is_object)))?;
    let err = v.get("error").unwrap_or(&v);
    let field = |k: &str| {
        err.get(k)
            .or_else(|| err.get("data").and_then(|d| d.get(k)))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let kind = field("kind")?;
    Some((kind, field("reason"), field("message")))
}

/// Last resort for output that is not JSON: herdr-cluster's quota
/// ("... at most N (finish or kill one first)") and capacity ("cluster at
/// capacity: ...") messages.
fn is_quota_text(stderr: &str) -> bool {
    let e = stderr.to_ascii_lowercase();
    e.contains("quota")
        || e.contains("capacity")
        || (e.contains("at most") && e.contains("session"))
}

/// `hc run --json claude --resume <id>` in a background terminal named
/// `name`, in `cwd`. Returns what hc printed (the terminal's address when
/// the JSON names one).
pub fn start_resumed(cwd: &std::path::Path, id: &str, name: &str) -> Result<String, LaunchError> {
    let out = std::process::Command::new("hc")
        .args([
            "run",
            "--json",
            "--bg",
            // `csess restore --launch` is usually itself started with
            // `hc run`: without this the resumed agent gets SIGHUP the
            // moment this command exits.
            "--outlive-parent",
            "--name",
            name,
            "--cwd",
        ])
        .arg(cwd)
        .args(["claude", "--resume", id])
        .output()
        .map_err(|e| LaunchError::Failed(format!("running hc: {e}")))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    if out.status.success() {
        return Ok(started_address(&stdout));
    }
    Err(classify_hc_error(&stdout, &stderr))
}

/// The terminal `hc run --json` reports, else its output as is.
fn started_address(stdout: &str) -> String {
    let v: Option<serde_json::Value> = serde_json::from_str(stdout.trim()).ok();
    v.as_ref()
        .and_then(|v| v.get("result").unwrap_or(v).as_object().cloned())
        .and_then(|o| {
            ["address", "terminal", "id"]
                .iter()
                .find_map(|k| o.get(*k).and_then(|x| x.as_str()).map(str::to_owned))
        })
        .unwrap_or_else(|| stdout.trim().to_owned())
}

/// Fetches a session from the server and rebuilds it under `config_dir`
/// (Claude Code's config dir) and at its original working directory.
/// `here` is this pod's name, for the "still live elsewhere" guard.
pub async fn restore_into(
    client: &ClientArgs,
    prefix: &str,
    here: &str,
    config_dir: std::path::PathBuf,
    opts: crate::hydrator::RestoreOptions,
    force: bool,
) -> anyhow::Result<(String, crate::hydrator::RestoreReport)> {
    let no_git_patch = opts.no_git_patch;
    let api = Api::new(client)?;
    let id = api.resolve(prefix).await?;
    let d = api.detail(&id, 0).await?;
    let r = &d.record;
    let live = matches!(r.status, SessionStatus::Active | SessionStatus::Idle);
    if live && r.pod_name != here && !force {
        anyhow::bail!(
            "{} is {} on pod {} (last write {} ago). Two copies of one session would diverge; \
             restore it once that pod is gone, or pass --force",
            short(&id),
            r.status.as_str(),
            r.pod_name,
            age(Utc::now(), r.last_active_at)
        );
    }
    // Take it over on the server first: from now on only this pod writes
    // to it. The server refuses while it is live elsewhere (`--force` is
    // honoured for the operator token only).
    api.claim(&id, here, force, opts.reassign_owner).await?;

    let checkpoint = d.checkpoints.first().cloned();
    let want = |n: u64| checkpoint.is_some() && n > 0 && !no_git_patch;
    let patch = if want(checkpoint.as_ref().map_or(0, |c| c.patch_bytes)) {
        api.bytes(
            &format!("/sessions/{id}/checkpoint/patch"),
            DEFAULT_MAX_PATCH_BYTES,
        )
        .await?
    } else {
        None
    };
    let untracked = if want(checkpoint.as_ref().map_or(0, |c| c.untracked_bytes)) {
        api.bytes(
            &format!("/sessions/{id}/checkpoint/untracked"),
            DEFAULT_MAX_UNTRACKED_BYTES,
        )
        .await?
    } else {
        None
    };
    // Unpushed commits are HEAD itself, not uncommitted work: fetched even
    // with --no-git-patch.
    let bundle = match &checkpoint {
        Some(c) if c.bundle_bytes > 0 => {
            api.bytes(
                &format!("/sessions/{id}/checkpoint/bundle"),
                DEFAULT_MAX_BUNDLE_BYTES,
            )
            .await?
        }
        _ => None,
    };
    let transcript = api
        .bytes(
            &format!("/sessions/{id}/transcript"),
            MAX_RESTORE_TRANSCRIPT_BYTES,
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("the server has no transcript for {id}"))?;

    let input = crate::hydrator::RestoreInput {
        record: r.clone(),
        checkpoint,
        transcript,
        patch,
        untracked,
        bundle,
        pinned_remote: d.pinned_remote.clone(),
    };
    let cwd = r.cwd.clone();
    let dir = config_dir.clone();
    let mut report =
        tokio::task::spawn_blocking(move || crate::hydrator::hydrate(&dir, &input, &opts))
            .await??;

    // The session's folder (subagent transcripts, tool output), file by file.
    let files: Vec<cluster_sessions_proto::SessionFile> = api
        .get(&format!("/sessions/{id}/files"), &())
        .await
        .unwrap_or_default();
    let (mut written, mut kept) = (0, 0);
    for f in &files {
        let Some(data) = api
            .bytes(
                &format!("/sessions/{id}/file?path={}", query_escape(&f.path)),
                MAX_RESTORE_FILE_BYTES,
            )
            .await?
        else {
            continue;
        };
        let (cfg, cwd, id2, rel) = (config_dir.clone(), cwd.clone(), id.clone(), f.path.clone());
        let new = tokio::task::spawn_blocking(move || {
            crate::hydrator::write_session_file(&cfg, &cwd, &id2, &rel, &data)
        })
        .await??;
        if new { written += 1 } else { kept += 1 }
    }
    if !files.is_empty() {
        report.steps.push(format!(
            "restored {written} file(s) of the session's folder (subagents, tool output){}",
            if kept > 0 {
                format!(", kept {kept} already there")
            } else {
                String::new()
            }
        ));
    }
    Ok((id, report))
}

/// Percent-encodes a query value.
fn query_escape(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"/._-~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn shell_quote(s: &str) -> String {
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || "/._-".contains(c))
    {
        s.to_owned()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

/// A small client for the server's query endpoints.
pub(crate) struct Api {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
    token_file: Option<std::path::PathBuf>,
}

impl Api {
    pub(crate) fn new(c: &ClientArgs) -> anyhow::Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?,
            base: c.server.trim_end_matches('/').to_owned(),
            token: c.token.clone(),
            token_file: c.token_file.clone(),
        })
    }

    fn authorize(&self, req: reqwest::RequestBuilder) -> anyhow::Result<reqwest::RequestBuilder> {
        crate::authorize(req, self.token.as_deref(), self.token_file.as_deref())
    }

    async fn get<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &impl serde::Serialize,
    ) -> anyhow::Result<T> {
        let req = self.authorize(
            self.http
                .get(format!("{}/v1{path}", self.base))
                .query(query),
        )?;
        let resp = req.send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            anyhow::bail!(
                "not found (a pod sees only its own sessions, and crashed or archived ones)"
            );
        }
        if !status.is_success() {
            anyhow::bail!("{status}: {}", resp.text().await.unwrap_or_default());
        }
        Ok(resp.json().await?)
    }

    /// A raw download of at most `cap` bytes; `None` on 404.
    async fn bytes(&self, path: &str, cap: u64) -> anyhow::Result<Option<Vec<u8>>> {
        let req = self.authorize(
            self.http
                .get(format!("{}/v1{path}", self.base))
                .timeout(Duration::from_secs(300)),
        )?;
        let mut resp = req.send().await?;
        match resp.status() {
            reqwest::StatusCode::NOT_FOUND => Ok(None),
            s if s.is_success() => {
                let mut out = Vec::new();
                while let Some(piece) = resp.chunk().await? {
                    anyhow::ensure!(
                        out.len() as u64 + piece.len() as u64 <= cap,
                        "{path} is larger than {cap} bytes; refusing it"
                    );
                    out.extend_from_slice(&piece);
                }
                Ok(Some(out))
            }
            s => anyhow::bail!("{s}: {}", resp.text().await.unwrap_or_default()),
        }
    }

    /// Moves the session to `pod` (`POST /sessions/{id}/claim`).
    async fn claim(
        &self,
        id: &str,
        pod: &str,
        force: bool,
        reassign_owner: bool,
    ) -> anyhow::Result<SessionRecord> {
        let req = self.authorize(
            self.http
                .post(format!("{}/v1/sessions/{id}/claim", self.base))
                .json(&cluster_sessions_proto::ClaimRequest {
                    pod_name: (!pod.is_empty()).then(|| pod.to_owned()),
                    force,
                    reassign_owner,
                }),
        )?;
        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            anyhow::bail!(
                "the server refused the restore ({status}): {}",
                resp.text().await.unwrap_or_default()
            );
        }
        Ok(resp.json().await?)
    }

    pub(crate) async fn list(&self, q: &SessionQuery) -> anyhow::Result<Vec<SessionRecord>> {
        self.get("/sessions", q).await
    }

    async fn detail(&self, id: &str, tail: usize) -> anyhow::Result<SessionDetail> {
        self.get(&format!("/sessions/{id}"), &[("tail", tail)])
            .await
    }

    /// A full session id from an id or a prefix matching exactly one
    /// session (searched by the server, over every session this caller may
    /// see); an ambiguous prefix lists the candidates.
    async fn resolve(&self, prefix: &str) -> anyhow::Result<String> {
        if is_uuid(prefix) {
            return Ok(prefix.to_ascii_lowercase());
        }
        let prefix = prefix.to_ascii_lowercase();
        anyhow::ensure!(
            !prefix.is_empty() && prefix.chars().all(|c| c.is_ascii_hexdigit() || c == '-'),
            "{prefix:?} is not a session id or a prefix of one"
        );
        let m = self
            .list(&SessionQuery {
                id_prefix: Some(prefix.clone()),
                limit: Some(20),
                ..Default::default()
            })
            .await?;
        match m.as_slice() {
            [one] => Ok(one.session_id.clone()),
            [] => anyhow::bail!("no session starts with {prefix}"),
            many => anyhow::bail!(
                "{prefix} matches {}{} sessions; give the full id:\n{}",
                if many.len() >= 20 { "at least " } else { "" },
                many.len(),
                many.iter()
                    .map(|r| format!(
                        "  {}  {}  {}  {}",
                        r.session_id,
                        r.status.as_str(),
                        r.pod_name,
                        one_line(r.summary.as_deref().unwrap_or(""), 50)
                    ))
                    .collect::<Vec<_>>()
                    .join("\n")
            ),
        }
    }
}

fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

/// `5s`, `12m`, `3h`, `4d`.
fn age(now: DateTime<Utc>, t: DateTime<Utc>) -> String {
    let s = (now - t).num_seconds().max(0);
    match s {
        0..60 => format!("{s}s"),
        60..3600 => format!("{}m", s / 60),
        3600..86400 => format!("{}h", s / 3600),
        _ => format!("{}d", s / 86400),
    }
}

fn one_line(s: &str, max: usize) -> String {
    let flat: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() <= max {
        flat
    } else {
        format!("{}…", flat.chars().take(max - 1).collect::<String>())
    }
}

fn format_table(rows: &[SessionRecord], now: DateTime<Utc>) -> String {
    if rows.is_empty() {
        return "no sessions\n".into();
    }
    let cells: Vec<[String; 7]> = rows
        .iter()
        .map(|r| {
            [
                short(&r.session_id).to_owned(),
                r.status.as_str().to_owned(),
                r.pod_name.clone(),
                r.repo_remote
                    .as_deref()
                    .map(repo_name)
                    .unwrap_or("-")
                    .to_owned(),
                r.branch.clone().unwrap_or_else(|| "-".into()),
                age(now, r.last_active_at),
                one_line(r.summary.as_deref().unwrap_or(""), 60),
            ]
        })
        .collect();
    let head = [
        "SESSION", "STATUS", "POD", "REPO", "BRANCH", "ACTIVE", "SUMMARY",
    ];
    let widths: Vec<usize> = (0..7)
        .map(|i| {
            cells
                .iter()
                .map(|c| c[i].chars().count())
                .chain([head[i].len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut out = String::new();
    let mut line = |c: &[&str]| {
        let mut l = String::new();
        for (i, v) in c.iter().enumerate() {
            if i == 6 {
                l.push_str(v);
            } else {
                l.push_str(&format!("{v:<w$}  ", w = widths[i]));
            }
        }
        out.push_str(l.trim_end());
        out.push('\n');
    };
    line(&head);
    for c in &cells {
        line(&c.each_ref().map(String::as_str));
    }
    out
}

/// A transcript line as a conversation turn, if it is one.
fn turn(line: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    if v.get("isSidechain").and_then(|s| s.as_bool()) == Some(true) {
        return None;
    }
    let content = &v["message"]["content"];
    let (who, parts): (&str, Vec<String>) = match v["type"].as_str()? {
        "user" => match content {
            serde_json::Value::String(s) => ("you", vec![s.clone()]),
            serde_json::Value::Array(a) => (
                "you",
                a.iter()
                    .filter(|p| p["type"] == "text")
                    .filter_map(|p| p["text"].as_str().map(str::to_owned))
                    .collect(),
            ),
            _ => return None,
        },
        "assistant" => (
            "claude",
            content
                .as_array()?
                .iter()
                .filter_map(|p| match p["type"].as_str()? {
                    "text" => p["text"].as_str().map(str::to_owned),
                    "tool_use" => Some(format!("[{}]", p["name"].as_str().unwrap_or("tool"))),
                    _ => None,
                })
                .collect(),
        ),
        _ => return None,
    };
    let text = parts.join(" ");
    (!text.trim().is_empty()).then(|| format!("{who}: {}", one_line(&text, 110)))
}

fn format_detail(d: &SessionDetail, now: DateTime<Utc>) -> String {
    let r = &d.record;
    let mut out = String::new();
    let mut kv = |k: &str, v: String| out.push_str(&format!("{k:<12}{v}\n"));
    kv("session", r.session_id.clone());
    kv(
        "status",
        format!(
            "{} (active {} ago)",
            r.status.as_str(),
            age(now, r.last_active_at)
        ),
    );
    kv(
        "summary",
        one_line(r.summary.as_deref().unwrap_or("-"), 100),
    );
    if let Some(n) = &r.name {
        kv("name", one_line(n, 100));
    }
    kv("cwd", r.cwd.clone());
    kv(
        "pod",
        format!(
            "{}{}",
            r.pod_name,
            r.node_name
                .as_deref()
                .map(|n| format!(" on {n}"))
                .unwrap_or_default()
        ),
    );
    if d.pod_history.len() > 1 {
        kv("pods", d.pod_history.join(" → "));
    }
    kv("repo", r.repo_remote.clone().unwrap_or_else(|| "-".into()));
    kv(
        "git",
        format!(
            "{} @ {}{}",
            r.branch.as_deref().unwrap_or("-"),
            r.head_commit
                .as_deref()
                .map(|h| &h[..h.len().min(12)])
                .unwrap_or("-"),
            if r.has_dirty_patch {
                ", uncommitted work saved"
            } else {
                ""
            }
        ),
    );
    kv("model", r.model.clone().unwrap_or_else(|| "-".into()));
    kv("messages", r.message_count.to_string());
    kv(
        "backup",
        format!(
            "generation {}, {} bytes",
            r.offset.generation, r.offset.acked_offset
        ),
    );
    if !d.checkpoints.is_empty() {
        out.push_str("\ncheckpoints\n");
        for c in d.checkpoints.iter().take(5) {
            let mut flags = Vec::new();
            if c.patch_bytes > 0 {
                flags.push(format!("diff {}", bytes(c.patch_bytes)));
            }
            if c.untracked_bytes > 0 {
                flags.push(format!("untracked {}", bytes(c.untracked_bytes)));
            }
            if c.truncated {
                flags.push("TRUNCATED".into());
            }
            if flags.is_empty() {
                flags.push("clean".into());
            }
            out.push_str(&format!(
                "  {:>4} ago  {}  {}\n",
                age(now, c.taken_at),
                c.head_commit
                    .as_deref()
                    .map(|h| &h[..h.len().min(12)])
                    .unwrap_or("(no commit)"),
                flags.join(", ")
            ));
        }
    }
    let turns: Vec<String> = d.tail.iter().filter_map(|l| turn(l)).collect();
    if !turns.is_empty() {
        out.push_str("\nlast turns\n");
        for t in &turns[turns.len().saturating_sub(5)..] {
            out.push_str(&format!("  {t}\n"));
        }
    }
    out
}

fn bytes(n: u64) -> String {
    match n {
        0..1024 => format!("{n} B"),
        1024..1_048_576 => format!("{:.1} KB", n as f64 / 1024.0),
        _ => format!("{:.1} MB", n as f64 / 1_048_576.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cluster_sessions_proto::BackupOffset;

    fn record(id: &str, summary: &str) -> SessionRecord {
        let t = DateTime::parse_from_rfc3339("2026-12-04T20:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        SessionRecord {
            session_id: id.into(),
            pod_name: "herdr-worker-0".into(),
            node_name: Some("lab-agent-01".into()),
            cwd: "/workspace/app".into(),
            encoded_cwd: "-workspace-app".into(),
            repo_remote: Some("git@github.com:o/oxide-route.git".into()),
            branch: Some("main".into()),
            head_commit: Some("0123456789abcdef0123".into()),
            summary: Some(summary.into()),
            model: Some("claude-opus-5-5".into()),
            message_count: 12,
            status: SessionStatus::Crashed,
            offset: BackupOffset {
                generation: 0,
                acked_offset: 4096,
            },
            has_dirty_patch: true,
            created_at: t,
            last_active_at: t,
            owner_slug: None,
            name: None,
        }
    }

    #[derive(clap::Parser, Debug)]
    struct TestCli {
        #[command(subcommand)]
        cmd: Command,
    }

    fn parse(args: &[&str]) -> Result<Command, clap::Error> {
        use clap::Parser;
        TestCli::try_parse_from(std::iter::once("csess").chain(args.iter().copied())).map(|c| c.cmd)
    }

    #[test]
    fn restore_takes_one_id_or_crashed() {
        use clap::CommandFactory;
        TestCli::command().debug_assert();
        assert!(matches!(
            parse(&["restore", "0d5c"]).unwrap(),
            Command::Restore {
                session_id: Some(_),
                crashed: false,
                ..
            }
        ));
        assert!(matches!(
            parse(&["restore", "--crashed", "--since", "2h", "--launch"]).unwrap(),
            Command::Restore { session_id: None, crashed: true, since: Some(d), launch: true, .. }
                if d == Duration::from_secs(7200)
        ));
        assert!(matches!(
            parse(&["restore", "0d5c", "--launch", "--name", "fix"]).unwrap(),
            Command::Restore { name: Some(n), .. } if n == "fix"
        ));
        // Neither, both, or flags that make no sense together.
        assert!(parse(&["restore"]).is_err());
        assert!(parse(&["restore", "0d5c", "--crashed"]).is_err());
        assert!(parse(&["restore", "0d5c", "--since", "2h"]).is_err());
        assert!(parse(&["restore", "--crashed", "--force"]).is_err());
        assert!(parse(&["restore", "--crashed", "--launch", "--name", "x"]).is_err());
        assert!(parse(&["restore", "0d5c", "--name", "x"]).is_err());
        assert!(parse(&["restore", "--crashed", "--since", "soon"]).is_err());
    }

    #[test]
    fn terminal_names_come_from_the_session() {
        let id = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";
        assert_eq!(terminal_name(Some("fix-the-build"), id), "fix-the-build");
        assert_eq!(
            terminal_name(Some("  Build fixer: v2! "), id),
            "Build-fixer-v2"
        );
        assert_eq!(terminal_name(Some("--../--"), id), "resume-0d5c3f1e");
        assert_eq!(terminal_name(Some(""), id), "resume-0d5c3f1e");
        assert_eq!(terminal_name(None, id), "resume-0d5c3f1e");
        let long = "x".repeat(200);
        assert_eq!(terminal_name(Some(&long), id).len(), MAX_TERMINAL_NAME);
    }

    fn is_quota(e: LaunchError) -> bool {
        matches!(e, LaunchError::Quota(_))
    }

    #[test]
    fn hc_errors_are_classified_by_kind() {
        // Each kind, in both shapes hc prints.
        let quota = r#"{"error":{"kind":"quota","message":"alice has 4 live and 0 starting sessions; at most 4"}}"#;
        let e = classify_hc_error("", quota);
        assert!(
            matches!(&e, LaunchError::Quota(m) if m.contains("at most 4")),
            "{e}"
        );
        let rpc_quota = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"at most 4","data":{"kind":"quota"}}}"#;
        assert!(is_quota(classify_hc_error(rpc_quota, "")));

        let capacity = r#"{"error":{"kind":"unavailable","reason":"capacity","message":"cluster at capacity: no worker"}}"#;
        assert!(is_quota(classify_hc_error("", capacity)));
        let rpc_capacity = r#"{"error":{"code":-32000,"message":"cluster at capacity","data":{"kind":"unavailable","reason":"capacity"}}}"#;
        assert!(is_quota(classify_hc_error("", rpc_capacity)));

        let link = r#"{"error":{"kind":"at_capacity","message":"agent link full"}}"#;
        assert!(is_quota(classify_hc_error("", link)));
        let rpc_link = r#"{"error":{"code":-32000,"message":"agent link full","data":{"kind":"at_capacity"}}}"#;
        assert!(is_quota(classify_hc_error("", rpc_link)));

        // A gone pod is a failure, not a reason to stop: not quota, even
        // though its message says "capacity".
        let offline = r#"{"error":{"kind":"unavailable","reason":"offline","message":"pod herdr-worker-3 at capacity? no: offline"}}"#;
        let e = classify_hc_error("", offline);
        assert!(
            matches!(&e, LaunchError::Failed(m) if m.contains("unavailable/offline")),
            "{e}"
        );
        let rpc_offline = r#"{"error":{"code":-32000,"message":"gone","data":{"kind":"unavailable","reason":"offline"}}}"#;
        assert!(!is_quota(classify_hc_error("", rpc_offline)));
        // Another unavailable reason, or another kind: a failure.
        assert!(!is_quota(classify_hc_error(
            "",
            r#"{"error":{"kind":"unavailable","message":"no fleet"}}"#
        )));
        assert!(!is_quota(classify_hc_error(
            "",
            r#"{"error":{"kind":"bad_request","message":"quota"}}"#
        )));
        // JSON after a log line on stderr.
        assert!(is_quota(classify_hc_error(
            "",
            &format!("warn: slow\n{quota}")
        )));

        // Not JSON (an older hc): the message text, as a last resort.
        assert!(is_quota(classify_hc_error(
            "",
            "error: alice has 4 live and 0 starting sessions; at most 4 (finish or kill one first)"
        )));
        assert!(is_quota(classify_hc_error(
            "",
            "error: cluster at capacity: no worker has room"
        )));
        assert!(!is_quota(classify_hc_error(
            "",
            "error: no such directory /workspace/app"
        )));
    }

    #[test]
    fn started_terminal_is_read_from_json() {
        assert_eq!(started_address(r#"{"address":"k3s/w1/t4"}"#), "k3s/w1/t4");
        assert_eq!(
            started_address(r#"{"result":{"terminal":"w1/t5"}}"#),
            "w1/t5"
        );
        assert_eq!(started_address("k3s/w1/t6\n"), "k3s/w1/t6");
    }

    #[test]
    fn ages() {
        let t = Utc::now();
        assert_eq!(age(t, t), "0s");
        assert_eq!(age(t, t - chrono::Duration::minutes(12)), "12m");
        assert_eq!(age(t, t - chrono::Duration::hours(30)), "1d");
    }

    #[test]
    fn table_lines_up() {
        let now = DateTime::parse_from_rfc3339("2026-12-04T20:05:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let out = format_table(
            &[record(
                "5e51b833-aa91-465a-a4f3-acba8026b5ba",
                "Fix the\nbuild",
            )],
            now,
        );
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with("SESSION   STATUS   POD"));
        assert!(
            lines[1].starts_with("5e51b833  crashed  herdr-worker-0  oxide-route  main    5m"),
            "{}",
            lines[1]
        );
        assert!(lines[1].ends_with("Fix the build"));
        assert_eq!(format_table(&[], now), "no sessions\n");
    }

    #[test]
    fn turns_skip_tool_results_and_sidechains() {
        assert_eq!(
            turn(r#"{"type":"user","message":{"content":"  fix it  "}}"#).as_deref(),
            Some("you: fix it")
        );
        assert_eq!(
            turn(
                r#"{"type":"user","message":{"content":[{"type":"tool_result","content":"ok"}]}}"#
            ),
            None
        );
        assert_eq!(
            turn(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Done."},{"type":"tool_use","name":"Bash"}]}}"#)
                .as_deref(),
            Some("claude: Done. [Bash]")
        );
        assert_eq!(
            turn(r#"{"type":"user","isSidechain":true,"message":{"content":"sub"}}"#),
            None
        );
        assert_eq!(turn(r#"{"type":"ai-title","aiTitle":"x"}"#), None);
        assert_eq!(turn("not json"), None);
    }

    #[test]
    fn detail_shows_git_checkpoints_and_turns() {
        let now = DateTime::parse_from_rfc3339("2026-12-04T20:05:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let r = record("5e51b833-aa91-465a-a4f3-acba8026b5ba", "Fix the build");
        let cp = cluster_sessions_proto::GitCheckpoint {
            session_id: r.session_id.clone(),
            taken_at: r.last_active_at,
            cwd: r.cwd.clone(),
            repo_root: r.cwd.clone(),
            repo_remote: r.repo_remote.clone(),
            branch: r.branch.clone(),
            head_commit: r.head_commit.clone(),
            patch_bytes: 2048,
            untracked_bytes: 0,
            unpushed_commits: 0,
            bundle_bytes: 0,
            truncated: true,
        };
        let d = SessionDetail {
            record: r,
            checkpoints: vec![cp],
            pod_history: vec!["herdr-worker-1".into(), "herdr-worker-0".into()],
            tail: vec![r#"{"type":"user","message":{"content":"fix it"}}"#.into()],
            pinned_remote: None,
        };
        let out = format_detail(&d, now);
        assert!(out.contains("status      crashed (active 5m ago)"), "{out}");
        assert!(out.contains("pods        herdr-worker-1 → herdr-worker-0"));
        assert!(out.contains("git         main @ 0123456789ab, uncommitted work saved"));
        assert!(out.contains("  5m ago  0123456789ab  diff 2.0 KB, TRUNCATED"));
        assert!(out.contains("last turns\n  you: fix it"));
    }
}
