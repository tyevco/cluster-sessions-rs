//! Starting a restored session: `claude --resume <id>` in a new background
//! terminal, through herdr-cluster.
//!
//! Inside a worker pod's terminal, the call goes straight to the pod's
//! cluster `hc` socket (the one the `hc` shim points `hc` at) as JSON-RPC:
//! `hello` (generation 1), then `terminal.run` with the parameters `hc run
//! --bg --outlive-parent` sends. That way herdr-cluster's whole error comes
//! back, `data.kind` and `data.reason`, which `hc run --json` does not print
//! (it keeps only `kind`, `message` and `hint`). Without a socket it falls
//! back to `hc run --json`.
//!
//! What a refusal means for `csess restore --crashed --launch`:
//!
//! | kind | reason | herdr-cluster means | here |
//! |---|---|---|---|
//! | `quota` | | the owner is at their session quota | stop ([`LaunchError::Quota`]) |
//! | `at_capacity` | | the agent link is full | stop |
//! | `unavailable` | `capacity` | no worker had room | stop |
//! | `unavailable` | `offline` | the pod is gone | this session failed |
//! | `unavailable` | none | not ready, or (from `hc run --json`) a dropped reason | stop |
//! | anything else | | | this session failed ([`LaunchError::Failed`]) |
//!
//! An `unavailable` without a reason stops the run: from the hc CLI it may
//! well be capacity with the reason lost, and stopping and reporting is the
//! safe side. Output with no JSON error at all (an older hc) falls back to
//! matching the message text.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

/// Why a resumed session was not started.
#[derive(Debug)]
pub enum LaunchError {
    /// herdr-cluster has no room (quota, capacity, or not available):
    /// starting more now would fail the same way.
    Quota(String),
    Failed(String),
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Quota(m) => write!(f, "herdr-cluster has no room: {m}"),
            Self::Failed(m) => write!(f, "starting it failed: {m}"),
        }
    }
}

impl std::error::Error for LaunchError {}

/// How long a `terminal.run` may wait: herdr-cluster's admission queue
/// holds a run while it looks for room.
const RUN_TIMEOUT: Duration = Duration::from_secs(300);

/// Starts `claude --resume <id>` in a background terminal named `name`, in
/// `cwd`, and returns its address.
pub fn start_resumed(cwd: &Path, id: &str, name: &str) -> Result<String, LaunchError> {
    match cluster_socket() {
        Some(sock) => run_via_socket(&sock, cwd, id, name, RUN_TIMEOUT),
        None => run_via_hc(cwd, id, name),
    }
}

/// The pod's cluster `hc` socket, chosen the way the worker's `hc` shim
/// chooses it: `HC_SOCKET` when set; else, inside a herdr terminal
/// (`HC_TERMINAL_ID`) and without `HC_LOCAL`, `HERDR_HC_SOCKET` (default
/// `/run/herdr/hc.sock`) if it is there.
pub fn cluster_socket() -> Option<PathBuf> {
    socket_from(|k| std::env::var_os(k), is_socket)
}

fn socket_from(
    env: impl Fn(&str) -> Option<std::ffi::OsString>,
    is_socket: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    let var = |k: &str| env(k).filter(|v| !v.is_empty());
    if let Some(s) = var("HC_SOCKET") {
        return Some(s.into());
    }
    if var("HC_TERMINAL_ID").is_none() || var("HC_LOCAL").is_some() {
        return None;
    }
    let sock: PathBuf = var("HERDR_HC_SOCKET")
        .map(Into::into)
        .unwrap_or_else(|| "/run/herdr/hc.sock".into());
    is_socket(&sock).then_some(sock)
}

#[cfg(unix)]
fn is_socket(p: &Path) -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::metadata(p).is_ok_and(|m| m.file_type().is_socket())
}

#[cfg(not(unix))]
fn is_socket(_: &Path) -> bool {
    false
}

/// What `hc run --bg --outlive-parent --name <name> --cwd <cwd> claude
/// --resume <id>` sends (hc 0.1.23's parameters). The caller is this
/// process; the pod's agent maps it to the terminal it runs in.
pub fn run_params(cwd: &Path, id: &str, name: &str) -> Value {
    json!({
        "argv": ["claude", "--resume", id],
        "caller": format!("ppid:{}", std::process::id()),
        "cwd": cwd,
        "die_with_parent": false,
        "env": {},
        "keep": false,
        "labels": {},
        "name": name,
        "no_notify": false,
        "no_parent": false,
        "outlive_parent": true,
        "parent": null,
        "rm": false,
        "timeout": null,
        "wait": false,
    })
}

/// `terminal.run` over the cluster socket, in line mode: `hello`, then the
/// run, one JSON object per line each way; notifications are skipped.
#[cfg(unix)]
pub fn run_via_socket(
    sock: &Path,
    cwd: &Path,
    id: &str,
    name: &str,
    timeout: Duration,
) -> Result<String, LaunchError> {
    let io = |what: &str, e: std::io::Error| {
        LaunchError::Failed(format!("{what} {}: {e}", sock.display()))
    };
    let mut s =
        std::os::unix::net::UnixStream::connect(sock).map_err(|e| io("connecting to", e))?;
    s.set_read_timeout(Some(timeout))
        .map_err(|e| io("setting up", e))?;
    let hello = json!({"jsonrpc": "2.0", "id": 1, "method": "hello", "params": {"generation": 1}});
    let run = json!({"jsonrpc": "2.0", "id": 2, "method": "terminal.run", "params": run_params(cwd, id, name)});
    s.write_all(format!("{hello}\n{run}\n").as_bytes())
        .map_err(|e| io("writing to", e))?;
    let mut r = BufReader::new(s);
    let mut line = String::new();
    loop {
        line.clear();
        if r.read_line(&mut line).map_err(|e| io("reading from", e))? == 0 {
            return Err(LaunchError::Failed(format!(
                "{} closed the connection before answering",
                sock.display()
            )));
        }
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let reply_to = v.get("id").and_then(Value::as_u64);
        if let Some(e) = v.get("error").filter(|_| reply_to.is_some()) {
            return Err(classify_error(e));
        }
        if reply_to == Some(2) {
            return Ok(address(v.get("result").unwrap_or(&Value::Null))
                .unwrap_or_else(|| v["result"].to_string()));
        }
    }
}

#[cfg(not(unix))]
pub fn run_via_socket(
    _: &Path,
    _: &Path,
    _: &str,
    _: &str,
    _: Duration,
) -> Result<String, LaunchError> {
    Err(LaunchError::Failed(
        "the hc socket needs a unix host".into(),
    ))
}

/// `hc run --json --bg --outlive-parent ...`.
pub fn run_via_hc(cwd: &Path, id: &str, name: &str) -> Result<String, LaunchError> {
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
        let v: Option<Value> = serde_json::from_str(stdout.trim()).ok();
        return Ok(v
            .as_ref()
            .and_then(address)
            .unwrap_or_else(|| stdout.trim().to_owned()));
    }
    Err(classify_hc_output(&stdout, &stderr))
}

/// The terminal a successful run names.
fn address(result: &Value) -> Option<String> {
    let o = result.get("result").unwrap_or(result);
    ["address", "terminal", "id"]
        .iter()
        .find_map(|k| o.get(*k).and_then(Value::as_str).map(str::to_owned))
}

/// Classifies an error object: JSON-RPC's (`{code, message, data: {kind,
/// reason}}`) or hc's (`{kind, message, hint}`). See the module table.
pub fn classify_error(err: &Value) -> LaunchError {
    let field = |k: &str| {
        err.get("data")
            .and_then(|d| d.get(k))
            .or_else(|| err.get(k))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let message = field("message").unwrap_or_default();
    let Some(kind) = field("kind") else {
        return LaunchError::Failed(if message.is_empty() {
            err.to_string()
        } else {
            message
        });
    };
    let reason = field("reason");
    let tag = format!(
        "[{kind}{}]",
        reason
            .as_deref()
            .map(|r| format!("/{r}"))
            .unwrap_or_default()
    );
    let msg = if message.is_empty() {
        tag
    } else {
        format!("{message} {tag}")
    };
    match (kind.as_str(), reason.as_deref()) {
        ("unavailable", Some("offline")) => LaunchError::Failed(msg),
        ("quota" | "at_capacity" | "unavailable", _) => LaunchError::Quota(msg),
        _ => LaunchError::Failed(msg),
    }
}

/// Classifies a failed `hc run --json` from what it printed: the first
/// JSON error on stderr or stdout (the whole text or one line), else the
/// message text as a last resort.
pub fn classify_hc_output(stdout: &str, stderr: &str) -> LaunchError {
    for text in [stderr, stdout] {
        let parse = |t: &str| {
            serde_json::from_str::<Value>(t.trim())
                .ok()
                .filter(Value::is_object)
        };
        if let Some(v) = parse(text).or_else(|| text.lines().find_map(parse)) {
            return classify_error(v.get("error").unwrap_or(&v));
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

/// herdr-cluster's quota ("... at most N (finish or kill one first)") and
/// capacity ("cluster at capacity: ...") messages, for output with no JSON.
fn is_quota_text(text: &str) -> bool {
    let e = text.to_ascii_lowercase();
    e.contains("quota")
        || e.contains("capacity")
        || (e.contains("at most") && e.contains("session"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stops(e: &LaunchError) -> bool {
        matches!(e, LaunchError::Quota(_))
    }

    /// herdr-cluster's replies, in JSON-RPC's shape.
    fn rpc(kind: &str, reason: Option<&str>) -> Value {
        let mut data = json!({"kind": kind});
        if let Some(r) = reason {
            data["reason"] = json!(r);
        }
        json!({"code": -32000, "message": format!("{kind} here"), "data": data})
    }

    #[test]
    fn each_kind_from_the_socket() {
        assert!(stops(&classify_error(&rpc("quota", None))));
        assert!(stops(&classify_error(&rpc("at_capacity", None))));
        assert!(stops(&classify_error(&rpc(
            "unavailable",
            Some("capacity")
        ))));
        assert!(stops(&classify_error(&rpc("unavailable", None))));
        let e = classify_error(&rpc("unavailable", Some("offline")));
        assert!(
            matches!(&e, LaunchError::Failed(m) if m.contains("[unavailable/offline]")),
            "{e}"
        );
        assert!(!stops(&classify_error(&rpc("forbidden", None))));
        assert!(!stops(&classify_error(
            &json!({"code": -32601, "message": "no such method"})
        )));
    }

    #[test]
    fn each_kind_from_the_hc_cli() {
        // `hc run --json` prints {"error":{"hint","kind","message"}}: no reason.
        let hc = |kind: &str| format!(r#"{{"error":{{"hint":"","kind":"{kind}","message":"m"}}}}"#);
        assert!(stops(&classify_hc_output("", &hc("quota"))));
        assert!(stops(&classify_hc_output("", &hc("at_capacity"))));
        // Capacity arrives as a bare "unavailable": stop, to be safe.
        assert!(stops(&classify_hc_output("", &hc("unavailable"))));
        assert!(!stops(&classify_hc_output("", &hc("forbidden"))));
        // On stdout, or after a log line.
        assert!(stops(&classify_hc_output(&hc("quota"), "")));
        assert!(stops(&classify_hc_output(
            "",
            &format!("warn: slow\n{}", hc("quota"))
        )));
        // A newer hc that keeps the reason: offline is one session's failure.
        let offline = r#"{"error":{"kind":"unavailable","reason":"offline","message":"gone"}}"#;
        assert!(!stops(&classify_hc_output("", offline)));
        // No JSON at all: the message text, as a last resort.
        assert!(stops(&classify_hc_output(
            "",
            "error: alice has 4 live and 0 starting sessions; at most 4 (finish or kill one first)"
        )));
        assert!(stops(&classify_hc_output(
            "",
            "error: cluster at capacity: no worker has room"
        )));
        assert!(!stops(&classify_hc_output(
            "",
            "error: no such directory /workspace/app"
        )));
    }

    #[test]
    fn the_socket_is_chosen_like_the_hc_shim() {
        let pick = |vars: &[(&str, &str)], exists: bool| {
            let vars: Vec<(String, String)> = vars
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            socket_from(
                |k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.into()),
                |_| exists,
            )
        };
        assert_eq!(pick(&[("HC_SOCKET", "/s")], false), Some("/s".into()));
        assert_eq!(pick(&[], true), None); // not in a terminal
        assert_eq!(
            pick(&[("HC_TERMINAL_ID", "t1")], true),
            Some("/run/herdr/hc.sock".into())
        );
        assert_eq!(pick(&[("HC_TERMINAL_ID", "t1")], false), None);
        assert_eq!(
            pick(
                &[("HC_TERMINAL_ID", "t1"), ("HERDR_HC_SOCKET", "/x.sock")],
                true
            ),
            Some("/x.sock".into())
        );
        assert_eq!(
            pick(&[("HC_TERMINAL_ID", "t1"), ("HC_LOCAL", "1")], true),
            None
        );
        assert_eq!(
            pick(&[("HC_SOCKET", ""), ("HC_TERMINAL_ID", "t1")], false),
            None
        );
    }

    #[test]
    fn addresses() {
        assert_eq!(
            address(&json!({"address": "k3s/herdr-worker-0/t1p", "name": "x"})).as_deref(),
            Some("k3s/herdr-worker-0/t1p")
        );
        assert_eq!(
            address(&json!({"result": {"terminal": "w1/t5"}})).as_deref(),
            Some("w1/t5")
        );
        assert_eq!(address(&json!({"other": 1})), None);
    }

    /// A fake cluster socket: checks `hello` then `terminal.run`, sends an
    /// event first (to be skipped), then `reply` to the run.
    #[cfg(unix)]
    fn fake_socket(reply: Value) -> (tempfile::TempDir, PathBuf, std::thread::JoinHandle<Value>) {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("hc.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        let t = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            let mut w = s.try_clone().unwrap();
            let mut r = BufReader::new(s);
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let hello: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(hello["method"], "hello");
            assert_eq!(hello["params"]["generation"], 1);
            writeln!(
                w,
                "{}",
                json!({"jsonrpc": "2.0", "id": hello["id"], "result": {"generation": 1}})
            )
            .unwrap();
            line.clear();
            r.read_line(&mut line).unwrap();
            let run: Value = serde_json::from_str(&line).unwrap();
            writeln!(
                w,
                "{}",
                json!({"jsonrpc": "2.0", "method": "heartbeat", "params": {"seq": 1}})
            )
            .unwrap();
            let mut answer = reply;
            answer["jsonrpc"] = json!("2.0");
            answer["id"] = run["id"].clone();
            writeln!(w, "{answer}").unwrap();
            run
        });
        (dir, sock, t)
    }

    #[cfg(unix)]
    #[test]
    fn runs_over_the_socket_and_reads_the_whole_error() {
        let cwd = Path::new("/workspace/app");
        let id = "0d5c3f1e-7a7b-4c43-9a51-2b8f3c6d9e10";

        let (_d, sock, t) = fake_socket(json!({"result": {"address": "k3s/herdr-worker-0/t1p"}}));
        let got = run_via_socket(&sock, cwd, id, "fix-it", Duration::from_secs(10)).unwrap();
        assert_eq!(got, "k3s/herdr-worker-0/t1p");
        let run = t.join().unwrap();
        assert_eq!(run["method"], "terminal.run");
        let p = &run["params"];
        assert_eq!(p["argv"], json!(["claude", "--resume", id]));
        assert_eq!(p["name"], "fix-it");
        assert_eq!(p["cwd"], "/workspace/app");
        assert_eq!(p["outlive_parent"], true);
        assert_eq!(p["die_with_parent"], false);
        assert_eq!(p["caller"], format!("ppid:{}", std::process::id()));

        // The reason the hc CLI would drop is there: capacity stops ...
        let (_d, sock, t) = fake_socket(json!({"error": rpc("unavailable", Some("capacity"))}));
        let e = run_via_socket(&sock, cwd, id, "x", Duration::from_secs(10)).unwrap_err();
        assert!(
            matches!(&e, LaunchError::Quota(m) if m.contains("[unavailable/capacity]")),
            "{e}"
        );
        t.join().unwrap();
        // ... a gone pod does not ...
        let (_d, sock, t) = fake_socket(json!({"error": rpc("unavailable", Some("offline"))}));
        let e = run_via_socket(&sock, cwd, id, "x", Duration::from_secs(10)).unwrap_err();
        assert!(!stops(&e), "{e}");
        t.join().unwrap();
        // ... and quota does.
        let (_d, sock, t) = fake_socket(json!({"error": rpc("quota", None)}));
        assert!(stops(
            &run_via_socket(&sock, cwd, id, "x", Duration::from_secs(10)).unwrap_err()
        ));
        t.join().unwrap();

        // No one listening: a failure, not a stop.
        let gone = sock.with_file_name("nobody.sock");
        assert!(!stops(
            &run_via_socket(&gone, cwd, id, "x", Duration::from_secs(1)).unwrap_err()
        ));
    }
}
