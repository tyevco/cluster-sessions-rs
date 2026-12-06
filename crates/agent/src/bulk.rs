//! `csess restore --crashed`: bring back every crashed session this pod
//! may restore (its own, and its owner's), newest first.
//!
//! - **Idempotent.** A restored session is claimed by this pod and is no
//!   longer crashed, so a second run skips it; restoring one twice is a
//!   no-op anyway.
//! - **Quota.** With `--launch`, each session is started with `hc run`.
//!   When herdr-cluster answers that the owner is at their session quota
//!   or the cluster is at capacity, the run stops there: the session just
//!   restored is remembered as waiting to start (in
//!   `<claude config>/csess/pending-launch.json`), and the rest stay
//!   crashed. The next `--launch` run starts the waiting ones first.

use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use cluster_sessions_proto::{SessionQuery, SessionStatus};
use serde::{Deserialize, Serialize};

use crate::cli::{ClientArgs, LaunchError, restore_into, start_resumed, terminal_name};
use crate::hydrator::RestoreOptions;

/// Starts a restored session; `hc run` in production, a fake in tests.
pub trait Launcher {
    fn start(&self, cwd: &Path, id: &str, name: &str) -> Result<String, LaunchError>;
}

/// `hc run --bg ... claude --resume <id>`.
pub struct HcLauncher;

impl Launcher for HcLauncher {
    fn start(&self, cwd: &Path, id: &str, name: &str) -> Result<String, LaunchError> {
        start_resumed(cwd, id, name)
    }
}

/// A session restored on this pod that has yet to be started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub id: String,
    pub cwd: PathBuf,
    pub name: String,
}

/// What a bulk restore did.
#[derive(Debug, Default)]
pub struct BulkReport {
    /// Crashed sessions it found (after `--since`).
    pub found: usize,
    /// Restored onto this pod (started or not).
    pub restored: Vec<Pending>,
    /// Started, with what `hc run` printed.
    pub started: Vec<(String, String)>,
    pub failed: Vec<(String, String)>,
    /// herdr-cluster's quota or capacity answer, if it stopped on one.
    pub stopped: Option<String>,
    /// Crashed sessions not attempted because it stopped.
    pub left: usize,
    /// Restored here earlier or now, waiting for room to be started.
    pub pending: Vec<Pending>,
}

fn pending_path(config_dir: &Path) -> PathBuf {
    config_dir.join("csess").join("pending-launch.json")
}

pub fn load_pending(config_dir: &Path) -> Vec<Pending> {
    std::fs::read(pending_path(config_dir))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

fn save_pending(config_dir: &Path, pending: &[Pending]) -> anyhow::Result<()> {
    let path = pending_path(config_dir);
    if pending.is_empty() {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        return Ok(());
    }
    std::fs::create_dir_all(path.parent().expect("has a parent"))?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(pending)?)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

/// Restores every crashed session the caller may see (active in the last
/// `since`, if given) onto this pod, newest first; with a `launcher`,
/// starts each one, stopping at herdr-cluster's quota.
pub async fn restore_crashed(
    client: &ClientArgs,
    here: &str,
    config_dir: &Path,
    opts: &RestoreOptions,
    since: Option<Duration>,
    launcher: Option<&dyn Launcher>,
    now: DateTime<Utc>,
) -> anyhow::Result<BulkReport> {
    let api = crate::cli::Api::new(client)?;
    let mut crashed = api
        .list(&SessionQuery {
            status: Some(SessionStatus::Crashed),
            limit: Some(500),
            ..Default::default()
        })
        .await?;
    if let Some(window) = since {
        let cutoff = now - chrono::Duration::from_std(window)?;
        crashed.retain(|r| r.last_active_at >= cutoff);
    }
    crashed.sort_by_key(|r| std::cmp::Reverse(r.last_active_at));

    let mut report = BulkReport {
        found: crashed.len(),
        ..Default::default()
    };
    let mut pending = load_pending(config_dir);

    // Sessions restored earlier and still waiting for room go first.
    if let Some(l) = launcher {
        while let Some(p) = pending.first().cloned() {
            match l.start(&p.cwd, &p.id, &p.name) {
                Ok(out) => report.started.push((p.id.clone(), out)),
                Err(LaunchError::Quota(m)) => {
                    report.stopped = Some(m);
                    break;
                }
                Err(LaunchError::Failed(m)) => report.failed.push((p.id.clone(), m)),
            }
            pending.remove(0);
            save_pending(config_dir, &pending)?;
        }
    }

    for r in crashed {
        if report.stopped.is_some() {
            report.left += 1;
            continue;
        }
        let id = r.session_id;
        let restored = restore_into(
            client,
            &id,
            here,
            config_dir.to_path_buf(),
            opts.clone(),
            false,
        )
        .await;
        let (id, rep) = match restored {
            Ok(x) => x,
            Err(e) => {
                report.failed.push((id, format!("{e:#}")));
                continue;
            }
        };
        let p = Pending {
            name: terminal_name(rep.session_name.as_deref(), &id),
            cwd: rep.cwd,
            id,
        };
        report.restored.push(p.clone());
        let Some(l) = launcher else {
            continue;
        };
        match l.start(&p.cwd, &p.id, &p.name) {
            Ok(out) => report.started.push((p.id, out)),
            Err(LaunchError::Quota(m)) => {
                report.stopped = Some(m);
                pending.push(p);
                save_pending(config_dir, &pending)?;
            }
            Err(LaunchError::Failed(m)) => report.failed.push((p.id, m)),
        }
    }
    report.pending = pending;
    Ok(report)
}

/// `90s`, `30m`, `12h`, `7d`, `2w`; a bare number is seconds.
pub fn parse_duration(s: &str) -> anyhow::Result<Duration> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (n, unit) = s.split_at(split);
    let n: u64 = n
        .parse()
        .map_err(|_| anyhow::anyhow!("{s:?} is not a duration like 30m, 12h or 7d"))?;
    let secs = match unit {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        "w" => 7 * 86_400,
        _ => anyhow::bail!("{s:?}: the unit is one of s, m, h, d, w"),
    };
    Ok(Duration::from_secs(n.saturating_mul(secs)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("90").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("30m").unwrap(), Duration::from_secs(1800));
        assert_eq!(parse_duration("12h").unwrap(), Duration::from_secs(43_200));
        assert_eq!(parse_duration("7d").unwrap(), Duration::from_secs(604_800));
        assert_eq!(
            parse_duration("2w").unwrap(),
            Duration::from_secs(1_209_600)
        );
        assert!(parse_duration("").is_err());
        assert!(parse_duration("3y").is_err());
        assert!(parse_duration("h").is_err());
    }

    #[test]
    fn pending_round_trips_and_clears() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load_pending(dir.path()).is_empty());
        let p = vec![Pending {
            id: "a".into(),
            cwd: "/workspace/app".into(),
            name: "fix".into(),
        }];
        save_pending(dir.path(), &p).unwrap();
        assert_eq!(load_pending(dir.path()), p);
        save_pending(dir.path(), &[]).unwrap();
        assert!(!pending_path(dir.path()).exists());
        save_pending(dir.path(), &[]).unwrap();
    }
}
