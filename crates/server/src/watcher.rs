//! Crash detection: which sessions can no longer be running.
//!
//! Two signals, either enough on its own:
//! - **Heartbeats.** Each agent posts one every few seconds. A pod with live
//!   sessions and no heartbeat for `timeout` has them marked crashed. This
//!   works without Kubernetes, and it covers a hung agent too.
//! - **Pod events** (Kubernetes only). A worker pod deleted, failed, or with
//!   a container restart has its sessions marked crashed at once.
//!
//! A crashed session goes back to active when its transcript grows again
//! (the next chunk commit sets it).
//!
//! The sweeper also marks active sessions idle once they have had no writes
//! for `idle_after`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::server::AppState;

/// When each pod last sent a heartbeat, since this server started.
pub struct Liveness {
    started: Instant,
    seen: Mutex<HashMap<String, Instant>>,
}

impl Default for Liveness {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            seen: Mutex::new(HashMap::new()),
        }
    }
}

impl Liveness {
    pub fn beat(&self, pod: &str) {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pod.to_owned(), Instant::now());
    }

    /// A pod not heard from since start counts from the start, so a server
    /// restart gives every pod one full timeout to check in.
    fn last(&self, pod: &str) -> Instant {
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(pod)
            .copied()
            .unwrap_or(self.started)
    }
}

/// The label naming the teammate a worker pod belongs to (its owner slug).
/// A pod without it (or with it empty) has no owner.
pub const OWNER_SLUG_LABEL: &str = "herdr.dev/owner-slug";

/// The worker pods that exist now, as the pod watcher sees them, each with
/// its owner slug. A pod token is accepted only for one of these, when
/// `enforced` (with Kubernetes); until the first list arrives, no pod is.
#[derive(Default)]
pub struct WorkerPods {
    pub enforced: bool,
    state: Mutex<PodSet>,
}

#[derive(Default)]
struct PodSet {
    /// The first full list has arrived.
    ready: bool,
    /// Pod name → owner slug.
    pods: HashMap<String, Option<String>>,
    /// Pods of the relist in progress.
    #[cfg_attr(not(feature = "k8s"), allow(dead_code))]
    relist: HashMap<String, Option<String>>,
}

/// Whether a pod may be served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodCheck {
    Known,
    Unknown,
    /// No pod list yet (the watcher is starting).
    NotReady,
}

impl WorkerPods {
    pub fn enforced() -> Self {
        Self {
            enforced: true,
            state: Default::default(),
        }
    }

    pub fn check(&self, pod: &str) -> PodCheck {
        if !self.enforced {
            return PodCheck::Known;
        }
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match (s.ready, s.pods.contains_key(pod)) {
            (_, true) => PodCheck::Known,
            (false, false) => PodCheck::NotReady,
            (true, false) => PodCheck::Unknown,
        }
    }

    /// The owner slug of a pod (its `herdr.dev/owner-slug` label), as last
    /// seen by the watcher. `None` for an unowned or unknown pod, and always
    /// without Kubernetes unless set with [`WorkerPods::set_owner`].
    pub fn owner_slug(&self, pod: &str) -> Option<String> {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.pods.get(pod).cloned().flatten()
    }

    /// Records a pod and its owner slug by hand (tests and `--no-k8s`
    /// setups; the watcher does this with Kubernetes).
    pub fn set_owner(&self, pod: &str, owner_slug: Option<&str>) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.pods.insert(pod.to_owned(), owner_slug.map(str::to_owned));
    }

    /// Follows a watch event. A terminating pod stays known until it is
    /// deleted, so its preStop snapshot still gets through.
    #[cfg(feature = "k8s")]
    pub fn observe(&self, ev: &kube::runtime::watcher::Event<k8s_openapi::api::core::v1::Pod>) {
        use kube::runtime::watcher::Event;
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let entry = |p: &k8s_openapi::api::core::v1::Pod| {
            p.metadata.name.clone().map(|n| (n, pod_owner_slug(p)))
        };
        match ev {
            Event::Apply(p) => s.pods.extend(entry(p)),
            Event::InitApply(p) => s.relist.extend(entry(p)),
            Event::Delete(p) => {
                if let Some(n) = p.metadata.name.as_ref() {
                    s.pods.remove(n);
                }
            }
            Event::Init => s.relist.clear(),
            Event::InitDone => {
                s.pods = std::mem::take(&mut s.relist);
                s.ready = true;
            }
        }
    }
}

/// A labelled pod's sessions with no owner (from before it had the label)
/// become its owner's, crashed and archived ones too: they are never
/// written again, so adopting them on their next write would leave them
/// ownerless (and visible to every unowned pod) for good.
#[cfg(feature = "k8s")]
pub fn adopt_owners(
    state: &AppState,
    ev: &kube::runtime::watcher::Event<k8s_openapi::api::core::v1::Pod>,
) {
    use kube::runtime::watcher::Event;
    let (Event::Apply(p) | Event::InitApply(p)) = ev else {
        return;
    };
    let (Some(pod), Some(slug)) = (p.metadata.name.as_deref(), pod_owner_slug(p)) else {
        return;
    };
    let n = state
        .catalog
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .adopt_unowned(&slug, Some(pod));
    match n {
        Ok(0) => {}
        Ok(n) => tracing::info!(%pod, owner = %slug, sessions = n, "unowned sessions adopted"),
        Err(e) => tracing::error!(%pod, "adopting unowned sessions: {e}"),
    }
}

/// A pod's owner slug: its non-empty `herdr.dev/owner-slug` label.
#[cfg(feature = "k8s")]
pub fn pod_owner_slug(pod: &k8s_openapi::api::core::v1::Pod) -> Option<String> {
    pod.metadata
        .labels
        .as_ref()?
        .get(OWNER_SLUG_LABEL)
        .filter(|s| !s.is_empty())
        .cloned()
}

/// The pods among `live` silent for longer than `timeout`.
pub fn silent_pods(
    live: &[String],
    last: impl Fn(&str) -> Instant,
    now: Instant,
    timeout: Duration,
) -> Vec<String> {
    live.iter()
        .filter(|p| now.saturating_duration_since(last(p)) > timeout)
        .cloned()
        .collect()
}

/// Runs until dropped: every `every`, crash silent pods' sessions and idle
/// quiet ones.
pub async fn run_sweeper(
    state: Arc<AppState>,
    timeout: Duration,
    idle_after: Duration,
    every: Duration,
) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        if let Err(e) = sweep(&state, timeout, idle_after) {
            tracing::warn!("sweep: {e:#}");
        }
    }
}

pub fn sweep(state: &AppState, timeout: Duration, idle_after: Duration) -> anyhow::Result<()> {
    let cat = state.catalog.lock().unwrap_or_else(|e| e.into_inner());
    let live = cat.live_pods()?;
    for pod in silent_pods(&live, |p| state.liveness.last(p), Instant::now(), timeout) {
        let n = cat.mark_pod_crashed(&pod)?;
        tracing::warn!(%pod, sessions = n, "no heartbeat; sessions marked crashed");
    }
    let cutoff = chrono::Utc::now() - chrono::Duration::from_std(idle_after)?;
    let idled = cat.mark_idle(cutoff)?;
    if idled > 0 {
        tracing::info!(sessions = idled, "marked idle");
    }
    Ok(())
}

/// Turns worker pod watch events into "this pod's sessions are gone".
/// Free of I/O so it can be tested without an API server.
#[cfg(feature = "k8s")]
#[derive(Default)]
pub struct PodTracker {
    /// Container restarts last seen per pod.
    restarts: HashMap<String, i32>,
    /// Pods listed in the current relist (`Init` .. `InitDone`).
    relist: Vec<String>,
}

#[cfg(feature = "k8s")]
impl PodTracker {
    /// Pods whose sessions this event ends, each with the reason.
    pub fn handle(
        &mut self,
        ev: kube::runtime::watcher::Event<k8s_openapi::api::core::v1::Pod>,
    ) -> Vec<(String, &'static str)> {
        use kube::runtime::watcher::Event;
        match ev {
            Event::Apply(pod) => self.apply(&pod).into_iter().collect(),
            Event::InitApply(pod) => {
                if let Some(n) = pod.metadata.name.clone() {
                    self.relist.push(n);
                }
                self.apply(&pod).into_iter().collect()
            }
            Event::Delete(pod) => match pod.metadata.name {
                Some(name) => {
                    self.restarts.remove(&name);
                    vec![(name, "pod deleted")]
                }
                None => vec![],
            },
            Event::Init => {
                self.relist.clear();
                vec![]
            }
            Event::InitDone => {
                // Pods that vanished while the watch was down.
                let listed = std::mem::take(&mut self.relist);
                let gone: Vec<String> = self
                    .restarts
                    .keys()
                    .filter(|p| !listed.contains(p))
                    .cloned()
                    .collect();
                for p in &gone {
                    self.restarts.remove(p);
                }
                gone.into_iter().map(|p| (p, "pod gone")).collect()
            }
        }
    }

    fn apply(&mut self, pod: &k8s_openapi::api::core::v1::Pod) -> Option<(String, &'static str)> {
        let name = pod.metadata.name.clone()?;
        let status = pod.status.as_ref();
        let phase = status.and_then(|s| s.phase.as_deref()).unwrap_or("");
        let restarts: i32 = status
            .and_then(|s| s.container_statuses.as_ref())
            .map(|cs| cs.iter().map(|c| c.restart_count).sum())
            .unwrap_or(0);
        let before = self.restarts.insert(name.clone(), restarts);
        if matches!(phase, "Failed" | "Succeeded") {
            return Some((name, "pod stopped"));
        }
        if pod.metadata.deletion_timestamp.is_some() {
            return Some((name, "pod terminating"));
        }
        // A container restart kills the claude processes in it. The first
        // sighting only sets the baseline.
        match before {
            Some(b) if restarts > b => Some((name, "container restarted")),
            _ => None,
        }
    }
}

/// Follows the worker pods (label `selector`) until dropped, marking the
/// sessions of a dead pod crashed.
#[cfg(feature = "k8s")]
pub async fn watch_pods(state: Arc<AppState>, namespace: Option<String>, selector: String) {
    use futures::StreamExt;
    use k8s_openapi::api::core::v1::Pod;
    use kube::runtime::watcher;

    let client = match kube::Client::try_default().await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("no Kubernetes client ({e:#}); crash detection uses heartbeats only");
            return;
        }
    };
    let api: kube::Api<Pod> = match &namespace {
        Some(ns) => kube::Api::namespaced(client, ns),
        None => kube::Api::default_namespaced(client),
    };
    let mut tracker = PodTracker::default();
    let mut events = watcher(api, watcher::Config::default().labels(&selector)).boxed();
    tracing::info!(%selector, "watching worker pods");
    while let Some(ev) = events.next().await {
        match ev {
            Ok(ev) => {
                state.worker_pods.observe(&ev);
                adopt_owners(&state, &ev);
                for (pod, why) in tracker.handle(ev) {
                    let n = state
                        .catalog
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .mark_pod_crashed(&pod);
                    match n {
                        Ok(0) => {}
                        Ok(n) => tracing::warn!(%pod, sessions = n, why, "sessions marked crashed"),
                        Err(e) => tracing::error!(%pod, "marking crashed: {e}"),
                    }
                }
            }
            Err(e) => tracing::warn!("pod watch: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn silent_means_past_the_timeout() {
        let now = Instant::now();
        let t = Duration::from_secs(20);
        let live = vec!["a".to_string(), "b".to_string()];
        let last = |p: &str| {
            if p == "a" {
                now - Duration::from_secs(5)
            } else {
                now - Duration::from_secs(30)
            }
        };
        assert_eq!(silent_pods(&live, last, now, t), ["b"]);
    }

    #[test]
    fn unseen_pods_get_one_timeout_from_start() {
        let l = Liveness::default();
        let start = l.last("never");
        l.beat("p");
        assert!(l.last("p") >= start);
        assert_eq!(l.last("never"), start);
    }

    #[cfg(feature = "k8s")]
    mod pods {
        use super::super::*;
        use k8s_openapi::api::core::v1::{ContainerStatus, Pod, PodStatus};
        use kube::runtime::watcher::Event;

        fn pod(name: &str, phase: &str, restarts: i32) -> Pod {
            let mut p = Pod::default();
            p.metadata.name = Some(name.into());
            p.status = Some(PodStatus {
                phase: Some(phase.into()),
                container_statuses: Some(vec![ContainerStatus {
                    restart_count: restarts,
                    ..Default::default()
                }]),
                ..Default::default()
            });
            p
        }

        #[test]
        fn restarts_failures_and_deletes_end_sessions() {
            let mut t = PodTracker::default();
            // First sighting is a baseline, even with earlier restarts.
            assert!(t.handle(Event::Apply(pod("w-0", "Running", 2))).is_empty());
            assert!(t.handle(Event::Apply(pod("w-0", "Running", 2))).is_empty());
            assert_eq!(
                t.handle(Event::Apply(pod("w-0", "Running", 3))),
                [("w-0".into(), "container restarted")]
            );
            assert_eq!(
                t.handle(Event::Apply(pod("w-0", "Failed", 3))),
                [("w-0".into(), "pod stopped")]
            );
            let mut dying = pod("w-1", "Running", 0);
            dying.metadata.deletion_timestamp =
                Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
                    k8s_openapi::jiff::Timestamp::UNIX_EPOCH,
                ));
            assert_eq!(
                t.handle(Event::Apply(dying)),
                [("w-1".into(), "pod terminating")]
            );
            assert_eq!(
                t.handle(Event::Delete(pod("w-1", "Running", 0))),
                [("w-1".into(), "pod deleted")]
            );
        }

        #[test]
        fn worker_pods_follow_the_watch() {
            let w = WorkerPods::enforced();
            assert_eq!(w.check("w-0"), PodCheck::NotReady);
            w.observe(&Event::Init);
            w.observe(&Event::InitApply(pod("w-0", "Running", 0)));
            assert_eq!(w.check("w-0"), PodCheck::NotReady);
            w.observe(&Event::InitDone);
            assert_eq!(w.check("w-0"), PodCheck::Known);
            assert_eq!(w.check("w-1"), PodCheck::Unknown);
            w.observe(&Event::Apply(pod("w-1", "Running", 0)));
            assert_eq!(w.check("w-1"), PodCheck::Known);
            w.observe(&Event::Delete(pod("w-1", "Running", 0)));
            assert_eq!(w.check("w-1"), PodCheck::Unknown);
            // A relist drops pods that vanished meanwhile.
            w.observe(&Event::Init);
            w.observe(&Event::InitDone);
            assert_eq!(w.check("w-0"), PodCheck::Unknown);
            assert_eq!(WorkerPods::default().check("any"), PodCheck::Known);
        }

        #[test]
        fn worker_pods_carry_their_owner_slug() {
            let labelled = |name: &str, slug: &str| {
                let mut p = pod(name, "Running", 0);
                p.metadata.labels = Some(
                    [(OWNER_SLUG_LABEL.to_string(), slug.to_string())]
                        .into_iter()
                        .collect(),
                );
                p
            };
            let w = WorkerPods::enforced();
            w.observe(&Event::Init);
            w.observe(&Event::InitApply(labelled("w-a", "alice")));
            w.observe(&Event::InitApply(pod("w-0", "Running", 0)));
            w.observe(&Event::InitApply(labelled("w-e", "")));
            w.observe(&Event::InitDone);
            assert_eq!(w.owner_slug("w-a").as_deref(), Some("alice"));
            assert_eq!(w.owner_slug("w-0"), None);
            assert_eq!(w.owner_slug("w-e"), None);
            assert_eq!(w.owner_slug("nope"), None);
            // A relabel is followed; a deleted pod has no owner.
            w.observe(&Event::Apply(labelled("w-0", "bob")));
            assert_eq!(w.owner_slug("w-0").as_deref(), Some("bob"));
            w.observe(&Event::Delete(labelled("w-a", "alice")));
            assert_eq!(w.owner_slug("w-a"), None);
        }

        #[test]
        fn a_relist_catches_pods_deleted_while_the_watch_was_down() {
            let mut t = PodTracker::default();
            t.handle(Event::Apply(pod("w-0", "Running", 0)));
            t.handle(Event::Apply(pod("w-1", "Running", 0)));
            assert!(t.handle(Event::Init).is_empty());
            assert!(
                t.handle(Event::InitApply(pod("w-0", "Running", 0)))
                    .is_empty()
            );
            assert_eq!(t.handle(Event::InitDone), [("w-1".into(), "pod gone")]);
            // A restart noticed in the relist still counts.
            t.handle(Event::Init);
            assert_eq!(
                t.handle(Event::InitApply(pod("w-0", "Running", 1))),
                [("w-0".into(), "container restarted")]
            );
            assert!(t.handle(Event::InitDone).is_empty());
        }
    }
}
