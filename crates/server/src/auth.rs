//! Who is calling. Two kinds of bearer token:
//!
//! - the **operator** token (`CLUSTER_SESSIONS_TOKEN`): full access, for
//!   humans and scripts; never mounted in worker pods;
//! - a **pod** token: a projected ServiceAccount token with audience
//!   `cluster-sessions`, checked with a `TokenReview`. The pod name in it is
//!   the caller's identity; any pod name a request carries must match it.
//!
//! Verdicts are cached for a minute, keyed by the token's SHA-256 (never the
//! token itself), in a bounded map.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// The caller of one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    /// The shared operator token: everything.
    Operator,
    /// A worker pod, by the name its token carries.
    Pod(String),
}

impl Caller {
    pub fn pod(&self) -> Option<&str> {
        match self {
            Self::Operator => None,
            Self::Pod(p) => Some(p),
        }
    }
}

pub type VerifyFuture<'a> =
    Pin<Box<dyn Future<Output = anyhow::Result<Option<String>>> + Send + 'a>>;

/// Turns a bearer token into the worker pod it belongs to.
pub trait TokenVerifier: Send + Sync {
    /// `Ok(Some(pod))` for a valid worker token, `Ok(None)` for anything
    /// else; `Err` when the check itself failed (API server down).
    fn verify<'a>(&'a self, token: &'a str) -> VerifyFuture<'a>;
}

/// Fixed tokens, for tests and local runs: token → pod name.
#[derive(Debug, Default, Clone)]
pub struct StaticVerifier(pub HashMap<String, String>);

impl StaticVerifier {
    pub fn new<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        Self(
            pairs
                .into_iter()
                .map(|(t, p)| (t.to_owned(), p.to_owned()))
                .collect(),
        )
    }
}

impl TokenVerifier for StaticVerifier {
    fn verify<'a>(&'a self, token: &'a str) -> VerifyFuture<'a> {
        let pod = self.0.get(token).cloned();
        Box::pin(async move { Ok(pod) })
    }
}

/// A cached verdict: when it was made, and the pod (if any).
type Verdict = (Instant, Option<String>);

/// Caches another verifier's verdicts.
pub struct CachedVerifier<V> {
    inner: V,
    ttl: Duration,
    cap: usize,
    seen: Mutex<HashMap<[u8; 32], Verdict>>,
}

impl<V: TokenVerifier> CachedVerifier<V> {
    pub fn new(inner: V, ttl: Duration, cap: usize) -> Self {
        Self {
            inner,
            ttl,
            cap,
            seen: Mutex::new(HashMap::new()),
        }
    }

    fn lookup(&self, key: &[u8; 32]) -> Option<Option<String>> {
        let seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        seen.get(key)
            .filter(|(at, _)| at.elapsed() < self.ttl)
            .map(|(_, v)| v.clone())
    }

    fn store(&self, key: [u8; 32], verdict: Option<String>) {
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        if seen.len() >= self.cap {
            seen.retain(|_, (at, _)| at.elapsed() < self.ttl);
            if seen.len() >= self.cap {
                seen.clear();
            }
        }
        seen.insert(key, (Instant::now(), verdict));
    }
}

impl<V: TokenVerifier> TokenVerifier for CachedVerifier<V> {
    fn verify<'a>(&'a self, token: &'a str) -> VerifyFuture<'a> {
        Box::pin(async move {
            let key: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            if let Some(v) = self.lookup(&key) {
                return Ok(v);
            }
            let v = self.inner.verify(token).await?;
            self.store(key, v.clone());
            Ok(v)
        })
    }
}

/// The ServiceAccount worker pods run as, by default.
pub const DEFAULT_WORKER_SERVICE_ACCOUNT: &str = "system:serviceaccount:herdr:herdr-worker";
/// The audience a pod's token for this service carries.
pub const AUDIENCE: &str = "cluster-sessions";
#[cfg(feature = "k8s")]
const POD_NAME_EXTRA: &str = "authentication.kubernetes.io/pod-name";

/// The pod a `TokenReview` status vouches for: authenticated, for
/// `audience`, as `service_account`, with a pod name.
#[cfg(feature = "k8s")]
pub fn pod_from_review(
    status: &k8s_openapi::api::authentication::v1::TokenReviewStatus,
    audience: &str,
    service_account: &str,
) -> Option<String> {
    if status.authenticated != Some(true) {
        return None;
    }
    if !status
        .audiences
        .as_ref()
        .is_some_and(|a| a.iter().any(|x| x == audience))
    {
        return None;
    }
    let user = status.user.as_ref()?;
    if user.username.as_deref() != Some(service_account) {
        return None;
    }
    let pod = user.extra.as_ref()?.get(POD_NAME_EXTRA)?.first()?;
    (!pod.is_empty()).then(|| pod.clone())
}

/// Checks tokens with the API server (`authentication.k8s.io/v1`
/// `TokenReview`; RBAC: `create` on `tokenreviews`).
#[cfg(feature = "k8s")]
pub struct TokenReviewVerifier {
    pub client: kube::Client,
    pub audience: String,
    pub service_account: String,
}

#[cfg(feature = "k8s")]
impl TokenVerifier for TokenReviewVerifier {
    fn verify<'a>(&'a self, token: &'a str) -> VerifyFuture<'a> {
        use k8s_openapi::api::authentication::v1::{TokenReview, TokenReviewSpec};
        Box::pin(async move {
            let api: kube::Api<TokenReview> = kube::Api::all(self.client.clone());
            let review = TokenReview {
                spec: TokenReviewSpec {
                    token: token.to_owned(),
                    audiences: Some(vec![self.audience.clone()]),
                },
                ..Default::default()
            };
            let out = api.create(&Default::default(), &review).await?;
            Ok(out
                .status
                .as_ref()
                .and_then(|s| pod_from_review(s, &self.audience, &self.service_account)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counting(AtomicUsize);

    impl TokenVerifier for Counting {
        fn verify<'a>(&'a self, token: &'a str) -> VerifyFuture<'a> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let v = (token == "good").then(|| "w0".to_string());
            Box::pin(async move { Ok(v) })
        }
    }

    #[tokio::test]
    async fn verdicts_are_cached_and_bounded() {
        let v = CachedVerifier::new(Counting(AtomicUsize::new(0)), Duration::from_secs(60), 2);
        assert_eq!(v.verify("good").await.unwrap().as_deref(), Some("w0"));
        assert_eq!(v.verify("good").await.unwrap().as_deref(), Some("w0"));
        assert_eq!(v.verify("bad").await.unwrap(), None);
        assert_eq!(v.verify("bad").await.unwrap(), None);
        assert_eq!(v.inner.0.load(Ordering::SeqCst), 2);
        // Over the cap: the map is cleared, never grows past it.
        v.verify("other").await.unwrap();
        assert!(v.seen.lock().unwrap().len() <= 2);
        // Keyed by the token's hash, not the token.
        let hashed: [u8; 32] = Sha256::digest(b"other").into();
        assert!(v.seen.lock().unwrap().contains_key(&hashed));
    }

    #[tokio::test]
    async fn expired_verdicts_are_checked_again() {
        let v = CachedVerifier::new(Counting(AtomicUsize::new(0)), Duration::ZERO, 10);
        v.verify("good").await.unwrap();
        v.verify("good").await.unwrap();
        assert_eq!(v.inner.0.load(Ordering::SeqCst), 2);
    }

    #[cfg(feature = "k8s")]
    #[test]
    fn token_reviews_must_name_a_worker_pod_for_this_audience() {
        use k8s_openapi::api::authentication::v1::{TokenReviewStatus, UserInfo};
        let status = |auth: bool, aud: &[&str], user: &str, pod: Option<&str>| TokenReviewStatus {
            authenticated: Some(auth),
            audiences: Some(aud.iter().map(|s| s.to_string()).collect()),
            user: Some(UserInfo {
                username: Some(user.into()),
                extra: pod.map(|p| {
                    [(POD_NAME_EXTRA.to_string(), vec![p.to_string()])]
                        .into_iter()
                        .collect()
                }),
                ..Default::default()
            }),
            error: None,
        };
        let sa = DEFAULT_WORKER_SERVICE_ACCOUNT;
        let ok = status(true, &[AUDIENCE], sa, Some("herdr-worker-3"));
        assert_eq!(
            pod_from_review(&ok, AUDIENCE, sa).as_deref(),
            Some("herdr-worker-3")
        );
        for bad in [
            status(false, &[AUDIENCE], sa, Some("w")),
            status(true, &["herdr-cluster"], sa, Some("w")),
            status(true, &[], sa, Some("w")),
            status(
                true,
                &[AUDIENCE],
                "system:serviceaccount:herdr:default",
                Some("w"),
            ),
            status(true, &[AUDIENCE], sa, None),
            status(true, &[AUDIENCE], sa, Some("")),
        ] {
            assert_eq!(pod_from_review(&bad, AUDIENCE, sa), None, "{bad:?}");
        }
    }
}
