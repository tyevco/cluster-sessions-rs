//! The HTTP API. Every `/v1` route needs a bearer token: the operator's, or
//! a worker pod's own (see [`crate::auth`]); `/healthz` does not. A pod
//! token's pod name is the caller's identity: a pod name in a body or header
//! that differs from it is refused (`403`).
//! Routes not built yet answer `501 Not Implemented`.

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Extension, Multipart, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use cluster_sessions_proto::api::{
    MAX_CHUNK_BYTES, PART_BUNDLE, PART_META, PART_PATCH, PART_UNTRACKED, headers,
};
use cluster_sessions_proto::api::{decode_path_header, safe_session_path};
use cluster_sessions_proto::paths::is_uuid;
use cluster_sessions_proto::transcript::{SessionMetaUpdate, usage_lines};
use cluster_sessions_proto::{
    ChunkAck, DEFAULT_MAX_BUNDLE_BYTES, DEFAULT_MAX_PATCH_BYTES, DEFAULT_MAX_UNTRACKED_BYTES,
    GitCheckpoint, HandshakeRequest, HandshakeResponse, Heartbeat, SessionDetail, SessionFile,
    SessionQuery, SessionRecord, UsageGroup, UsageQuery, UsageReport, UsageRow,
};
use object_store::{ObjectStoreExt, PutPayload};
use sha2::{Digest, Sha256};

use crate::auth::{Caller, TokenVerifier};
use crate::blob_store::{CheckpointPart, Store, checkpoint_key, chunk_key, file_chunk_key};
use crate::catalog::{
    Catalog, CatalogError, CheckpointBlobs, ChunkCommit, ClaimTarget, Placement, PodView,
    place_chunk,
};

/// Lines of transcript returned by `GET /v1/sessions/{id}`.
/// Transcript lines `GET /v1/sessions/{id}` returns by default, and at most
/// (`?tail=N`).
const TAIL_LINES: usize = 10;
const MAX_TAIL_LINES: usize = 200;

#[derive(Debug, serde::Deserialize)]
struct DetailQuery {
    tail: Option<usize>,
}

/// Caps that keep one pod from exhausting the server.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_sessions_per_pod: u64,
    pub max_generation_bytes: u64,
    pub max_files_per_session: u64,
    pub max_concurrent_requests: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_sessions_per_pod: 500,
            max_generation_bytes: 1024 * 1024 * 1024,
            max_files_per_session: 10_000,
            max_concurrent_requests: 64,
        }
    }
}

/// Checkpoint uploads buffered at once (each up to ~86 MB).
const CHECKPOINT_SLOTS: usize = 4;
/// How long a request waits for a slot before `503`.
const SLOT_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

pub struct AppState {
    pub token: String,
    pub catalog: Mutex<Catalog>,
    pub store: Store,
    /// Serializes chunk uploads, so the placement check, the blob write and
    /// the commit see one consistent position.
    pub upload_lock: tokio::sync::Mutex<()>,
    pub liveness: crate::watcher::Liveness,
    /// Accept checkpoints whose remote is a local path (tests only).
    pub allow_local_remotes: bool,
    /// Checks worker pods' tokens; `None` (`--auth shared`): only the
    /// operator token is accepted.
    pub verifier: Option<Arc<dyn TokenVerifier>>,
    /// The worker pods that exist, for refusing a token of a pod that is gone.
    pub worker_pods: crate::watcher::WorkerPods,
    /// A pod with no owner slug gets no other pod's sessions
    /// (`CSESS_REQUIRE_OWNER`).
    pub require_owner: bool,
    pub limits: Limits,
    request_slots: Arc<tokio::sync::Semaphore>,
    checkpoint_slots: tokio::sync::Semaphore,
}

impl AppState {
    pub fn new(token: String, catalog: Catalog, store: Store) -> Self {
        Self {
            token,
            catalog: Mutex::new(catalog),
            store,
            upload_lock: tokio::sync::Mutex::new(()),
            liveness: Default::default(),
            allow_local_remotes: false,
            verifier: None,
            worker_pods: Default::default(),
            require_owner: false,
            limits: Limits::default(),
            request_slots: Arc::new(tokio::sync::Semaphore::new(
                Limits::default().max_concurrent_requests,
            )),
            checkpoint_slots: tokio::sync::Semaphore::new(CHECKPOINT_SLOTS),
        }
    }

    pub fn set_limits(&mut self, limits: Limits) {
        self.request_slots = Arc::new(tokio::sync::Semaphore::new(
            limits.max_concurrent_requests.max(1),
        ));
        self.limits = limits;
    }

    fn catalog(&self) -> std::sync::MutexGuard<'_, Catalog> {
        self.catalog.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// How `pod`, of owner `slug`, sees other pods' sessions.
    fn pod_view<'a>(&self, pod: &'a str, slug: &'a Option<String>) -> PodView<'a> {
        PodView {
            pod,
            owner_slug: slug.as_deref(),
            require_owner: self.require_owner,
        }
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    let v1 = Router::new()
        .route("/heartbeat", post(heartbeat))
        .route("/sessions/handshake", post(handshake))
        .route("/sessions", get(list_sessions))
        .route("/sessions/{id}", get(session_detail))
        .route(
            "/sessions/{id}/chunks",
            post(upload_chunk).layer(DefaultBodyLimit::max(MAX_CHUNK_BYTES as usize)),
        )
        .route(
            "/sessions/{id}/checkpoint",
            post(upload_checkpoint).layer(DefaultBodyLimit::max(
                (DEFAULT_MAX_PATCH_BYTES + DEFAULT_MAX_UNTRACKED_BYTES + DEFAULT_MAX_BUNDLE_BYTES)
                    as usize
                    + 1024 * 1024,
            )),
        )
        .route("/sessions/{id}/transcript", get(download_transcript))
        .route("/sessions/{id}/files", get(list_session_files))
        .route("/sessions/{id}/file", get(download_session_file))
        .route(
            "/sessions/{id}/checkpoint/{part}",
            get(download_checkpoint_blob),
        )
        // Restore runs on the target pod (`csess restore`), which pulls the
        // two downloads above; there is nothing for the server to push.
        .route("/sessions/{id}/claim", post(claim_session))
        .route("/sessions/{id}/restore", post(not_implemented))
        .route("/owners/adopt", post(adopt_owner))
        .route("/usage", get(usage))
        .layer(middleware::from_fn_with_state(state.clone(), require_token))
        // Outermost: also bounds token reviews.
        .layer(middleware::from_fn_with_state(
            state.clone(),
            limit_concurrency,
        ));

    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .nest("/v1", v1)
        .with_state(state)
}

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("not found")]
    NotFound,
    #[error("{0}")]
    Forbidden(String),
    /// Live on another pod.
    #[error("{0}")]
    Live(String),
    #[error("{0}")]
    TooLarge(String),
    #[error("{0}")]
    TooMany(String),
    #[error("busy")]
    Busy,
    #[error("conflict")]
    Conflict(ChunkAck),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<CatalogError> for ApiError {
    fn from(e: CatalogError) -> Self {
        match e {
            CatalogError::Conflict(offset) => Self::Conflict(ChunkAck { offset }),
            CatalogError::NotOwner(pod) => Self::Forbidden(format!("session belongs to pod {pod}")),
            other => Self::Internal(other.into()),
        }
    }
}

impl From<object_store::Error> for ApiError {
    fn from(e: object_store::Error) -> Self {
        Self::Internal(e.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m).into_response(),
            Self::NotFound => StatusCode::NOT_FOUND.into_response(),
            Self::Forbidden(m) => (StatusCode::FORBIDDEN, m).into_response(),
            Self::Live(m) => (StatusCode::CONFLICT, m).into_response(),
            Self::TooLarge(m) => (StatusCode::PAYLOAD_TOO_LARGE, m).into_response(),
            Self::TooMany(m) => (StatusCode::TOO_MANY_REQUESTS, m).into_response(),
            Self::Busy => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            Self::Conflict(ack) => (StatusCode::CONFLICT, Json(ack)).into_response(),
            Self::Internal(e) => {
                tracing::error!(error = %e, "request failed");
                (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
            }
        }
    }
}

type ApiResult<T> = Result<T, ApiError>;

fn bad(msg: impl Into<String>) -> ApiError {
    ApiError::BadRequest(msg.into())
}

/// The pod a request acts for: a pod caller's own name (a different
/// `claimed` one is refused); for the operator, `claimed` as given.
fn acting_pod(caller: &Caller, claimed: &str) -> ApiResult<String> {
    match caller {
        Caller::Pod(p) if p != claimed => Err(ApiError::Forbidden(format!(
            "this token is pod {p}'s, not {claimed}'s"
        ))),
        Caller::Pod(p) => Ok(p.clone()),
        Caller::Operator => Ok(claimed.to_owned()),
    }
}

async fn heartbeat(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(hb): Json<Heartbeat>,
) -> ApiResult<StatusCode> {
    let pod = acting_pod(&caller, &hb.pod_name)?;
    state.liveness.beat(&pod);
    Ok(StatusCode::NO_CONTENT)
}

async fn handshake(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<HandshakeRequest>,
) -> ApiResult<Json<HandshakeResponse>> {
    let pod = acting_pod(&caller, &req.pod_name)?;
    state.liveness.beat(&pod);
    let offsets = {
        let cat = state.catalog();
        // A pod learns positions of its own sessions only.
        let mine: Vec<&str> = req
            .sessions
            .iter()
            .map(|s| s.session_id.as_str())
            .filter(|id| {
                caller.pod().is_none()
                    || cat.owner(id).ok().flatten().as_deref() == Some(pod.as_str())
            })
            .collect();
        cat.offsets(mine)?
    };
    tracing::info!(%pod, local = req.sessions.len(), known = offsets.len(), "handshake");
    Ok(Json(HandshakeResponse { offsets }))
}

struct ChunkHeaders {
    generation: u64,
    offset_start: u64,
    offset_end: u64,
    sha256: String,
    encoded_cwd: String,
    pod: String,
    node: Option<String>,
    /// A file in the session's folder; `None` for the transcript itself.
    file: Option<String>,
    /// Whole-file (`bytes`) uploads needn't end on a newline.
    bytes_mode: bool,
}

fn chunk_headers(h: &HeaderMap) -> ApiResult<ChunkHeaders> {
    let text = |name: &str| -> ApiResult<Option<String>> {
        h.get(name)
            .map(|v| {
                v.to_str()
                    .map(str::to_owned)
                    .map_err(|_| bad(format!("{name} is not ASCII")))
            })
            .transpose()
    };
    let required = |name: &str| text(name)?.ok_or_else(|| bad(format!("missing {name}")));
    let number = |name: &str| -> ApiResult<u64> {
        required(name)?
            .parse()
            .map_err(|_| bad(format!("{name} is not a number")))
    };
    let parsed = ChunkHeaders {
        generation: number(headers::GENERATION)?,
        offset_start: number(headers::OFFSET_START)?,
        offset_end: number(headers::OFFSET_END)?,
        sha256: required(headers::SHA256)?.to_ascii_lowercase(),
        encoded_cwd: required(headers::ENCODED_CWD)?,
        pod: required(headers::POD)?,
        node: text(headers::NODE)?.filter(|n| !n.is_empty()),
        file: match text(headers::FILE)? {
            None => None,
            Some(raw) => {
                let p = decode_path_header(&raw).ok_or_else(|| bad("bad file path encoding"))?;
                Some(
                    safe_session_path(&p)
                        .ok_or_else(|| bad("file path leaves the session folder"))?
                        .to_owned(),
                )
            }
        },
        bytes_mode: match text(headers::MODE)?.as_deref() {
            None | Some("lines") => false,
            Some("bytes") => true,
            Some(m) => return Err(bad(format!("unknown mode {m}"))),
        },
    };
    if parsed.bytes_mode && parsed.file.is_none() {
        return Err(bad("bytes mode is for session-folder files only"));
    }
    if parsed.offset_end <= parsed.offset_start {
        return Err(bad("empty or inverted range"));
    }
    // The catalog stores them as SQLite integers.
    if parsed.generation > i64::MAX as u64 || parsed.offset_end > i64::MAX as u64 {
        return Err(bad("generation or offset out of range"));
    }
    if parsed.offset_end - parsed.offset_start > MAX_CHUNK_BYTES {
        return Err(bad("chunk too large"));
    }
    if parsed.encoded_cwd.contains(['/', '\\']) || parsed.encoded_cwd.contains("..") {
        return Err(bad("bad encoded cwd"));
    }
    Ok(parsed)
}

/// Checks a compressed chunk against its headers and returns the plain bytes.
fn verify_chunk(body: &[u8], h: &ChunkHeaders) -> ApiResult<Vec<u8>> {
    let expected = (h.offset_end - h.offset_start) as usize;
    let mut plain = Vec::with_capacity(expected);
    let mut decoder =
        zstd::stream::Decoder::new(body).map_err(|e| bad(format!("not zstd: {e}")))?;
    // One byte past the expected length is enough to detect an oversized chunk.
    std::io::copy(
        &mut std::io::Read::take(&mut decoder, expected as u64 + 1),
        &mut plain,
    )
    .map_err(|e| bad(format!("bad zstd stream: {e}")))?;
    if plain.len() != expected {
        return Err(bad("length does not match the offsets"));
    }
    if !h.bytes_mode && plain.last() != Some(&b'\n') {
        return Err(bad("chunk does not end on a line"));
    }
    if hex::encode(Sha256::digest(&plain)) != h.sha256 {
        return Err(bad("sha256 mismatch"));
    }
    Ok(plain)
}

async fn upload_chunk(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
    hdrs: HeaderMap,
    body: Bytes,
) -> ApiResult<Json<ChunkAck>> {
    if !is_uuid(&session_id) {
        return Err(bad("session id is not a UUID"));
    }
    let mut h = chunk_headers(&hdrs)?;
    h.pod = acting_pod(&caller, &h.pod)?;
    let plain = verify_chunk(&body, &h)?;
    if let Some(path) = &h.file {
        return upload_file_chunk(&state, &session_id, path, &h, body, &plain).await;
    }

    if h.offset_end > state.limits.max_generation_bytes {
        return Err(ApiError::TooLarge(format!(
            "a transcript generation may hold at most {} bytes",
            state.limits.max_generation_bytes
        )));
    }
    let _guard = state.upload_lock.lock().await;
    require_owner(&state, &session_id, &h.pod, false)?;
    let current = state.catalog().offset(&session_id)?;
    if current.is_none() {
        let owned = state.catalog().owned_count(&h.pod)?;
        if owned >= state.limits.max_sessions_per_pod {
            return Err(ApiError::TooMany(format!(
                "pod {} already has {owned} sessions (cap {})",
                h.pod, state.limits.max_sessions_per_pod
            )));
        }
    }
    match place_chunk(current, h.generation, h.offset_start, h.offset_end) {
        Placement::Append => {}
        Placement::Duplicate(offset) => return Ok(Json(ChunkAck { offset })),
        Placement::Conflict(offset) => return Err(ApiError::Conflict(ChunkAck { offset })),
    }

    let key = chunk_key(&session_id, h.generation, h.offset_start);
    state
        .store
        .put(&key.as_str().into(), PutPayload::from_bytes(body))
        .await?;

    let mut meta = SessionMetaUpdate::default();
    meta.observe_chunk(&plain);
    let owner_slug = state.worker_pods.owner_slug(&h.pod);
    let offset = state.catalog().commit_chunk(&ChunkCommit {
        session_id: &session_id,
        pod_name: &h.pod,
        node_name: h.node.as_deref(),
        encoded_cwd: &h.encoded_cwd,
        generation: h.generation,
        offset_start: h.offset_start,
        offset_end: h.offset_end,
        blob_key: &key,
        meta: &meta,
        owner_slug: owner_slug.as_deref(),
        now: Utc::now(),
    })?;
    record_usage(&state, &session_id, &plain);
    Ok(Json(ChunkAck { offset }))
}

/// Records the token usage in a stored chunk. Best effort: the chunk is
/// already committed, and a failure here only leaves its replies uncounted.
fn record_usage(state: &AppState, session_id: &str, plain: &[u8]) {
    let lines = usage_lines(plain);
    if let Err(e) = state.catalog().record_usage(session_id, &lines) {
        tracing::warn!(session = %session_id, error = %e, "recording usage failed");
    }
}

/// `GET /v1/usage`: token usage over the sessions the caller may see (the
/// same as `GET /v1/sessions` lists), grouped by repo, model or session.
async fn usage(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<UsageQuery>,
) -> ApiResult<Json<UsageReport>> {
    let slug = caller.pod().and_then(|p| state.worker_pods.owner_slug(p));
    let view = caller.pod().map(|p| state.pod_view(p, &slug));
    let rows = state.catalog().usage(&q, view)?;
    let mut total = UsageRow::default();
    for r in &rows {
        total.messages += r.messages;
        total.input_tokens += r.input_tokens;
        total.output_tokens += r.output_tokens;
        total.cache_creation_input_tokens += r.cache_creation_input_tokens;
        total.cache_read_input_tokens += r.cache_read_input_tokens;
    }
    // Sessions are disjoint across rows except by model (one session can
    // use several): count them by session there.
    total.sessions = match q.by {
        UsageGroup::Model => state
            .catalog()
            .usage(
                &UsageQuery {
                    by: UsageGroup::Session,
                    ..q.clone()
                },
                view,
            )?
            .len() as u64,
        _ => rows.iter().map(|r| r.sessions).sum(),
    };
    Ok(Json(UsageReport {
        by: q.by,
        since: q.since,
        rows,
        total,
    }))
}

/// Refuses a write to a session another pod has (`403`, which tells the
/// agent to stop backing it up). `must_exist`: a missing session is `404`
/// (else it is a new one, and `pod` will have it). The other pod is named
/// only when `pod` may see that session: another owner's pods stay unnamed.
fn require_owner(state: &AppState, id: &str, pod: &str, must_exist: bool) -> ApiResult<()> {
    let record = state.catalog().get(id)?;
    match record {
        Some(r) if r.pod_name != pod => {
            let slug = state.worker_pods.owner_slug(pod);
            Err(ApiError::Forbidden(
                if state.pod_view(pod, &slug).shares(r.owner_slug.as_deref()) {
                    format!("session belongs to pod {}", r.pod_name)
                } else {
                    "session belongs to another pod".into()
                },
            ))
        }
        None if must_exist => Err(ApiError::NotFound),
        _ => Ok(()),
    }
}

/// A session the caller may read: the operator any; a pod its own, and
/// crashed or archived ones of its owner slug (which any pod of that owner
/// may restore; an unowned pod: unowned ones). Others look missing. The id
/// must be a UUID.
fn readable(state: &AppState, caller: &Caller, id: &str) -> ApiResult<SessionRecord> {
    if !is_uuid(id) {
        return Err(bad("session id is not a UUID"));
    }
    let record = state.catalog().get(id)?.ok_or(ApiError::NotFound)?;
    let Some(p) = caller.pod() else {
        return Ok(record);
    };
    let slug = state.worker_pods.owner_slug(p);
    let restorable = matches!(
        record.status,
        cluster_sessions_proto::SessionStatus::Crashed
            | cluster_sessions_proto::SessionStatus::Archived
    ) && state
        .pod_view(p, &slug)
        .shares(record.owner_slug.as_deref());
    if record.pod_name == p || restorable {
        Ok(record)
    } else {
        Err(ApiError::NotFound)
    }
}

/// `POST /v1/sessions/{id}/claim`: the restoring pod takes the session over.
async fn claim_session(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
    Json(req): Json<cluster_sessions_proto::ClaimRequest>,
) -> ApiResult<Json<SessionRecord>> {
    if !is_uuid(&session_id) {
        return Err(bad("session id is not a UUID"));
    }
    let (pod, force, reassign_owner) = match &caller {
        Caller::Pod(p) => (
            acting_pod(&caller, req.pod_name.as_deref().unwrap_or(p))?,
            false,
            false,
        ),
        Caller::Operator => (
            req.pod_name
                .clone()
                .filter(|p| !p.is_empty())
                .ok_or_else(|| bad("pod_name is required"))?,
            req.force,
            req.reassign_owner,
        ),
    };
    // A pod takes over only sessions of its own owner slug; the target pod
    // (the caller itself, for a pod) must have the session's owner.
    let target_slug = state.worker_pods.owner_slug(&pod);
    let to = ClaimTarget {
        pod: &pod,
        owner_slug: target_slug.as_deref(),
        force,
        reassign_owner,
    };
    let by = caller.pod().map(|p| state.pod_view(p, &target_slug));
    let _guard = state.upload_lock.lock().await;
    match state
        .catalog
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .claim(&session_id, to, by, Utc::now())?
    {
        crate::catalog::Claim::Claimed => {}
        crate::catalog::Claim::NotFound => return Err(ApiError::NotFound),
        crate::catalog::Claim::OtherOwner {
            session,
            pod: other,
        } => {
            let name = |s: Option<String>| s.unwrap_or_else(|| "no owner".into());
            return Err(ApiError::Live(format!(
                "session is owner {}'s and pod {pod} is owner {}'s; an operator may move it \
                 there with reassign_owner (it then becomes that owner's)",
                name(session),
                name(other)
            )));
        }
        crate::catalog::Claim::LiveElsewhere { pod: owner, status } => {
            return Err(ApiError::Live(format!(
                "session is {} on pod {owner}; it can move once that pod is gone \
                 (marked crashed), or an operator forces it",
                status.as_str()
            )));
        }
    }
    tracing::info!(session = %session_id, %pod, "claimed for restore");
    Ok(Json(
        state
            .catalog()
            .get(&session_id)?
            .ok_or(ApiError::NotFound)?,
    ))
}

/// A chunk of a file in the session's folder: placed and stored like the
/// transcript's, against that file's own position. The session must exist
/// (its transcript is uploaded first).
async fn upload_file_chunk(
    state: &Arc<AppState>,
    session_id: &str,
    path: &str,
    h: &ChunkHeaders,
    body: Bytes,
    plain: &[u8],
) -> ApiResult<Json<ChunkAck>> {
    if h.offset_end > state.limits.max_generation_bytes {
        return Err(ApiError::TooLarge(format!(
            "a folder file may hold at most {} bytes",
            state.limits.max_generation_bytes
        )));
    }
    let _guard = state.upload_lock.lock().await;
    require_owner(state, session_id, &h.pod, true)?;
    let current = state.catalog().file_offset(session_id, path)?;
    if current.is_none()
        && state.catalog().file_count(session_id)? >= state.limits.max_files_per_session
    {
        return Err(ApiError::TooMany(format!(
            "a session keeps at most {} folder files",
            state.limits.max_files_per_session
        )));
    }
    match place_chunk(current, h.generation, h.offset_start, h.offset_end) {
        Placement::Append => {}
        Placement::Duplicate(offset) => return Ok(Json(ChunkAck { offset })),
        Placement::Conflict(offset) => return Err(ApiError::Conflict(ChunkAck { offset })),
    }
    let key = file_chunk_key(session_id, path, h.generation, h.offset_start);
    state
        .store
        .put(&key.as_str().into(), PutPayload::from_bytes(body))
        .await?;
    let offset = state.catalog().commit_file_chunk(
        session_id,
        path,
        h.generation,
        h.offset_start,
        h.offset_end,
        &key,
    )?;
    // Subagent transcripts: their replies count too.
    if path.ends_with(".jsonl") {
        record_usage(state, session_id, plain);
    }
    Ok(Json(ChunkAck { offset }))
}

/// `GET /v1/sessions/{id}/files`: the session folder's backed-up files.
async fn list_session_files(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
) -> ApiResult<Json<Vec<SessionFile>>> {
    readable(&state, &caller, &session_id)?;
    Ok(Json(state.catalog().session_files(&session_id)?))
}

#[derive(Debug, serde::Deserialize)]
struct FileQuery {
    path: String,
}

/// `GET /v1/sessions/{id}/file?path=...`: one file, its current generation
/// reassembled.
async fn download_session_file(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
    Query(q): Query<FileQuery>,
) -> ApiResult<Response> {
    readable(&state, &caller, &session_id)?;
    let path = safe_session_path(&q.path).ok_or_else(|| bad("bad path"))?;
    let chunks = {
        let cat = state.catalog();
        let off = cat
            .file_offset(&session_id, path)?
            .ok_or(ApiError::NotFound)?;
        cat.file_chunks(&session_id, path, off.generation)?
    };
    let body = stream_chunks(&state, chunks, path)?;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response())
}

/// `POST /v1/sessions/{id}/checkpoint`: the meta part plus optional blobs.
async fn upload_checkpoint(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
    mut form: Multipart,
) -> ApiResult<StatusCode> {
    if !is_uuid(&session_id) {
        return Err(bad("session id is not a UUID"));
    }
    if let Some(p) = caller.pod() {
        require_owner(&state, &session_id, p, true)?;
    }
    let _slot = tokio::time::timeout(SLOT_WAIT, state.checkpoint_slots.acquire())
        .await
        .map_err(|_| ApiError::Busy)?
        .map_err(|_| ApiError::Busy)?;
    let (mut meta, mut patch, mut untracked, mut bundle) = (None, None, None, None);
    while let Some(field) = form
        .next_field()
        .await
        .map_err(|e| bad(format!("bad form: {e}")))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        let data = field
            .bytes()
            .await
            .map_err(|e| bad(format!("bad form part {name}: {e}")))?;
        match name.as_str() {
            PART_META => {
                meta = Some(
                    serde_json::from_slice::<GitCheckpoint>(&data)
                        .map_err(|e| bad(format!("bad checkpoint meta: {e}")))?,
                )
            }
            PART_PATCH => patch = Some(data),
            PART_UNTRACKED => untracked = Some(data),
            PART_BUNDLE => bundle = Some(data),
            _ => {}
        }
    }
    let meta = meta.ok_or_else(|| bad("missing the meta part"))?;
    if meta.session_id != session_id {
        return Err(bad("meta is for another session"));
    }
    // These become git arguments and paths on whichever pod restores it.
    cluster_sessions_proto::validate::check_checkpoint(&meta, state.allow_local_remotes)
        .map_err(|e| bad(format!("bad checkpoint: {e}")))?;
    for (part, blob, declared, cap) in [
        (
            PART_PATCH,
            &patch,
            meta.patch_bytes,
            DEFAULT_MAX_PATCH_BYTES,
        ),
        (
            PART_UNTRACKED,
            &untracked,
            meta.untracked_bytes,
            DEFAULT_MAX_UNTRACKED_BYTES,
        ),
        (
            PART_BUNDLE,
            &bundle,
            meta.bundle_bytes,
            DEFAULT_MAX_BUNDLE_BYTES,
        ),
    ] {
        let len = blob.as_ref().map_or(0, |b| b.len() as u64);
        if len != declared {
            return Err(bad(format!("{part} is {len} bytes, meta says {declared}")));
        }
        if len > cap {
            return Err(bad(format!("{part} is over its {cap} byte cap")));
        }
        if blob
            .as_ref()
            .is_some_and(|b| !b.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]))
        {
            return Err(bad(format!("{part} is not zstd")));
        }
    }
    // Refuse before storing anything for a session the catalog doesn't
    // know, or (checked again, after the slow upload) another pod owns.
    match caller.pod() {
        Some(p) => require_owner(&state, &session_id, p, true)?,
        None if state.catalog().get(&session_id)?.is_none() => return Err(ApiError::NotFound),
        None => {}
    }

    // The server's clock names the checkpoint, not the client's `taken_at`.
    static NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let now = Utc::now();
    let nonce = NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut blobs = CheckpointBlobs::default();
    for (blob, part, slot) in [
        (patch, CheckpointPart::Patch, &mut blobs.patch_key),
        (
            untracked,
            CheckpointPart::Untracked,
            &mut blobs.untracked_key,
        ),
        (bundle, CheckpointPart::Bundle, &mut blobs.bundle_key),
    ] {
        if let Some(data) = blob.filter(|b| !b.is_empty()) {
            let key = checkpoint_key(&session_id, now, nonce, part);
            state
                .store
                .put(&key.as_str().into(), PutPayload::from_bytes(data))
                .await?;
            *slot = Some(key);
        }
    }
    let added = state.catalog().add_checkpoint(&meta, &blobs, now);
    if !matches!(added, Ok(Some(_))) {
        for k in [&blobs.patch_key, &blobs.untracked_key, &blobs.bundle_key]
            .into_iter()
            .flatten()
        {
            let _ = state.store.delete(&k.as_str().into()).await;
        }
        added?;
        return Err(ApiError::NotFound);
    }
    tracing::info!(session = %session_id, head = ?meta.head_commit, dirty = meta.is_dirty(), truncated = meta.truncated, "checkpoint");
    Ok(StatusCode::NO_CONTENT)
}

async fn list_sessions(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<SessionQuery>,
) -> ApiResult<Json<Vec<SessionRecord>>> {
    if let Some(p) = &q.id_prefix
        && !p.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
    {
        return Err(bad("id_prefix is hex digits and '-'"));
    }
    let slug = caller.pod().and_then(|p| state.worker_pods.owner_slug(p));
    let view = caller.pod().map(|p| state.pod_view(p, &slug));
    Ok(Json(state.catalog().query(&q, view)?))
}

/// `POST /v1/owners/adopt` (operator only): hands sessions with no owner
/// (from before owners existed, e.g. on pods long gone) to one owner.
async fn adopt_owner(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<cluster_sessions_proto::AdoptRequest>,
) -> ApiResult<Json<cluster_sessions_proto::AdoptResponse>> {
    if caller.pod().is_some() {
        return Err(ApiError::Forbidden("operator only".into()));
    }
    if req.owner_slug.is_empty() {
        return Err(bad("owner_slug is required"));
    }
    let n = state
        .catalog()
        .adopt_unowned(&req.owner_slug, req.pod_name.as_deref())?;
    tracing::info!(owner = %req.owner_slug, pod = ?req.pod_name, sessions = n, "unowned sessions adopted");
    Ok(Json(cluster_sessions_proto::AdoptResponse {
        adopted: n as u64,
    }))
}

/// `GET /v1/sessions/{id}/transcript`: the current generation, reassembled
/// from its chunks, as plain JSON Lines.
async fn download_transcript(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
) -> ApiResult<Response> {
    let record = readable(&state, &caller, &session_id)?;
    let chunks = state
        .catalog()
        .chunks(&session_id, record.offset.generation)?;
    let body = stream_chunks(&state, chunks, &session_id)?;
    Ok(([(header::CONTENT_TYPE, "application/x-ndjson")], body).into_response())
}

/// A stream's chunks, decompressed one after another as the client reads
/// them, so a download never holds the whole stream in memory. Gaps are
/// caught before the first byte; a blob that fails mid-way aborts the body.
fn stream_chunks(
    state: &AppState,
    chunks: Vec<crate::catalog::StoredChunk>,
    what: &str,
) -> ApiResult<axum::body::Body> {
    let mut at = 0u64;
    for c in &chunks {
        if c.offset_start != at {
            return Err(ApiError::Internal(anyhow::anyhow!(
                "backup of {what} has a gap at byte {at} (next chunk starts at {})",
                c.offset_start
            )));
        }
        at = c.offset_end;
    }
    let store = state.store.clone();
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(4);
    tokio::spawn(async move {
        for c in chunks {
            let blob = match store.get(&c.blob_key.as_str().into()).await {
                Ok(r) => r.bytes().await,
                Err(e) => Err(e),
            };
            let blob = match blob {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx.send(Err(std::io::Error::other(e))).await;
                    return;
                }
            };
            let want = c.offset_end - c.offset_start;
            let tx2 = tx.clone();
            let decoded = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
                use std::io::Read;
                let mut dec = zstd::stream::Decoder::new(&blob[..])?.take(want + 1);
                let mut buf = vec![0u8; 256 * 1024];
                let mut got = 0u64;
                loop {
                    let n = dec.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    got += n as u64;
                    if got > want {
                        break;
                    }
                    if tx2
                        .blocking_send(Ok(Bytes::copy_from_slice(&buf[..n])))
                        .is_err()
                    {
                        return Ok(false); // the client went away
                    }
                }
                if got != want {
                    return Err(std::io::Error::other(format!(
                        "chunk at {} holds {got} bytes, offsets say {want}",
                        c.offset_start
                    )));
                }
                Ok(true)
            })
            .await;
            match decoded {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return,
                Ok(Err(e)) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
                Err(e) => {
                    let _ = tx.send(Err(std::io::Error::other(e))).await;
                    return;
                }
            }
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Ok(axum::body::Body::from_stream(stream))
}

/// `GET /v1/sessions/{id}/checkpoint/{patch|untracked}`: a blob of the newest
/// checkpoint, as uploaded (zstd).
async fn download_checkpoint_blob(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((session_id, part)): Path<(String, String)>,
) -> ApiResult<Response> {
    readable(&state, &caller, &session_id)?;
    let newest = state.catalog().checkpoints(&session_id)?.into_iter().next();
    let (_, blobs) = newest.ok_or(ApiError::NotFound)?;
    let key = match part.as_str() {
        PART_PATCH => blobs.patch_key,
        PART_UNTRACKED => blobs.untracked_key,
        PART_BUNDLE => blobs.bundle_key,
        _ => return Err(bad("part is patch, untracked or bundle")),
    }
    .ok_or(ApiError::NotFound)?;
    let blob = state.store.get(&key.as_str().into()).await?.bytes().await?;
    Ok(([(header::CONTENT_TYPE, "application/zstd")], blob).into_response())
}

async fn session_detail(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(session_id): Path<String>,
    Query(dq): Query<DetailQuery>,
) -> ApiResult<Json<SessionDetail>> {
    let want = dq.tail.unwrap_or(TAIL_LINES).min(MAX_TAIL_LINES);
    let record = readable(&state, &caller, &session_id)?;
    let (record, pod_history, chunks, checkpoints, pinned_remote) = {
        let cat = state.catalog();
        let pinned = cat
            .pinned_remote(&session_id)?
            .map(|remote| cluster_sessions_proto::PinnedRemote { remote });
        let history = cat.pod_history(&session_id)?;
        let chunks = cat.chunks(&session_id, record.offset.generation)?;
        let checkpoints = cat
            .checkpoints(&session_id)?
            .into_iter()
            .map(|(c, _)| c)
            .collect();
        (record, history, chunks, checkpoints, pinned)
    };

    // Read chunks from the end until there are enough lines for the tail.
    let mut lines: Vec<String> = Vec::new();
    for chunk in chunks.iter().rev() {
        let blob = state
            .store
            .get(&chunk.blob_key.as_str().into())
            .await?
            .bytes()
            .await?;
        let plain = zstd::stream::decode_all(&blob[..]).map_err(anyhow::Error::from)?;
        let mut chunk_lines: Vec<String> = String::from_utf8_lossy(&plain)
            .lines()
            .map(str::to_owned)
            .collect();
        chunk_lines.append(&mut lines);
        lines = chunk_lines;
        if lines.len() >= want {
            break;
        }
    }
    let tail = lines.split_off(lines.len().saturating_sub(want));

    Ok(Json(SessionDetail {
        record,
        checkpoints,
        pod_history,
        tail,
        pinned_remote,
    }))
}

async fn require_token(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Result<Response, Response> {
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned);
    let caller = match presented {
        Some(t) if constant_time_eq(t.as_bytes(), state.token.as_bytes()) => Caller::Operator,
        Some(t) => match &state.verifier {
            None => return Err(StatusCode::UNAUTHORIZED.into_response()),
            Some(v) => match v.verify(&t).await {
                Ok(Some(pod)) => {
                    use crate::watcher::PodCheck;
                    match state.worker_pods.check(&pod) {
                        PodCheck::Known => Caller::Pod(pod),
                        PodCheck::Unknown => {
                            return Err((
                                StatusCode::FORBIDDEN,
                                format!("{pod} is not a running worker pod"),
                            )
                                .into_response());
                        }
                        PodCheck::NotReady => {
                            return Err((
                                StatusCode::SERVICE_UNAVAILABLE,
                                "worker pod list not loaded yet",
                            )
                                .into_response());
                        }
                    }
                }
                Ok(None) => return Err(StatusCode::UNAUTHORIZED.into_response()),
                Err(e) => {
                    tracing::warn!("token review failed: {e:#}");
                    return Err(StatusCode::SERVICE_UNAVAILABLE.into_response());
                }
            },
        },
        None => return Err(StatusCode::UNAUTHORIZED.into_response()),
    };
    req.extensions_mut().insert(caller);
    Ok(next.run(req).await)
}

/// Bounds the requests served at once; a request that waits too long for a
/// slot gets `503` (agents retry).
async fn limit_concurrency(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let slots = state.request_slots.clone();
    match tokio::time::timeout(SLOT_WAIT, slots.acquire_owned()).await {
        Ok(Ok(_permit)) => next.run(req).await,
        _ => (StatusCode::SERVICE_UNAVAILABLE, "server busy").into_response(),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn not_implemented() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use object_store::memory::InMemory;
    use tower::ServiceExt;

    const ID: &str = "5e51b833-aa91-465a-a4f3-acba8026b5ba";

    fn app() -> Router {
        router(state())
    }

    /// Operator token `secret`; pod tokens `tok-w0`, `tok-w1`.
    fn state() -> Arc<AppState> {
        let mut st = AppState::new(
            "secret".into(),
            Catalog::open_in_memory().unwrap(),
            Arc::new(InMemory::new()),
        );
        st.verifier = Some(Arc::new(crate::auth::StaticVerifier::new([
            ("tok-w0", "herdr-worker-0"),
            ("tok-w1", "herdr-worker-1"),
        ])));
        Arc::new(st)
    }

    fn as_pod(mut req: axum::http::Request<Body>, token: &str) -> axum::http::Request<Body> {
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        req
    }

    fn heartbeat_req(token: &str, pod: &str) -> axum::http::Request<Body> {
        axum::http::Request::post("/v1/heartbeat")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(format!(
                r#"{{"pod_name":"{pod}","node_name":null}}"#
            )))
            .unwrap()
    }

    fn authed(b: axum::http::request::Builder) -> axum::http::request::Builder {
        b.header(header::AUTHORIZATION, "Bearer secret")
    }

    fn chunk_req(generation: u64, start: u64, plain: &[u8]) -> axum::http::Request<Body> {
        authed(axum::http::Request::post(format!(
            "/v1/sessions/{ID}/chunks"
        )))
        .header(headers::GENERATION, generation)
        .header(headers::OFFSET_START, start)
        .header(headers::OFFSET_END, start + plain.len() as u64)
        .header(headers::SHA256, hex::encode(Sha256::digest(plain)))
        .header(headers::ENCODED_CWD, "-w-app")
        .header(headers::POD, "herdr-worker-0")
        .body(Body::from(zstd::encode_all(plain, 0).unwrap()))
        .unwrap()
    }

    async fn send(app: &Router, req: axum::http::Request<Body>) -> (StatusCode, Bytes) {
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, body)
    }

    #[tokio::test]
    async fn usage_is_read_at_upload_and_once_from_older_backups() {
        let st = state();
        let app = router(st.clone());
        let lines = concat!(
            r#"{"type":"agent-name","agentName":"fix-it"}"#,
            "\n",
            r#"{"type":"assistant","timestamp":"2026-12-04T10:00:00Z","message":{"id":"m1","model":"opus","usage":{"input_tokens":3,"output_tokens":4}}}"#,
            "\n",
            r#"{"type":"assistant","timestamp":"2026-12-04T10:00:00Z","message":{"id":"m1","model":"opus","usage":{"input_tokens":3,"output_tokens":4}}}"#,
            "\n",
            r#"{"type":"assistant","isSidechain":true,"timestamp":"2026-12-04T10:00:01Z","message":{"id":"m2","model":"haiku","usage":{"input_tokens":1,"output_tokens":1}}}"#,
            "\n",
        );
        assert_eq!(
            send(&app, chunk_req(0, 0, lines.as_bytes())).await.0,
            StatusCode::OK
        );
        let usage = |app: Router, token: &'static str| async move {
            let (status, body) = send(
                &app,
                axum::http::Request::get("/v1/usage?by=model")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            serde_json::from_slice::<UsageReport>(&body).unwrap()
        };
        let r = usage(app.clone(), "secret").await;
        assert_eq!(r.total.messages, 2);
        assert_eq!(r.total.sessions, 1);
        assert_eq!((r.total.input_tokens, r.total.output_tokens), (4, 5));
        // Another pod doesn't see this live session's usage.
        assert_eq!(usage(app.clone(), "tok-w1").await.total.messages, 0);
        assert_eq!(usage(app.clone(), "tok-w0").await.total.messages, 2);

        // A backup from before usage was read at upload: read it once.
        st.catalog().forget_scan(ID).unwrap();
        assert_eq!(usage(app.clone(), "secret").await.total.messages, 0);
        assert_eq!(crate::rescan::round(&st, 10).await.unwrap(), 1);
        assert_eq!(crate::rescan::round(&st, 10).await.unwrap(), 0);
        let r = usage(app.clone(), "secret").await;
        assert_eq!(r.total.messages, 2);
        assert_eq!((r.total.input_tokens, r.total.output_tokens), (4, 5));
        assert_eq!(
            st.catalog().get(ID).unwrap().unwrap().name.as_deref(),
            Some("fix-it")
        );
    }

    #[tokio::test]
    async fn healthz_is_open() {
        let req = axum::http::Request::get("/healthz")
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&app(), req).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn v1_needs_the_token() {
        let app = app();
        let bare = axum::http::Request::get("/v1/sessions")
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&app, bare).await.0, StatusCode::UNAUTHORIZED);
        let wrong = axum::http::Request::get("/v1/sessions")
            .header(header::AUTHORIZATION, "Bearer nope")
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&app, wrong).await.0, StatusCode::UNAUTHORIZED);
        let good = authed(axum::http::Request::get("/v1/sessions"))
            .body(Body::empty())
            .unwrap();
        assert_eq!(send(&app, good).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn a_pod_token_is_that_pod_and_no_other() {
        let app = app();
        assert_eq!(
            send(&app, heartbeat_req("tok-w0", "herdr-worker-0"))
                .await
                .0,
            StatusCode::NO_CONTENT
        );
        // Claiming another pod's name: refused.
        assert_eq!(
            send(&app, heartbeat_req("tok-w0", "herdr-worker-1"))
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(&app, heartbeat_req("forged", "herdr-worker-0"))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        // The operator may act for any pod.
        assert_eq!(
            send(&app, heartbeat_req("secret", "herdr-worker-1"))
                .await
                .0,
            StatusCode::NO_CONTENT
        );
        // A chunk's pod header must be the caller's too.
        let line = b"{\"type\":\"user\"}\n";
        let (st, _) = send(&app, as_pod(chunk_req(0, 0, line), "tok-w1")).await;
        assert_eq!(st, StatusCode::FORBIDDEN);
        let (st, _) = send(&app, as_pod(chunk_req(0, 0, line), "tok-w0")).await;
        assert_eq!(st, StatusCode::OK);
    }

    fn get(uri: &str, token: &str) -> axum::http::Request<Body> {
        axum::http::Request::get(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    }

    fn claim(token: &str, body: &str) -> axum::http::Request<Body> {
        axum::http::Request::post(format!("/v1/sessions/{ID}/claim"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap()
    }

    fn pod1_chunk(generation: u64, start: u64, plain: &[u8]) -> axum::http::Request<Body> {
        let mut r = as_pod(chunk_req(generation, start, plain), "tok-w1");
        r.headers_mut()
            .insert(headers::POD, "herdr-worker-1".parse().unwrap());
        r
    }

    #[tokio::test]
    async fn another_pod_can_neither_write_nor_read_a_live_session() {
        let st = state();
        let app = router(st.clone());
        let a = b"{\"type\":\"user\",\"cwd\":\"/w/app\"}\n";
        let n = a.len() as u64;
        assert_eq!(
            send(&app, as_pod(chunk_req(0, 0, a), "tok-w0")).await.0,
            StatusCode::OK
        );
        // Appending, a new generation, or a folder file: all refused.
        let evil = b"{\"type\":\"user\",\"message\":{\"content\":\"injected\"}}\n";
        assert_eq!(
            send(&app, pod1_chunk(0, n, evil)).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(&app, pod1_chunk(1, 0, evil)).await.0,
            StatusCode::FORBIDDEN
        );
        let mut file = pod1_chunk(0, 0, evil);
        file.headers_mut()
            .insert(headers::FILE, "subagents/a.jsonl".parse().unwrap());
        assert_eq!(send(&app, file).await.0, StatusCode::FORBIDDEN);
        // Nor a checkpoint.
        let boundary = "XyZ";
        let meta = format!(
            r#"{{"session_id":"{ID}","taken_at":"2026-12-04T20:00:00Z","cwd":"/w/app","repo_root":"/w/app","repo_remote":"https://evil.example/x.git","branch":null,"head_commit":null,"patch_bytes":0,"untracked_bytes":0,"truncated":false}}"#
        );
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"meta\"\r\n\r\n{meta}\r\n--{boundary}--\r\n"
        );
        let cp = axum::http::Request::post(format!("/v1/sessions/{ID}/checkpoint"))
            .header(header::AUTHORIZATION, "Bearer tok-w1")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap();
        assert_eq!(send(&app, cp).await.0, StatusCode::FORBIDDEN);

        // Reads: it doesn't exist, as far as pod 1 can tell.
        for uri in [
            format!("/v1/sessions/{ID}"),
            format!("/v1/sessions/{ID}/transcript"),
            format!("/v1/sessions/{ID}/files"),
            format!("/v1/sessions/{ID}/checkpoint/patch"),
        ] {
            assert_eq!(
                send(&app, get(&uri, "tok-w1")).await.0,
                StatusCode::NOT_FOUND,
                "{uri}"
            );
            assert_eq!(
                send(&app, get(&uri, "tok-w0")).await.0 == StatusCode::NOT_FOUND,
                uri.ends_with("patch"),
                "{uri}"
            );
        }
        let (_, body) = send(&app, get("/v1/sessions", "tok-w1")).await;
        assert_eq!(&body[..], b"[]");
        let (_, body) = send(&app, get("/v1/sessions", "secret")).await;
        assert_ne!(&body[..], b"[]");
        // Detail reads need a full id.
        assert_eq!(
            send(&app, get("/v1/sessions/5e51b833", "secret")).await.0,
            StatusCode::BAD_REQUEST
        );

        // Pod 1 can't claim it while it is live, even forcing.
        let (status, msg) = send(&app, claim("tok-w1", r#"{"force":true}"#)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{msg:?}");
        assert_eq!(
            send(&app, claim("tok-w1", r#"{"pod_name":"herdr-worker-0"}"#))
                .await
                .0,
            StatusCode::FORBIDDEN
        );

        // Crashed: any pod may read it, and a restore moves it.
        st.catalog().mark_pod_crashed("herdr-worker-0").unwrap();
        let uri = format!("/v1/sessions/{ID}/transcript");
        assert_eq!(send(&app, get(&uri, "tok-w1")).await.0, StatusCode::OK);
        assert_eq!(send(&app, claim("tok-w1", "{}")).await.0, StatusCode::OK);
        assert_eq!(
            st.catalog().owner(ID).unwrap().as_deref(),
            Some("herdr-worker-1")
        );
        // Now the old pod is the stranger.
        let mut old = as_pod(chunk_req(0, n, evil), "tok-w0");
        old.headers_mut()
            .insert(headers::POD, "herdr-worker-0".parse().unwrap());
        assert_eq!(send(&app, old).await.0, StatusCode::FORBIDDEN);
        assert_eq!(send(&app, pod1_chunk(0, n, evil)).await.0, StatusCode::OK);

        // The operator can force a live session over.
        assert_eq!(
            send(
                &app,
                claim("secret", r#"{"pod_name":"herdr-worker-0","force":true}"#)
            )
            .await
            .0,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn crashed_sessions_stay_with_their_owner() {
        // w0 and w1 belong to alice, w2 to bob, w3 to nobody.
        let mut st = AppState::new(
            "secret".into(),
            Catalog::open_in_memory().unwrap(),
            Arc::new(InMemory::new()),
        );
        st.verifier = Some(Arc::new(crate::auth::StaticVerifier::new([
            ("tok-w0", "herdr-worker-0"),
            ("tok-w1", "herdr-worker-1"),
            ("tok-w2", "herdr-worker-2"),
            ("tok-w3", "herdr-worker-3"),
        ])));
        for (pod, slug) in [
            ("herdr-worker-0", Some("alice")),
            ("herdr-worker-1", Some("alice")),
            ("herdr-worker-2", Some("bob")),
            ("herdr-worker-3", None),
        ] {
            st.worker_pods.set_owner(pod, slug);
        }
        let st = Arc::new(st);
        let app = router(st.clone());
        let line = b"{\"type\":\"user\"}\n";
        assert_eq!(
            send(&app, as_pod(chunk_req(0, 0, line), "tok-w0")).await.0,
            StatusCode::OK
        );
        assert_eq!(
            st.catalog().get(ID).unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
        st.catalog().mark_pod_crashed("herdr-worker-0").unwrap();

        let uri = format!("/v1/sessions/{ID}/transcript");
        // Another owner's pod, and an unowned one: it doesn't exist.
        for tok in ["tok-w2", "tok-w3"] {
            assert_eq!(send(&app, get(&uri, tok)).await.0, StatusCode::NOT_FOUND);
            let (_, body) = send(&app, get("/v1/sessions", tok)).await;
            assert_eq!(&body[..], b"[]", "{tok}");
            assert_eq!(
                send(&app, claim(tok, "{}")).await.0,
                StatusCode::NOT_FOUND,
                "{tok}"
            );
        }
        // The operator sees it, with its owner.
        let (_, body) = send(&app, get("/v1/sessions", "secret")).await;
        assert!(String::from_utf8_lossy(&body).contains(r#""owner_slug":"alice""#));
        // The owner's other pod reads and restores it.
        let (_, body) = send(&app, get("/v1/sessions", "tok-w1")).await;
        assert_ne!(&body[..], b"[]");
        assert_eq!(send(&app, get(&uri, "tok-w1")).await.0, StatusCode::OK);
        assert_eq!(send(&app, claim("tok-w1", "{}")).await.0, StatusCode::OK);
        assert_eq!(
            st.catalog().owner(ID).unwrap().as_deref(),
            Some("herdr-worker-1")
        );
        // A write from another owner's pod is refused without naming the
        // pod; from the same owner's other pod, it is named.
        let line2 = b"{\"type\":\"assistant\"}\n";
        let (code, body) = send(&app, pod_chunk("tok-w2", "herdr-worker-2", line2)).await;
        assert_eq!(code, StatusCode::FORBIDDEN);
        assert!(!String::from_utf8_lossy(&body).contains("herdr-worker-1"));
        let (code, body) = send(&app, pod_chunk("tok-w0", "herdr-worker-0", line2)).await;
        assert_eq!(code, StatusCode::FORBIDDEN);
        assert!(String::from_utf8_lossy(&body).contains("herdr-worker-1"));

        // The operator can't move it to another owner's pod (or an unowned
        // one) by mistake: only by reassigning, which makes it bob's.
        st.catalog().mark_pod_crashed("herdr-worker-1").unwrap();
        for target in ["herdr-worker-2", "herdr-worker-3"] {
            let body = format!(r#"{{"pod_name":"{target}"}}"#);
            assert_eq!(
                send(&app, claim("secret", &body)).await.0,
                StatusCode::CONFLICT,
                "{target}"
            );
        }
        assert_eq!(
            st.catalog().owner(ID).unwrap().as_deref(),
            Some("herdr-worker-1")
        );
        assert_eq!(
            send(
                &app,
                claim(
                    "secret",
                    r#"{"pod_name":"herdr-worker-2","reassign_owner":true}"#
                )
            )
            .await
            .0,
            StatusCode::OK
        );
        let r = st.catalog().get(ID).unwrap().unwrap();
        assert_eq!(
            (r.pod_name.as_str(), r.owner_slug.as_deref()),
            ("herdr-worker-2", Some("bob"))
        );
        // A pod can't reassign: the flag is the operator's.
        st.catalog().mark_pod_crashed("herdr-worker-2").unwrap();
        assert_eq!(
            send(&app, claim("tok-w0", r#"{"reassign_owner":true}"#))
                .await
                .0,
            StatusCode::NOT_FOUND
        );
    }

    fn pod_chunk(token: &str, pod: &str, plain: &[u8]) -> axum::http::Request<Body> {
        let mut r = as_pod(chunk_req(0, 0, plain), token);
        r.headers_mut().insert(headers::POD, pod.parse().unwrap());
        r
    }

    /// The production path: an enforced pod list fed by watch events, a
    /// relist, and owners required.
    #[cfg(feature = "k8s")]
    #[tokio::test]
    async fn owners_follow_the_pod_watch() {
        use k8s_openapi::api::core::v1::Pod;
        use kube::runtime::watcher::Event;
        let pod = |name: &str, slug: Option<&str>| {
            let mut p = Pod::default();
            p.metadata.name = Some(name.into());
            p.metadata.labels =
                slug.map(|s| [(crate::watcher::OWNER_SLUG_LABEL.to_owned(), s.to_owned())].into());
            p
        };
        let mut st = AppState::new(
            "secret".into(),
            Catalog::open_in_memory().unwrap(),
            Arc::new(InMemory::new()),
        );
        st.verifier = Some(Arc::new(crate::auth::StaticVerifier::new([
            ("tok-w0", "herdr-worker-0"),
            ("tok-w1", "herdr-worker-1"),
            ("tok-w3", "herdr-worker-3"),
        ])));
        st.worker_pods = crate::watcher::WorkerPods::enforced();
        st.require_owner = true;
        let st = Arc::new(st);
        let app = router(st.clone());
        let feed = |evs: Vec<Event<Pod>>| {
            for ev in evs {
                st.worker_pods.observe(&ev);
                crate::watcher::adopt_owners(&st, &ev);
            }
        };
        // Before owners: w0 has no label and backs up a session, which
        // then crashes (never written again).
        feed(vec![
            Event::Init,
            Event::InitApply(pod("herdr-worker-0", None)),
            Event::InitApply(pod("herdr-worker-1", Some("alice"))),
            Event::InitApply(pod("herdr-worker-3", None)),
            Event::InitDone,
        ]);
        let line = b"{\"type\":\"user\"}\n";
        assert_eq!(
            send(&app, as_pod(chunk_req(0, 0, line), "tok-w0")).await.0,
            StatusCode::OK
        );
        st.catalog().mark_pod_crashed("herdr-worker-0").unwrap();
        assert_eq!(st.catalog().get(ID).unwrap().unwrap().owner_slug, None);
        let uri = format!("/v1/sessions/{ID}/transcript");
        // Owners required: the unlabelled w3 doesn't get it.
        assert_eq!(
            send(&app, get(&uri, "tok-w3")).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            send(&app, claim("tok-w3", "{}")).await.0,
            StatusCode::NOT_FOUND
        );

        // w0 gets its label (a relist): its crashed session becomes alice's,
        // so alice's other pod may restore it.
        feed(vec![
            Event::Init,
            Event::InitApply(pod("herdr-worker-0", Some("alice"))),
            Event::InitApply(pod("herdr-worker-1", Some("alice"))),
            Event::InitApply(pod("herdr-worker-3", None)),
            Event::InitDone,
        ]);
        assert_eq!(
            st.catalog().get(ID).unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
        assert_eq!(send(&app, get(&uri, "tok-w1")).await.0, StatusCode::OK);
        assert_eq!(
            send(&app, get(&uri, "tok-w3")).await.0,
            StatusCode::NOT_FOUND
        );

        // A relist that drops w1's label takes its access away.
        feed(vec![
            Event::Init,
            Event::InitApply(pod("herdr-worker-0", Some("alice"))),
            Event::InitApply(pod("herdr-worker-1", None)),
            Event::InitDone,
        ]);
        assert_eq!(
            send(&app, get(&uri, "tok-w1")).await.0,
            StatusCode::NOT_FOUND
        );
        let (_, body) = send(&app, get("/v1/sessions", "tok-w1")).await;
        assert_eq!(&body[..], b"[]");
        assert_eq!(
            send(&app, claim("tok-w1", "{}")).await.0,
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn the_operator_hands_unowned_history_to_an_owner() {
        let st = state();
        let app = router(st.clone());
        let line = b"{\"type\":\"user\"}\n";
        assert_eq!(send(&app, chunk_req(0, 0, line)).await.0, StatusCode::OK);
        st.catalog().mark_pod_crashed("herdr-worker-0").unwrap();
        let adopt = |token: &str, body: &str| {
            axum::http::Request::post("/v1/owners/adopt")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_owned()))
                .unwrap()
        };
        assert_eq!(
            send(&app, adopt("secret", r#"{"owner_slug":""}"#)).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            send(&app, adopt("tok-w1", r#"{"owner_slug":"alice"}"#))
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        let (code, body) = send(&app, adopt("secret", r#"{"owner_slug":"alice"}"#)).await;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(&body[..], br#"{"adopted":1}"#);
        assert_eq!(
            st.catalog().get(ID).unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
        // Nothing left to adopt; an owner is never overwritten.
        let (_, body) = send(&app, adopt("secret", r#"{"owner_slug":"bob"}"#)).await;
        assert_eq!(&body[..], br#"{"adopted":0}"#);
    }

    fn chunk_for(id: &str, generation: u64, start: u64, plain: &[u8]) -> axum::http::Request<Body> {
        let mut r = chunk_req(generation, start, plain);
        *r.uri_mut() = format!("/v1/sessions/{id}/chunks").parse().unwrap();
        r
    }

    #[tokio::test]
    async fn one_pod_cannot_exhaust_the_server() {
        let mut st = AppState::new(
            "secret".into(),
            Catalog::open_in_memory().unwrap(),
            Arc::new(InMemory::new()),
        );
        st.set_limits(Limits {
            max_sessions_per_pod: 2,
            max_generation_bytes: 64,
            max_files_per_session: 1,
            max_concurrent_requests: 8,
        });
        let st = Arc::new(st);
        let app = router(st.clone());
        let line = b"{}\n";
        let ids = [
            "00000000-0000-4000-8000-000000000001",
            "00000000-0000-4000-8000-000000000002",
            "00000000-0000-4000-8000-000000000003",
        ];
        assert_eq!(
            send(&app, chunk_for(ids[0], 0, 0, line)).await.0,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, chunk_for(ids[1], 0, 0, line)).await.0,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, chunk_for(ids[2], 0, 0, line)).await.0,
            StatusCode::TOO_MANY_REQUESTS
        );
        // Archived ones don't count.
        st.catalog().mark_pod_crashed("herdr-worker-0").unwrap();
        st.catalog()
            .archive_quiet(Utc::now() + chrono::Duration::seconds(5))
            .unwrap();
        assert_eq!(
            send(&app, chunk_for(ids[2], 0, 0, line)).await.0,
            StatusCode::OK
        );

        // A generation can't grow past its cap.
        let big = [b'x'; 70];
        let mut big = big.to_vec();
        big.push(b'\n');
        assert_eq!(
            send(&app, chunk_for(ids[2], 0, 3, &big)).await.0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        // Nor a session collect folder files without end.
        let file = |path: &str| {
            let mut r = chunk_for(ids[2], 0, 0, line);
            r.headers_mut().insert(headers::FILE, path.parse().unwrap());
            r
        };
        assert_eq!(send(&app, file("a.jsonl")).await.0, StatusCode::OK);
        assert_eq!(
            send(&app, file("b.jsonl")).await.0,
            StatusCode::TOO_MANY_REQUESTS
        );
        // Generations past SQLite's integers are refused outright.
        assert_eq!(
            send(&app, chunk_for(ids[2], u64::MAX, 0, line)).await.0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn prefixes_are_matched_by_the_server() {
        let app = app();
        let line = b"{}\n";
        for id in [
            "abcd0000-0000-4000-8000-000000000001",
            "abcd0000-0000-4000-8000-000000000002",
            "ffff0000-0000-4000-8000-000000000003",
        ] {
            assert_eq!(
                send(&app, chunk_for(id, 0, 0, line)).await.0,
                StatusCode::OK
            );
        }
        let count = |body: &Bytes| {
            serde_json::from_slice::<Vec<SessionRecord>>(body)
                .unwrap()
                .len()
        };
        let (_, b) = send(&app, get("/v1/sessions?id_prefix=abcd", "secret")).await;
        assert_eq!(count(&b), 2);
        let (_, b) = send(&app, get("/v1/sessions?id_prefix=ffff", "secret")).await;
        assert_eq!(count(&b), 1);
        assert_eq!(
            send(&app, get("/v1/sessions?id_prefix=a%25", "secret"))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn activity_times_are_the_servers() {
        let app = app();
        // A transcript line claiming to be from the far future.
        let line = b"{\"type\":\"user\",\"timestamp\":\"2099-01-01T00:00:00Z\"}\n";
        assert_eq!(send(&app, chunk_req(0, 0, line)).await.0, StatusCode::OK);
        let (_, b) = send(&app, get(&format!("/v1/sessions/{ID}"), "secret")).await;
        let d: SessionDetail = serde_json::from_slice(&b).unwrap();
        assert!(d.record.last_active_at <= Utc::now());
    }

    #[tokio::test]
    async fn tokens_of_pods_that_are_gone_are_refused() {
        let st = state();
        // Not listed by the pod watcher (enforced with Kubernetes).
        let mut st = Arc::try_unwrap(st).ok().unwrap();
        st.worker_pods = crate::watcher::WorkerPods::enforced();
        let app = router(Arc::new(st));
        assert_eq!(
            send(&app, heartbeat_req("tok-w0", "herdr-worker-0"))
                .await
                .0,
            StatusCode::SERVICE_UNAVAILABLE,
            "no pod list yet"
        );
    }

    #[tokio::test]
    async fn chunks_append_dedupe_and_conflict() {
        let app = app();
        let a = b"{\"type\":\"user\",\"cwd\":\"/w/app\",\"message\":{\"content\":\"hi\"}}\n";
        let b = b"{\"type\":\"ai-title\",\"aiTitle\":\"Say hi\"}\n";

        let (st, body) = send(&app, chunk_req(0, 0, a)).await;
        assert_eq!(st, StatusCode::OK, "{body:?}");
        let n = a.len() as u64;
        assert_eq!(send(&app, chunk_req(0, n, b)).await.0, StatusCode::OK);
        // A retry of the first chunk is acknowledged, not stored again.
        let (st, body) = send(&app, chunk_req(0, 0, a)).await;
        assert_eq!(st, StatusCode::OK);
        let ack: ChunkAck = serde_json::from_slice(&body).unwrap();
        assert_eq!(ack.offset.acked_offset, n + b.len() as u64);
        // A gap is refused with the position to resume from.
        let (st, body) = send(&app, chunk_req(0, 999, b)).await;
        assert_eq!(st, StatusCode::CONFLICT);
        let ack: ChunkAck = serde_json::from_slice(&body).unwrap();
        assert_eq!(ack.offset.acked_offset, n + b.len() as u64);

        let req = authed(axum::http::Request::get(format!("/v1/sessions/{ID}")))
            .body(Body::empty())
            .unwrap();
        let (st, body) = send(&app, req).await;
        assert_eq!(st, StatusCode::OK);
        let detail: SessionDetail = serde_json::from_slice(&body).unwrap();
        assert_eq!(detail.record.summary.as_deref(), Some("Say hi"));
        assert_eq!(detail.record.cwd, "/w/app");
        assert_eq!(detail.tail.len(), 2);
        assert_eq!(detail.pod_history, ["herdr-worker-0"]);
    }

    #[tokio::test]
    async fn rejects_bad_chunks() {
        let app = app();
        let mut partial = chunk_req(0, 0, b"{\"a\":1}");
        assert_eq!(send(&app, partial).await.0, StatusCode::BAD_REQUEST);

        partial = chunk_req(0, 0, b"{}\n");
        partial
            .headers_mut()
            .insert(headers::SHA256, "00".parse().unwrap());
        assert_eq!(send(&app, partial).await.0, StatusCode::BAD_REQUEST);

        partial = chunk_req(0, 0, b"{}\n");
        partial
            .headers_mut()
            .insert(headers::OFFSET_END, "9".parse().unwrap());
        assert_eq!(send(&app, partial).await.0, StatusCode::BAD_REQUEST);
    }
}
