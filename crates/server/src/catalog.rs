//! The session catalog: one SQLite file beside the blobs.
//!
//! A chunk's blob is stored before its row commits, so the catalog never
//! points at data that isn't there. A blob whose commit failed is orphaned
//! and overwritten by the retry (same key).

use std::collections::BTreeMap;
use std::path::Path;

use chrono::{DateTime, Utc};
use cluster_sessions_proto::api::repo_name;
use cluster_sessions_proto::transcript::{SessionMetaUpdate, UsageLine};
use cluster_sessions_proto::{
    BackupOffset, GitCheckpoint, SessionQuery, SessionRecord, SessionStatus, UsageGroup,
    UsageQuery, UsageRow,
};
use rusqlite::{Connection, OptionalExtension, Row, params};

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("chunk does not continue the backup; server is at {0:?}")]
    Conflict(BackupOffset),
    /// The session belongs to another pod.
    #[error("session belongs to pod {0}")]
    NotOwner(String),
}

/// What [`Catalog::claim`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// The pod owns it now (or already did).
    Claimed,
    /// Still live on the pod that has it: not moved.
    LiveElsewhere {
        pod: String,
        status: SessionStatus,
    },
    /// The target pod belongs to another owner than the session: not moved
    /// (unless the claim reassigns the owner).
    OtherOwner {
        session: Option<String>,
        pod: Option<String>,
    },
    NotFound,
}

/// A worker pod looking at sessions it doesn't own: its name and owner
/// slug (`None`: an unowned pod).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PodView<'a> {
    pub pod: &'a str,
    pub owner_slug: Option<&'a str>,
    /// Unowned pods get no other pod's sessions, not even unowned ones
    /// (`CSESS_REQUIRE_OWNER`): a pod that lost its label sees nothing new.
    pub require_owner: bool,
}

impl PodView<'_> {
    /// Whether this pod may see another pod's (crashed or archived)
    /// session of owner `slug`.
    pub fn shares(&self, slug: Option<&str>) -> bool {
        match self.owner_slug {
            Some(mine) => slug == Some(mine),
            None => !self.require_owner && slug.is_none(),
        }
    }
}

/// Where a claim moves a session: the pod and that pod's owner slug.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimTarget<'a> {
    pub pod: &'a str,
    pub owner_slug: Option<&'a str>,
    /// Live elsewhere: take it anyway (the operator only).
    pub force: bool,
    /// The target pod has another owner: move it anyway, and the session
    /// takes the target's owner (the operator only).
    pub reassign_owner: bool,
}

pub type Result<T, E = CatalogError> = std::result::Result<T, E>;

/// What to do with an uploaded chunk, given the server's position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// It continues the backup (or starts a new generation at 0): store it.
    Append,
    /// Already stored; acknowledge without storing again.
    Duplicate(BackupOffset),
    /// It doesn't line up. The agent resumes from this position.
    Conflict(BackupOffset),
}

/// Places a chunk. A stream starts at generation 0; a new generation must
/// be exactly the current one plus one and start at 0. Anything else gets
/// the position to resume from: a jump in generations is told to start the
/// next one.
pub fn place_chunk(
    current: Option<BackupOffset>,
    generation: u64,
    start: u64,
    end: u64,
) -> Placement {
    let Some(cur) = current else {
        return if generation == 0 && start == 0 {
            Placement::Append
        } else {
            Placement::Conflict(BackupOffset::default())
        };
    };
    let next = cur.generation.checked_add(1);
    match generation.cmp(&cur.generation) {
        std::cmp::Ordering::Equal if start == cur.acked_offset => Placement::Append,
        std::cmp::Ordering::Equal if end <= cur.acked_offset => Placement::Duplicate(cur),
        std::cmp::Ordering::Greater if Some(generation) == next && start == 0 => Placement::Append,
        std::cmp::Ordering::Greater => match next {
            Some(n) => Placement::Conflict(BackupOffset {
                generation: n,
                acked_offset: 0,
            }),
            None => Placement::Conflict(cur),
        },
        _ => Placement::Conflict(cur),
    }
}

/// A chunk whose blob is stored, ready to commit.
#[derive(Debug, Clone)]
pub struct ChunkCommit<'a> {
    pub session_id: &'a str,
    pub pod_name: &'a str,
    pub node_name: Option<&'a str>,
    pub encoded_cwd: &'a str,
    pub generation: u64,
    pub offset_start: u64,
    pub offset_end: u64,
    pub blob_key: &'a str,
    pub meta: &'a SessionMetaUpdate,
    /// The writing pod's owner slug: a new session records it, and a
    /// session without one (created before owners existed) adopts it.
    pub owner_slug: Option<&'a str>,
    pub now: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredChunk {
    pub offset_start: u64,
    pub offset_end: u64,
    pub blob_key: String,
}

pub struct Catalog {
    conn: Connection,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sessions (
    session_id      TEXT PRIMARY KEY,
    pod_name        TEXT NOT NULL,
    node_name       TEXT,
    cwd             TEXT NOT NULL DEFAULT '',
    encoded_cwd     TEXT NOT NULL,
    repo_remote     TEXT,
    repo_name       TEXT,
    branch          TEXT,
    head_commit     TEXT,
    title           TEXT,
    first_prompt    TEXT,
    model           TEXT,
    message_count   INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL,
    generation      INTEGER NOT NULL,
    acked_offset    INTEGER NOT NULL,
    has_dirty_patch INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT NOT NULL,
    last_active_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sessions_pod ON sessions(pod_name, status);
CREATE TABLE IF NOT EXISTS pod_history (
    session_id TEXT NOT NULL,
    pod_name   TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    PRIMARY KEY (session_id, pod_name)
);
CREATE TABLE IF NOT EXISTS chunks (
    session_id   TEXT NOT NULL,
    generation   INTEGER NOT NULL,
    offset_start INTEGER NOT NULL,
    offset_end   INTEGER NOT NULL,
    blob_key     TEXT NOT NULL,
    PRIMARY KEY (session_id, generation, offset_start)
);
CREATE TABLE IF NOT EXISTS checkpoints (
    session_id    TEXT NOT NULL,
    taken_at      TEXT NOT NULL,
    meta          TEXT NOT NULL,
    patch_key     TEXT,
    untracked_key TEXT,
    PRIMARY KEY (session_id, taken_at)
);
";

/// Files of a session's folder (subagent transcripts, tool output): each
/// backed up like the transcript, with its own position and chunks.
const FILES_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS session_files (
    session_id   TEXT NOT NULL,
    path         TEXT NOT NULL,
    generation   INTEGER NOT NULL,
    acked_offset INTEGER NOT NULL,
    PRIMARY KEY (session_id, path)
);
CREATE TABLE IF NOT EXISTS file_chunks (
    session_id   TEXT NOT NULL,
    path         TEXT NOT NULL,
    generation   INTEGER NOT NULL,
    offset_start INTEGER NOT NULL,
    offset_end   INTEGER NOT NULL,
    blob_key     TEXT NOT NULL,
    PRIMARY KEY (session_id, path, generation, offset_start)
);
";

/// Token usage of each assistant reply, by session and `message.id`
/// (a reply is written as several lines; each field keeps its largest
/// value). Filled as chunks arrive, and once for sessions stored before it
/// existed (`sessions.rescanned`).
const USAGE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS usage (
    session_id    TEXT NOT NULL,
    message_id    TEXT NOT NULL,
    ts            TEXT,
    model         TEXT,
    input         INTEGER NOT NULL DEFAULT 0,
    output        INTEGER NOT NULL DEFAULT 0,
    cache_create  INTEGER NOT NULL DEFAULT 0,
    cache_read    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, message_id)
);
CREATE INDEX IF NOT EXISTS usage_message ON usage(message_id);
";

/// Columns added after the first release; each added when missing.
const ADDED_COLUMNS: &[(&str, &str, &str)] = &[
    ("checkpoints", "bundle_key", "TEXT"),
    // The first checkpoint's remote, which a restore requires later ones
    // to keep (`pinned` says there was a first checkpoint).
    ("sessions", "pinned", "INTEGER NOT NULL DEFAULT 0"),
    ("sessions", "pinned_remote", "TEXT"),
    // The owner slug of the pod that created the session (`NULL`: an
    // unowned pod, or a session from before owners existed).
    ("sessions", "owner_slug", "TEXT"),
    // Claude Code's names for the session: `/rename` and its agent name.
    ("sessions", "custom_title", "TEXT"),
    ("sessions", "agent_name", "TEXT"),
    // 0: stored before usage and names were read at upload; the server
    // reads its stored transcript once ([`Catalog::sessions_to_rescan`]).
    ("sessions", "rescanned", "INTEGER NOT NULL DEFAULT 0"),
];

/// A checkpoint retention drops: session, taken_at, and its blob keys.
type DoomedCheckpoint = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// Where a checkpoint's blobs are stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointBlobs {
    pub patch_key: Option<String>,
    pub untracked_key: Option<String>,
    pub bundle_key: Option<String>,
}

const RECORD_COLUMNS: &str = "session_id, pod_name, node_name, cwd, encoded_cwd, repo_remote, \
    branch, head_commit, COALESCE(title, first_prompt), model, message_count, status, \
    generation, acked_offset, has_dirty_patch, created_at, last_active_at, owner_slug, \
    COALESCE(custom_title, agent_name)";

impl Catalog {
    pub fn open(path: &Path) -> Result<Self> {
        Self::init(Connection::open(path)?)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(SCHEMA)?;
        conn.execute_batch(FILES_SCHEMA)?;
        conn.execute_batch(USAGE_SCHEMA)?;
        for (table, column, ty) in ADDED_COLUMNS {
            let has: bool = conn.query_row(
                &format!("SELECT COUNT(*) > 0 FROM pragma_table_info('{table}') WHERE name = ?1"),
                [column],
                |r| r.get(0),
            )?;
            if !has {
                conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"))?;
            }
        }
        // Sessions checkpointed before pinning existed: pin their oldest
        // kept checkpoint's remote.
        conn.execute_batch(
            "UPDATE sessions SET pinned = 1, pinned_remote = (
                 SELECT json_extract(c.meta, '$.repo_remote') FROM checkpoints c
                 WHERE c.session_id = sessions.session_id ORDER BY c.taken_at LIMIT 1)
             WHERE pinned = 0
               AND EXISTS (SELECT 1 FROM checkpoints c WHERE c.session_id = sessions.session_id)",
        )?;
        Ok(Self { conn })
    }

    pub fn offset(&self, session_id: &str) -> Result<Option<BackupOffset>> {
        Ok(self
            .conn
            .query_row(
                "SELECT generation, acked_offset FROM sessions WHERE session_id = ?1",
                [session_id],
                |r| {
                    Ok(BackupOffset {
                        generation: r.get(0)?,
                        acked_offset: r.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn offsets<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<BTreeMap<String, BackupOffset>> {
        let mut out = BTreeMap::new();
        for id in ids {
            if let Some(o) = self.offset(id)? {
                out.insert(id.to_owned(), o);
            }
        }
        Ok(out)
    }

    /// Records a stored chunk and folds its metadata into the session.
    /// Re-checks placement inside the transaction.
    pub fn commit_chunk(&mut self, c: &ChunkCommit<'_>) -> Result<BackupOffset> {
        let tx = self.conn.transaction()?;
        let row = tx
            .query_row(
                "SELECT generation, acked_offset, pod_name FROM sessions WHERE session_id = ?1",
                [c.session_id],
                |r| {
                    Ok((
                        BackupOffset {
                            generation: r.get(0)?,
                            acked_offset: r.get(1)?,
                        },
                        r.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?;
        // Only the pod that owns a session writes to it; ownership moves
        // only through `claim`.
        if let Some((_, owner)) = &row
            && owner != c.pod_name
        {
            return Err(CatalogError::NotOwner(owner.clone()));
        }
        let current = row.map(|(o, _)| o);
        match place_chunk(current, c.generation, c.offset_start, c.offset_end) {
            Placement::Append => {}
            Placement::Duplicate(o) => return Ok(o),
            Placement::Conflict(o) => return Err(CatalogError::Conflict(o)),
        }

        let now = c.now.to_rfc3339();
        // The server's clock, not the transcript's: a client can't make a
        // session look recent (or old) by what it writes.
        let active = now.clone();
        let m = c.meta;
        tx.execute(
            "INSERT INTO sessions (session_id, pod_name, node_name, cwd, encoded_cwd, branch,
                 title, first_prompt, model, message_count, status, generation, acked_offset,
                 created_at, last_active_at, owner_slug, custom_title, agent_name, rescanned)
             VALUES (?1, ?2, ?3, COALESCE(?4, ''), ?5, ?6, ?7, ?8, ?9, ?10, 'active', ?11, ?12, ?13, ?14, ?15,
                 ?16, ?17, 1)
             ON CONFLICT(session_id) DO UPDATE SET
                 custom_title = COALESCE(excluded.custom_title, custom_title),
                 agent_name = COALESCE(excluded.agent_name, agent_name),
                 owner_slug = COALESCE(owner_slug, excluded.owner_slug),
                 node_name = COALESCE(excluded.node_name, node_name),
                 cwd = COALESCE(?4, cwd),
                 encoded_cwd = excluded.encoded_cwd,
                 branch = COALESCE(excluded.branch, branch),
                 title = COALESCE(excluded.title, title),
                 first_prompt = COALESCE(first_prompt, excluded.first_prompt),
                 model = COALESCE(excluded.model, model),
                 message_count = CASE WHEN excluded.generation > generation
                     THEN excluded.message_count ELSE message_count + excluded.message_count END,
                 status = 'active',
                 generation = excluded.generation,
                 acked_offset = excluded.acked_offset,
                 last_active_at = excluded.last_active_at",
            params![
                c.session_id,
                c.pod_name,
                c.node_name,
                m.cwd,
                c.encoded_cwd,
                m.git_branch,
                m.title,
                m.first_prompt,
                m.model,
                m.messages_added,
                c.generation,
                c.offset_end,
                now,
                active,
                c.owner_slug,
                m.custom_title,
                m.agent_name,
            ],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO pod_history (session_id, pod_name, first_seen) VALUES (?1, ?2, ?3)",
            params![c.session_id, c.pod_name, now],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO chunks (session_id, generation, offset_start, offset_end, blob_key)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![c.session_id, c.generation, c.offset_start, c.offset_end, c.blob_key],
        )?;
        tx.commit()?;
        Ok(BackupOffset {
            generation: c.generation,
            acked_offset: c.offset_end,
        })
    }

    /// Sessions `pod` owns that are not archived: what the per-pod cap counts.
    pub fn owned_count(&self, pod: &str) -> Result<u64> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM sessions WHERE pod_name = ?1 AND status != 'archived'",
            [pod],
            |r| r.get(0),
        )?)
    }

    /// How many folder files a session has.
    pub fn file_count(&self, session_id: &str) -> Result<u64> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM session_files WHERE session_id = ?1",
            [session_id],
            |r| r.get(0),
        )?)
    }

    /// Gives `slug` to every session without an owner, of any status:
    /// those of `pod` (its pod got its owner label), or all of them
    /// (`None`: the operator hands the history from before owners existed
    /// to one owner). Returns how many changed.
    pub fn adopt_unowned(&self, slug: &str, pod: Option<&str>) -> Result<usize> {
        Ok(self.conn.execute(
            "UPDATE sessions SET owner_slug = ?1
             WHERE owner_slug IS NULL AND (?2 IS NULL OR pod_name = ?2)",
            params![slug, pod],
        )?)
    }

    /// The pod that has a session (the only one that writes to it).
    pub fn owner(&self, session_id: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT pod_name FROM sessions WHERE session_id = ?1",
                [session_id],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Moves a session to the target pod (a restore there), unless it is
    /// still live (active or idle) on another pod and not `force`d. The
    /// session becomes the target pod's to write, idle until its transcript
    /// grows there.
    ///
    /// `by`: a pod claiming for itself may take over only sessions it
    /// [shares](PodView::shares); others look missing. `None` (the
    /// operator): any session. Either way the target pod must have the
    /// session's owner slug, unless `reassign_owner` (then the session takes
    /// the target's); a claim never changes the owner otherwise.
    pub fn claim(
        &mut self,
        session_id: &str,
        to: ClaimTarget<'_>,
        by: Option<PodView<'_>>,
        now: DateTime<Utc>,
    ) -> Result<Claim> {
        let pod = to.pod;
        let tx = self.conn.transaction()?;
        let row: Option<(String, String, Option<String>)> = tx
            .query_row(
                "SELECT pod_name, status, owner_slug FROM sessions WHERE session_id = ?1",
                [session_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((owner, status, owner_slug)) = row else {
            return Ok(Claim::NotFound);
        };
        if owner == pod {
            return Ok(Claim::Claimed);
        }
        if let Some(v) = by
            && !v.shares(owner_slug.as_deref())
        {
            return Ok(Claim::NotFound);
        }
        if owner_slug.as_deref() != to.owner_slug && !to.reassign_owner {
            return Ok(Claim::OtherOwner {
                session: owner_slug,
                pod: to.owner_slug.map(str::to_owned),
            });
        }
        let status: SessionStatus = status.parse().unwrap_or(SessionStatus::Active);
        if matches!(status, SessionStatus::Active | SessionStatus::Idle) && !to.force {
            return Ok(Claim::LiveElsewhere { pod: owner, status });
        }
        let now = now.to_rfc3339();
        tx.execute(
            "UPDATE sessions SET pod_name = ?2, node_name = NULL, status = 'idle', last_active_at = ?3,
                 owner_slug = ?4
             WHERE session_id = ?1",
            params![session_id, pod, now, to.owner_slug],
        )?;
        if to.reassign_owner && owner_slug.as_deref() != to.owner_slug {
            tracing::warn!(
                session = %session_id, %pod, from = ?owner_slug, to = ?to.owner_slug,
                "session moved to another owner"
            );
        }
        tx.execute(
            "INSERT OR IGNORE INTO pod_history (session_id, pod_name, first_seen) VALUES (?1, ?2, ?3)",
            params![session_id, pod, now],
        )?;
        tx.commit()?;
        Ok(Claim::Claimed)
    }

    pub fn get(&self, session_id: &str) -> Result<Option<SessionRecord>> {
        Ok(self
            .conn
            .query_row(
                &format!("SELECT {RECORD_COLUMNS} FROM sessions WHERE session_id = ?1"),
                [session_id],
                record_from_row,
            )
            .optional()?)
    }

    /// Sessions matching `q`. With `visible_to`, only those that pod may
    /// see: its own, and crashed or archived ones of its owner slug
    /// (restorable on any pod of that owner; unowned ones on unowned pods).
    pub fn query(
        &self,
        q: &SessionQuery,
        visible_to: Option<PodView<'_>>,
    ) -> Result<Vec<SessionRecord>> {
        let mut sql = format!("SELECT {RECORD_COLUMNS} FROM sessions WHERE 1=1");
        let mut args: Vec<String> = Vec::new();
        // Adds an argument and returns its `?N` placeholder.
        let mut arg = |v: String| {
            args.push(v);
            format!("?{}", args.len())
        };
        if let Some(v) = visible_to {
            sql += &visibility_clause(v, &mut arg);
        }
        if let Some(s) = q.status {
            sql += &format!(" AND status = {}", arg(s.as_str().into()));
        }
        if let Some(r) = &q.repo {
            sql += &format!(" AND repo_name = {}", arg(repo_name(r).into()));
        }
        if let Some(b) = &q.branch {
            sql += &format!(" AND branch = {}", arg(b.clone()));
        }
        if let Some(p) = &q.pod {
            sql += &format!(" AND pod_name = {}", arg(p.clone()));
        }
        if let Some(p) = &q.id_prefix {
            // Hex and '-' only (checked by the API), so no LIKE wildcards.
            sql += &format!(" AND session_id LIKE {}", arg(format!("{p}%")));
        }
        if let Some(text) = &q.q {
            let n = arg(format!("%{}%", text.replace(['%', '_'], "")));
            sql += &format!(" AND (title LIKE {n} OR first_prompt LIKE {n} OR cwd LIKE {n})");
        }
        sql.push_str(" ORDER BY last_active_at DESC LIMIT ");
        sql.push_str(&q.limit.unwrap_or(50).min(500).to_string());

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args.iter()), record_from_row)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn pod_history(&self, session_id: &str) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT pod_name FROM pod_history WHERE session_id = ?1 ORDER BY first_seen, rowid",
        )?;
        let rows = stmt.query_map([session_id], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The stored chunks of one generation, in offset order.
    pub fn chunks(&self, session_id: &str, generation: u64) -> Result<Vec<StoredChunk>> {
        let mut stmt = self.conn.prepare(
            "SELECT offset_start, offset_end, blob_key FROM chunks
             WHERE session_id = ?1 AND generation = ?2 ORDER BY offset_start",
        )?;
        let rows = stmt.query_map(params![session_id, generation], |r| {
            Ok(StoredChunk {
                offset_start: r.get(0)?,
                offset_end: r.get(1)?,
                blob_key: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Records a checkpoint whose blobs are stored, stamped with the
    /// server's time `now` (never the client's `taken_at`), at least a
    /// millisecond after the session's newest, so arrival order is time
    /// order and an existing checkpoint is never replaced. The newest one
    /// also sets the session's repo, branch, `HEAD` and dirty flag. Returns
    /// the stamp; `None` when the session is unknown (no transcript chunk
    /// has arrived yet).
    pub fn add_checkpoint(
        &mut self,
        cp: &GitCheckpoint,
        blobs: &CheckpointBlobs,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>> {
        let tx = self.conn.transaction()?;
        let known: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE session_id = ?1)",
            [&cp.session_id],
            |r| r.get(0),
        )?;
        if !known {
            return Ok(None);
        }
        let newest: Option<String> = tx.query_row(
            "SELECT MAX(taken_at) FROM checkpoints WHERE session_id = ?1",
            [&cp.session_id],
            |r| r.get(0),
        )?;
        let after = newest
            .and_then(|t| DateTime::parse_from_rfc3339(&t).ok())
            .map(|t| t.with_timezone(&Utc) + chrono::Duration::milliseconds(1));
        let stamped = match after {
            Some(a) if a > now => a,
            _ => now,
        };
        let stamped =
            DateTime::from_timestamp_millis(stamped.timestamp_millis()).unwrap_or(stamped);
        let mut cp = cp.clone();
        cp.taken_at = stamped;
        let cp = &cp;
        // Fixed-width UTC timestamps, so text order is time order.
        let taken = cp
            .taken_at
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let meta = serde_json::to_string(cp)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        tx.execute(
            "INSERT INTO checkpoints (session_id, taken_at, meta, patch_key, untracked_key, bundle_key)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![cp.session_id, taken, meta, blobs.patch_key, blobs.untracked_key, blobs.bundle_key],
        )?;
        tx.execute(
            "UPDATE sessions SET pinned = 1, pinned_remote = ?2 WHERE session_id = ?1 AND pinned = 0",
            params![cp.session_id, cp.repo_remote],
        )?;
        let newest: String = tx.query_row(
            "SELECT MAX(taken_at) FROM checkpoints WHERE session_id = ?1",
            [&cp.session_id],
            |r| r.get(0),
        )?;
        if newest == taken {
            tx.execute(
                "UPDATE sessions SET repo_remote = ?2, repo_name = ?3, head_commit = ?4,
                     branch = COALESCE(?5, branch), has_dirty_patch = ?6
                 WHERE session_id = ?1",
                params![
                    cp.session_id,
                    cp.repo_remote,
                    cp.repo_remote.as_deref().map(repo_name),
                    cp.head_commit,
                    cp.branch,
                    cp.is_dirty(),
                ],
            )?;
        }
        tx.commit()?;
        Ok(Some(stamped))
    }

    /// The remote of the session's first checkpoint; `None` before any.
    pub fn pinned_remote(&self, session_id: &str) -> Result<Option<Option<String>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT pinned_remote FROM sessions WHERE session_id = ?1 AND pinned = 1",
                [session_id],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// A session's checkpoints, newest first, with their blob keys.
    pub fn checkpoints(&self, session_id: &str) -> Result<Vec<(GitCheckpoint, CheckpointBlobs)>> {
        let mut stmt = self.conn.prepare(
            "SELECT meta, patch_key, untracked_key, bundle_key FROM checkpoints
             WHERE session_id = ?1 ORDER BY taken_at DESC",
        )?;
        let rows = stmt.query_map([session_id], |r| {
            let meta: String = r.get(0)?;
            let cp: GitCheckpoint = serde_json::from_str(&meta).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            Ok((
                cp,
                CheckpointBlobs {
                    patch_key: r.get(1)?,
                    untracked_key: r.get(2)?,
                    bundle_key: r.get(3)?,
                },
            ))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Pods with active or idle sessions: the ones whose death matters.
    pub fn live_pods(&self) -> Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT DISTINCT pod_name FROM sessions WHERE status IN ('active', 'idle')")?;
        let rows = stmt.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Marks active sessions with no writes since `cutoff` idle. Returns how many.
    pub fn mark_idle(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        // `last_active_at` comes from transcript timestamps, so compare as
        // instants rather than as text in whatever offset they were written.
        let mut stmt = self
            .conn
            .prepare("SELECT session_id, last_active_at FROM sessions WHERE status = 'active'")?;
        let stale: Vec<String> = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .filter_map(|row| {
                let (id, at) = row.ok()?;
                let at = DateTime::parse_from_rfc3339(&at).ok()?;
                (at < cutoff).then_some(id)
            })
            .collect();
        for id in &stale {
            self.conn.execute(
                "UPDATE sessions SET status = 'idle' WHERE session_id = ?1 AND status = 'active'",
                [id],
            )?;
        }
        Ok(stale.len())
    }

    pub fn file_offset(&self, session_id: &str, path: &str) -> Result<Option<BackupOffset>> {
        Ok(self
            .conn
            .query_row(
                "SELECT generation, acked_offset FROM session_files WHERE session_id = ?1 AND path = ?2",
                params![session_id, path],
                |r| Ok(BackupOffset { generation: r.get(0)?, acked_offset: r.get(1)? }),
            )
            .optional()?)
    }

    /// Records a stored chunk of a session-folder file. Re-checks placement
    /// inside the transaction, like `commit_chunk`.
    pub fn commit_file_chunk(
        &mut self,
        session_id: &str,
        path: &str,
        generation: u64,
        start: u64,
        end: u64,
        blob_key: &str,
    ) -> Result<BackupOffset> {
        let tx = self.conn.transaction()?;
        let current = tx
            .query_row(
                "SELECT generation, acked_offset FROM session_files WHERE session_id = ?1 AND path = ?2",
                params![session_id, path],
                |r| Ok(BackupOffset { generation: r.get(0)?, acked_offset: r.get(1)? }),
            )
            .optional()?;
        match place_chunk(current, generation, start, end) {
            Placement::Append => {}
            Placement::Duplicate(o) => return Ok(o),
            Placement::Conflict(o) => return Err(CatalogError::Conflict(o)),
        }
        tx.execute(
            "INSERT INTO session_files (session_id, path, generation, acked_offset) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(session_id, path) DO UPDATE SET generation = ?3, acked_offset = ?4",
            params![session_id, path, generation, end],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO file_chunks (session_id, path, generation, offset_start, offset_end, blob_key)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![session_id, path, generation, start, end, blob_key],
        )?;
        tx.commit()?;
        Ok(BackupOffset {
            generation,
            acked_offset: end,
        })
    }

    /// A session's backed-up folder files, by path.
    pub fn session_files(
        &self,
        session_id: &str,
    ) -> Result<Vec<cluster_sessions_proto::SessionFile>> {
        let mut stmt = self.conn.prepare(
            "SELECT path, generation, acked_offset FROM session_files WHERE session_id = ?1 ORDER BY path",
        )?;
        let rows = stmt.query_map([session_id], |r| {
            Ok(cluster_sessions_proto::SessionFile {
                path: r.get(0)?,
                generation: r.get(1)?,
                len: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The stored chunks of one file's generation, in offset order.
    pub fn file_chunks(
        &self,
        session_id: &str,
        path: &str,
        generation: u64,
    ) -> Result<Vec<StoredChunk>> {
        let mut stmt = self.conn.prepare(
            "SELECT offset_start, offset_end, blob_key FROM file_chunks
             WHERE session_id = ?1 AND path = ?2 AND generation = ?3 ORDER BY offset_start",
        )?;
        let rows = stmt.query_map(params![session_id, path, generation], |r| {
            Ok(StoredChunk {
                offset_start: r.get(0)?,
                offset_end: r.get(1)?,
                blob_key: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Sessions worth compacting: not active, with more than one chunk in a
    /// stream (the transcript's current generation, or a folder file's).
    /// Returns `(session_id, file)`, file `None` for the transcript.
    pub fn compaction_candidates(&self, limit: usize) -> Result<Vec<(String, Option<String>)>> {
        let mut out = Vec::new();
        let mut stmt = self.conn.prepare(
            "SELECT s.session_id FROM sessions s JOIN chunks c
               ON c.session_id = s.session_id AND c.generation = s.generation
             WHERE s.status != 'active'
             GROUP BY s.session_id HAVING COUNT(*) > 1 LIMIT ?1",
        )?;
        for id in stmt.query_map([limit as i64], |r| r.get::<_, String>(0))? {
            out.push((id?, None));
        }
        let mut stmt = self.conn.prepare(
            "SELECT f.session_id, f.path FROM session_files f
               JOIN sessions s ON s.session_id = f.session_id
               JOIN file_chunks c ON c.session_id = f.session_id AND c.path = f.path AND c.generation = f.generation
             WHERE s.status != 'active'
             GROUP BY f.session_id, f.path HAVING COUNT(*) > 1 LIMIT ?1",
        )?;
        for row in stmt.query_map([limit as i64], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })? {
            let (id, path) = row?;
            out.push((id, Some(path)));
        }
        Ok(out)
    }

    /// Replaces a stream's chunks `[0, end)` of `generation` with one stored
    /// blob, if the stream is still exactly there (no chunk added or
    /// generation started since it was read). Returns the replaced blob keys,
    /// to delete; `None` when it moved on.
    pub fn swap_in_compacted(
        &mut self,
        session_id: &str,
        file: Option<&str>,
        generation: u64,
        end: u64,
        blob_key: &str,
    ) -> Result<Option<Vec<String>>> {
        let tx = self.conn.transaction()?;
        let position: Option<BackupOffset> = match file {
            None => tx
                .query_row(
                    "SELECT generation, acked_offset FROM sessions WHERE session_id = ?1",
                    [session_id],
                    |r| Ok(BackupOffset { generation: r.get(0)?, acked_offset: r.get(1)? }),
                )
                .optional()?,
            Some(path) => tx
                .query_row(
                    "SELECT generation, acked_offset FROM session_files WHERE session_id = ?1 AND path = ?2",
                    params![session_id, path],
                    |r| Ok(BackupOffset { generation: r.get(0)?, acked_offset: r.get(1)? }),
                )
                .optional()?,
        };
        if position
            != Some(BackupOffset {
                generation,
                acked_offset: end,
            })
        {
            return Ok(None);
        }
        let (table, path_clause) = match file {
            None => ("chunks", ""),
            Some(_) => ("file_chunks", " AND path = ?3"),
        };
        let old: Vec<String> = {
            let sql = format!(
                "SELECT blob_key FROM {table} WHERE session_id = ?1 AND generation = ?2{path_clause}"
            );
            let mut stmt = tx.prepare(&sql)?;
            match file {
                None => stmt
                    .query_map(params![session_id, generation], |r| r.get(0))?
                    .collect::<Result<Vec<String>, _>>()?,
                Some(p) => stmt
                    .query_map(params![session_id, generation, p], |r| r.get(0))?
                    .collect::<Result<Vec<String>, _>>()?,
            }
        };
        match file {
            None => {
                tx.execute(
                    "DELETE FROM chunks WHERE session_id = ?1 AND generation = ?2",
                    params![session_id, generation],
                )?;
                tx.execute(
                    "INSERT INTO chunks (session_id, generation, offset_start, offset_end, blob_key) VALUES (?1, ?2, 0, ?3, ?4)",
                    params![session_id, generation, end, blob_key],
                )?;
            }
            Some(p) => {
                tx.execute(
                    "DELETE FROM file_chunks WHERE session_id = ?1 AND path = ?2 AND generation = ?3",
                    params![session_id, p, generation],
                )?;
                tx.execute(
                    "INSERT INTO file_chunks (session_id, path, generation, offset_start, offset_end, blob_key)
                     VALUES (?1, ?2, ?3, 0, ?4, ?5)",
                    params![session_id, p, generation, end, blob_key],
                )?;
            }
        }
        tx.commit()?;
        Ok(Some(old.into_iter().filter(|k| k != blob_key).collect()))
    }

    /// Retention: drops all but the newest `keep` checkpoints of every
    /// session. Returns the dropped checkpoints' blob keys, to delete.
    pub fn prune_checkpoints(&mut self, keep: usize) -> Result<Vec<String>> {
        let tx = self.conn.transaction()?;
        let doomed: Vec<DoomedCheckpoint> = {
            let mut stmt = tx.prepare(
                "SELECT session_id, taken_at, patch_key, untracked_key, bundle_key FROM (
                   SELECT *, ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY taken_at DESC) AS n
                   FROM checkpoints) WHERE n > ?1",
            )?;
            stmt.query_map([keep as i64], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<_, _>>()?
        };
        let mut keys = Vec::new();
        for (id, taken, p, u, b) in doomed {
            tx.execute(
                "DELETE FROM checkpoints WHERE session_id = ?1 AND taken_at = ?2",
                params![id, taken],
            )?;
            keys.extend([p, u, b].into_iter().flatten());
        }
        tx.commit()?;
        Ok(keys)
    }

    /// Retention: drops the chunks of superseded generations (a transcript
    /// or file that was rewritten); only the current one can be restored.
    /// Returns their blob keys.
    pub fn prune_old_generations(&mut self) -> Result<Vec<String>> {
        let tx = self.conn.transaction()?;
        let mut keys: Vec<String> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT c.blob_key FROM chunks c JOIN sessions s ON s.session_id = c.session_id
                 WHERE c.generation < s.generation",
            )?;
            keys.extend(
                stmt.query_map([], |r| r.get(0))?
                    .collect::<Result<Vec<String>, _>>()?,
            );
            let mut stmt = tx.prepare(
                "SELECT c.blob_key FROM file_chunks c JOIN session_files f
                   ON f.session_id = c.session_id AND f.path = c.path
                 WHERE c.generation < f.generation",
            )?;
            keys.extend(
                stmt.query_map([], |r| r.get(0))?
                    .collect::<Result<Vec<String>, _>>()?,
            );
        }
        tx.execute(
            "DELETE FROM chunks WHERE EXISTS (SELECT 1 FROM sessions s
               WHERE s.session_id = chunks.session_id AND chunks.generation < s.generation)",
            [],
        )?;
        tx.execute(
            "DELETE FROM file_chunks WHERE EXISTS (SELECT 1 FROM session_files f
               WHERE f.session_id = file_chunks.session_id AND f.path = file_chunks.path
                 AND file_chunks.generation < f.generation)",
            [],
        )?;
        tx.commit()?;
        Ok(keys)
    }

    /// Retention: idle or crashed sessions quiet since before `cutoff`
    /// become archived. Returns how many.
    pub fn archive_quiet(&self, cutoff: DateTime<Utc>) -> Result<usize> {
        let mut stmt = self.conn.prepare(
            "SELECT session_id, last_active_at FROM sessions WHERE status IN ('idle', 'crashed')",
        )?;
        let ids: Vec<String> = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .filter_map(|row| {
                let (id, at) = row.ok()?;
                (DateTime::parse_from_rfc3339(&at).ok()? < cutoff).then_some(id)
            })
            .collect();
        for id in &ids {
            self.conn.execute(
                "UPDATE sessions SET status = 'archived' WHERE session_id = ?1 AND status IN ('idle', 'crashed')",
                [id],
            )?;
        }
        Ok(ids.len())
    }

    /// Retention: forgets archived sessions quiet since before `cutoff`,
    /// with everything stored for them. Returns their blob keys.
    pub fn delete_archived(&mut self, cutoff: DateTime<Utc>) -> Result<(usize, Vec<String>)> {
        let ids: Vec<String> = {
            let mut stmt = self.conn.prepare(
                "SELECT session_id, last_active_at FROM sessions WHERE status = 'archived'",
            )?;
            stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .filter_map(|row| {
                    let (id, at) = row.ok()?;
                    (DateTime::parse_from_rfc3339(&at).ok()? < cutoff).then_some(id)
                })
                .collect()
        };
        let tx = self.conn.transaction()?;
        let mut keys = Vec::new();
        for id in &ids {
            for sql in [
                "SELECT blob_key FROM chunks WHERE session_id = ?1",
                "SELECT blob_key FROM file_chunks WHERE session_id = ?1",
                "SELECT patch_key FROM checkpoints WHERE session_id = ?1 AND patch_key IS NOT NULL",
                "SELECT untracked_key FROM checkpoints WHERE session_id = ?1 AND untracked_key IS NOT NULL",
                "SELECT bundle_key FROM checkpoints WHERE session_id = ?1 AND bundle_key IS NOT NULL",
            ] {
                let mut stmt = tx.prepare(sql)?;
                keys.extend(
                    stmt.query_map([id], |r| r.get(0))?
                        .collect::<Result<Vec<String>, _>>()?,
                );
            }
            for table in [
                "usage",
                "chunks",
                "file_chunks",
                "session_files",
                "checkpoints",
                "pod_history",
                "sessions",
            ] {
                tx.execute(&format!("DELETE FROM {table} WHERE session_id = ?1"), [id])?;
            }
        }
        tx.commit()?;
        Ok((ids.len(), keys))
    }

    /// Records the usage lines of a session's transcript or subagent
    /// transcript. A reply seen again keeps the largest value of each field.
    pub fn record_usage(&mut self, session_id: &str, lines: &[UsageLine]) -> Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO usage (session_id, message_id, ts, model, input, output, cache_create, cache_read)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(session_id, message_id) DO UPDATE SET
                     ts = COALESCE(ts, excluded.ts),
                     model = COALESCE(model, excluded.model),
                     input = MAX(input, excluded.input),
                     output = MAX(output, excluded.output),
                     cache_create = MAX(cache_create, excluded.cache_create),
                     cache_read = MAX(cache_read, excluded.cache_read)",
            )?;
            for u in lines {
                stmt.execute(params![
                    session_id,
                    u.message_id,
                    u.timestamp
                        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
                    u.model,
                    u.input_tokens as i64,
                    u.output_tokens as i64,
                    u.cache_creation_input_tokens as i64,
                    u.cache_read_input_tokens as i64,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Token usage over the sessions `visible_to` may see (see
    /// [`Catalog::query`]; `None`: every session), grouped. A reply
    /// (`message.id`) found in several of them counts once.
    pub fn usage(&self, q: &UsageQuery, visible_to: Option<PodView<'_>>) -> Result<Vec<UsageRow>> {
        let mut args: Vec<Option<String>> = Vec::new();
        let mut arg = |v: Option<String>| {
            args.push(v);
            format!("?{}", args.len())
        };
        let mut filter = String::from("1=1");
        if let Some(v) = visible_to {
            filter += &visibility_clause(v, &mut |a| arg(Some(a)));
        }
        if let Some(since) = q.since {
            filter += &format!(
                " AND u.ts >= {}",
                arg(Some(
                    since.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
                ))
            );
        }
        let (key, label) = match q.by {
            UsageGroup::Repo => ("COALESCE(s.repo_name, '')", "NULL"),
            UsageGroup::Model => ("COALESCE(d.model, '')", "NULL"),
            UsageGroup::Session => (
                "s.session_id",
                "COALESCE(s.custom_title, s.agent_name, s.title, s.first_prompt)",
            ),
        };
        // One row per reply over the visible sessions (the first session
        // it was seen in, by id), then grouped.
        let sql = format!(
            "WITH v AS (
                 SELECT u.* FROM usage u JOIN sessions s ON s.session_id = u.session_id
                 WHERE {filter}),
             d AS (
                 SELECT message_id, MIN(session_id) AS session_id, MAX(model) AS model,
                     MAX(input) AS input, MAX(output) AS output,
                     MAX(cache_create) AS cache_create, MAX(cache_read) AS cache_read
                 FROM v GROUP BY message_id)
             SELECT {key}, MAX({label}), COUNT(DISTINCT d.session_id), COUNT(*),
                 SUM(d.input), SUM(d.output), SUM(d.cache_create), SUM(d.cache_read)
             FROM d JOIN sessions s ON s.session_id = d.session_id
             GROUP BY 1
             ORDER BY SUM(d.input + d.output + d.cache_create + d.cache_read) DESC, 1"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args.iter()), |r| {
            Ok(UsageRow {
                key: r.get(0)?,
                label: r.get(1)?,
                sessions: r.get(2)?,
                messages: r.get(3)?,
                input_tokens: r.get::<_, i64>(4)? as u64,
                output_tokens: r.get::<_, i64>(5)? as u64,
                cache_creation_input_tokens: r.get::<_, i64>(6)? as u64,
                cache_read_input_tokens: r.get::<_, i64>(7)? as u64,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Sessions stored before usage and names were read at upload, whose
    /// stored transcripts the server reads once.
    pub fn sessions_to_rescan(&self, limit: u32) -> Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT session_id FROM sessions WHERE rescanned = 0 LIMIT ?1")?;
        let rows = stmt.query_map([limit], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Ends a session's rescan: names it found (only where none is known
    /// yet) and the flag.
    pub fn finish_rescan(&self, session_id: &str, names: &SessionMetaUpdate) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET rescanned = 1,
                 custom_title = COALESCE(custom_title, ?2),
                 agent_name = COALESCE(agent_name, ?3)
             WHERE session_id = ?1",
            params![session_id, names.custom_title, names.agent_name],
        )?;
        Ok(())
    }

    /// Test helper: makes a session look stored before usage and names were
    /// read at upload.
    #[cfg(test)]
    pub(crate) fn forget_scan(&self, session_id: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM usage WHERE session_id = ?1", [session_id])?;
        self.conn.execute(
            "UPDATE sessions SET rescanned = 0, custom_title = NULL, agent_name = NULL
             WHERE session_id = ?1",
            [session_id],
        )?;
        Ok(())
    }

    /// Marks every active or idle session on `pod` crashed. Returns how many.
    pub fn mark_pod_crashed(&self, pod: &str) -> Result<usize> {
        Ok(self.conn.execute(
            "UPDATE sessions SET status = 'crashed'
             WHERE pod_name = ?1 AND status IN ('active', 'idle')",
            [pod],
        )?)
    }
}

/// ` AND ...`: the sessions `v` may see (its own; crashed and archived ones
/// it [shares](PodView::shares)), over columns of `sessions` (unqualified,
/// or as `s`). `arg` adds an argument and returns its placeholder.
fn visibility_clause(v: PodView<'_>, arg: &mut dyn FnMut(String) -> String) -> String {
    let pod = arg(v.pod.into());
    // `IS` matches NULL to NULL: unowned pods see unowned sessions
    // (unless owners are required: then only their own).
    let slug = match v.owner_slug {
        Some(s) => Some(arg(s.into())),
        None if v.require_owner => None,
        None => Some("NULL".into()),
    };
    match slug {
        Some(slug) => format!(
            " AND (pod_name = {pod} OR (status IN ('crashed', 'archived') \
             AND owner_slug IS {slug}))"
        ),
        None => format!(" AND pod_name = {pod}"),
    }
}

fn record_from_row(r: &Row<'_>) -> rusqlite::Result<SessionRecord> {
    let status: String = r.get(11)?;
    let time = |i: usize| -> rusqlite::Result<DateTime<Utc>> {
        let s: String = r.get(i)?;
        DateTime::parse_from_rfc3339(&s)
            .map(|t| t.with_timezone(&Utc))
            .map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    i,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })
    };
    Ok(SessionRecord {
        session_id: r.get(0)?,
        pod_name: r.get(1)?,
        node_name: r.get(2)?,
        cwd: r.get(3)?,
        encoded_cwd: r.get(4)?,
        repo_remote: r.get(5)?,
        branch: r.get(6)?,
        head_commit: r.get(7)?,
        summary: r.get(8)?,
        model: r.get(9)?,
        message_count: r.get(10)?,
        status: status.parse().unwrap_or(SessionStatus::Active),
        offset: BackupOffset {
            generation: r.get(12)?,
            acked_offset: r.get(13)?,
        },
        has_dirty_patch: r.get(14)?,
        created_at: time(15)?,
        last_active_at: time(16)?,
        owner_slug: r.get(17)?,
        name: r.get(18)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn off(generation: u64, acked_offset: u64) -> BackupOffset {
        BackupOffset {
            generation,
            acked_offset,
        }
    }

    #[test]
    fn placement_rules() {
        use Placement::*;
        assert_eq!(place_chunk(None, 0, 0, 10), Append);
        // A stream starts at generation 0.
        assert_eq!(place_chunk(None, 3, 5, 10), Conflict(off(0, 0)));
        assert_eq!(place_chunk(None, 3, 0, 10), Conflict(off(0, 0)));
        // Generations go up by exactly one.
        assert_eq!(place_chunk(Some(off(0, 10)), 5, 0, 4), Conflict(off(1, 0)));
        assert_eq!(
            place_chunk(Some(off(0, 10)), u64::MAX, 0, 4),
            Conflict(off(1, 0))
        );
        assert_eq!(place_chunk(Some(off(0, 10)), 0, 10, 20), Append);
        assert_eq!(
            place_chunk(Some(off(0, 10)), 0, 0, 10),
            Duplicate(off(0, 10))
        );
        assert_eq!(
            place_chunk(Some(off(0, 10)), 0, 5, 15),
            Conflict(off(0, 10))
        );
        assert_eq!(
            place_chunk(Some(off(0, 10)), 0, 20, 30),
            Conflict(off(0, 10))
        );
        assert_eq!(place_chunk(Some(off(0, 10)), 1, 0, 4), Append);
        assert_eq!(place_chunk(Some(off(0, 10)), 1, 4, 8), Conflict(off(1, 0)));
        assert_eq!(
            place_chunk(Some(off(2, 10)), 1, 10, 20),
            Conflict(off(2, 10))
        );
    }

    fn commit<'a>(
        cat: &mut Catalog,
        pod: &'a str,
        generation: u64,
        start: u64,
        end: u64,
        meta: &'a SessionMetaUpdate,
    ) -> Result<BackupOffset> {
        let key = format!("s/gen-{generation}/{start}");
        cat.commit_chunk(&ChunkCommit {
            session_id: "s",
            pod_name: pod,
            node_name: None,
            encoded_cwd: "-w-app",
            generation,
            offset_start: start,
            offset_end: end,
            blob_key: &key,
            meta,
            owner_slug: None,
            now: Utc::now(),
        })
    }

    fn reply(id: &str, model: &str, input: u64, output: u64, ts: &str) -> UsageLine {
        UsageLine {
            message_id: id.into(),
            timestamp: Some(ts.parse().unwrap()),
            model: Some(model.into()),
            input_tokens: input,
            output_tokens: output,
            cache_creation_input_tokens: 1,
            cache_read_input_tokens: 10,
        }
    }

    fn new_session(cat: &mut Catalog, id: &str, pod: &str) {
        cat.commit_chunk(&ChunkCommit {
            session_id: id,
            pod_name: pod,
            node_name: None,
            encoded_cwd: "-w-app",
            generation: 0,
            offset_start: 0,
            offset_end: 10,
            blob_key: &format!("k/{id}"),
            meta: &SessionMetaUpdate {
                cwd: Some("/w/app".into()),
                title: Some(format!("title {id}")),
                ..Default::default()
            },
            owner_slug: None,
            now: Utc::now(),
        })
        .unwrap();
    }

    #[test]
    fn usage_counts_each_reply_once_and_respects_visibility() {
        let mut cat = Catalog::open_in_memory().unwrap();
        new_session(&mut cat, "a", "p0");
        new_session(&mut cat, "b", "p1");
        cat.conn
            .execute(
                "UPDATE sessions SET repo_name = 'oxide' WHERE session_id = 'a'",
                [],
            )
            .unwrap();
        let t1 = "2026-12-01T10:00:00Z";
        let t2 = "2026-12-03T10:00:00Z";
        cat.record_usage(
            "a",
            &[
                reply("m1", "opus", 5, 7, t1),
                // The same reply's next line: largest values win, not a sum.
                reply("m1", "opus", 5, 9, t1),
                reply("m2", "haiku", 1, 1, t2),
            ],
        )
        .unwrap();
        // Seen again later (a re-upload): still once.
        cat.record_usage("a", &[reply("m1", "opus", 5, 9, t1)])
            .unwrap();
        // A fork copied m1 into b, which also has its own reply.
        cat.record_usage(
            "b",
            &[
                reply("m1", "opus", 5, 9, t1),
                reply("m3", "opus", 100, 0, t2),
            ],
        )
        .unwrap();

        let q = |by, since: Option<&str>| UsageQuery {
            by,
            since: since.map(|s| s.parse().unwrap()),
        };
        let by_model = cat.usage(&q(UsageGroup::Model, None), None).unwrap();
        assert_eq!(by_model.len(), 2);
        assert_eq!(by_model[0].key, "opus");
        assert_eq!(by_model[0].messages, 2); // m1 once, m3
        assert_eq!(by_model[0].input_tokens, 105);
        assert_eq!(by_model[0].output_tokens, 9);
        assert_eq!(by_model[0].cache_read_input_tokens, 20);
        assert_eq!(by_model[1].key, "haiku");

        let by_repo = cat.usage(&q(UsageGroup::Repo, None), None).unwrap();
        // m1 goes to the first session it is in (a); b keeps m3.
        assert_eq!(
            by_repo
                .iter()
                .map(|r| (r.key.as_str(), r.messages))
                .collect::<Vec<_>>(),
            [("", 1), ("oxide", 2)]
        );

        let by_session = cat.usage(&q(UsageGroup::Session, Some(t2)), None).unwrap();
        assert_eq!(by_session.len(), 2);
        assert_eq!(by_session[0].key, "b");
        assert_eq!(by_session[0].label.as_deref(), Some("title b"));
        assert_eq!(by_session[0].messages, 1); // since t2: m3 only

        // Pod p1 sees only b (a is live on p0): m1 counts there now.
        let view = PodView {
            pod: "p1",
            owner_slug: None,
            require_owner: false,
        };
        let mine = cat
            .usage(&q(UsageGroup::Session, None), Some(view))
            .unwrap();
        assert_eq!(mine.len(), 1);
        assert_eq!((mine[0].key.as_str(), mine[0].messages), ("b", 2));
        // Once a crashes, an unowned pod shares it.
        cat.mark_pod_crashed("p0").unwrap();
        let mine = cat
            .usage(&q(UsageGroup::Session, None), Some(view))
            .unwrap();
        assert_eq!(mine.len(), 2);

        // Deleting a session takes its usage along.
        cat.conn
            .execute(
                "UPDATE sessions SET status = 'archived' WHERE session_id = 'a'",
                [],
            )
            .unwrap();
        cat.delete_archived(Utc::now() + chrono::Duration::days(1))
            .unwrap();
        let left: u64 = cat
            .conn
            .query_row(
                "SELECT COUNT(*) FROM usage WHERE session_id = 'a'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(left, 0);
    }

    #[test]
    fn a_session_is_named_by_its_rename_else_its_agent_name() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let none = SessionMetaUpdate {
            cwd: Some("/w/app".into()),
            ..Default::default()
        };
        commit(&mut cat, "p0", 0, 0, 10, &none).unwrap();
        assert_eq!(cat.get("s").unwrap().unwrap().name, None);
        let agent = SessionMetaUpdate {
            agent_name: Some("fix-the-build".into()),
            ..Default::default()
        };
        commit(&mut cat, "p0", 0, 10, 20, &agent).unwrap();
        assert_eq!(
            cat.get("s").unwrap().unwrap().name.as_deref(),
            Some("fix-the-build")
        );
        let renamed = SessionMetaUpdate {
            custom_title: Some("build fixer".into()),
            ..Default::default()
        };
        commit(&mut cat, "p0", 0, 20, 30, &renamed).unwrap();
        // Later chunks that say nothing keep both.
        commit(&mut cat, "p0", 0, 30, 40, &none).unwrap();
        commit(&mut cat, "p0", 0, 40, 50, &agent).unwrap();
        assert_eq!(
            cat.get("s").unwrap().unwrap().name.as_deref(),
            Some("build fixer")
        );
    }

    #[test]
    fn commits_merge_metadata_and_track_pods() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let first = SessionMetaUpdate {
            cwd: Some("/w/app".into()),
            git_branch: Some("main".into()),
            first_prompt: Some("fix the build".into()),
            messages_added: 2,
            ..Default::default()
        };
        assert_eq!(
            commit(&mut cat, "p0", 0, 0, 10, &first).unwrap(),
            off(0, 10)
        );

        let second = SessionMetaUpdate {
            first_prompt: Some("later prompt".into()),
            title: Some("Fix the build".into()),
            messages_added: 3,
            ..Default::default()
        };
        // Another pod may not write to it, appending or with a new generation.
        assert!(matches!(
            commit(&mut cat, "p1", 0, 10, 25, &second),
            Err(CatalogError::NotOwner(o)) if o == "p0"
        ));
        assert!(matches!(
            commit(&mut cat, "p1", 1, 0, 25, &second),
            Err(CatalogError::NotOwner(_))
        ));
        // Live on p0: p1 can't claim it, unless forced.
        assert!(matches!(
            cat.claim("s", to("p1", None), None, Utc::now()).unwrap(),
            Claim::LiveElsewhere { pod, .. } if pod == "p0"
        ));
        cat.mark_pod_crashed("p0").unwrap();
        assert_eq!(
            cat.claim("s", to("p1", None), None, Utc::now()).unwrap(),
            Claim::Claimed
        );
        assert_eq!(cat.get("s").unwrap().unwrap().status, SessionStatus::Idle);
        assert!(matches!(
            commit(&mut cat, "p0", 0, 10, 25, &second),
            Err(CatalogError::NotOwner(o)) if o == "p1"
        ));
        commit(&mut cat, "p1", 0, 10, 25, &second).unwrap();
        assert!(matches!(
            commit(&mut cat, "p1", 0, 30, 40, &second),
            Err(CatalogError::Conflict(o)) if o == off(0, 25)
        ));
        assert_eq!(
            cat.claim("nope", to("p1", None), None, Utc::now()).unwrap(),
            Claim::NotFound
        );

        let r = cat.get("s").unwrap().unwrap();
        assert_eq!(r.cwd, "/w/app");
        assert_eq!(r.branch.as_deref(), Some("main"));
        assert_eq!(r.summary.as_deref(), Some("Fix the build"));
        assert_eq!(r.message_count, 5);
        assert_eq!(r.pod_name, "p1");
        assert_eq!(r.offset, off(0, 25));
        assert_eq!(cat.pod_history("s").unwrap(), ["p0", "p1"]);
        assert_eq!(cat.chunks("s", 0).unwrap().len(), 2);

        // A new generation restarts the message count.
        commit(
            &mut cat,
            "p1",
            1,
            0,
            5,
            &SessionMetaUpdate {
                messages_added: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(cat.get("s").unwrap().unwrap().message_count, 1);
    }

    fn checkpoint(at_ms: i64, head: &str, dirty: bool) -> GitCheckpoint {
        GitCheckpoint {
            session_id: "s".into(),
            taken_at: DateTime::from_timestamp_millis(at_ms).unwrap(),
            cwd: "/w/app".into(),
            repo_root: "/w/app".into(),
            repo_remote: Some("git@github.com:o/oxide-route.git".into()),
            branch: Some("feat".into()),
            head_commit: Some(head.into()),
            patch_bytes: if dirty { 10 } else { 0 },
            untracked_bytes: 0,
            unpushed_commits: 0,
            bundle_bytes: 0,
            truncated: false,
        }
    }

    #[test]
    fn retention_rules() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let m = SessionMetaUpdate::default();
        commit(&mut cat, "p", 0, 0, 10, &m).unwrap();
        commit(&mut cat, "p", 0, 10, 20, &m).unwrap();
        // Rewritten: generation 1 supersedes generation 0's two chunks.
        commit(&mut cat, "p", 1, 0, 5, &m).unwrap();
        let blobs = |n: &str| CheckpointBlobs {
            patch_key: Some(format!("p{n}")),
            ..Default::default()
        };
        for (i, ms) in [1_000, 2_000, 3_000].iter().enumerate() {
            let cp = checkpoint(*ms, "h", true);
            cat.add_checkpoint(&cp, &blobs(&i.to_string()), cp.taken_at)
                .unwrap();
        }

        // The two oldest checkpoints go, newest kept.
        assert_eq!(cat.prune_checkpoints(1).unwrap(), ["p1", "p0"]);
        assert_eq!(cat.checkpoints("s").unwrap().len(), 1);
        // Generation 0's chunks go; generation 1 stays.
        assert_eq!(
            cat.prune_old_generations().unwrap(),
            ["s/gen-0/0", "s/gen-0/10"]
        );
        assert_eq!(cat.chunks("s", 1).unwrap().len(), 1);
        assert!(cat.prune_old_generations().unwrap().is_empty());

        // Active sessions are never archived; crashed and quiet ones are.
        assert_eq!(
            cat.archive_quiet(Utc::now() + chrono::Duration::seconds(1))
                .unwrap(),
            0
        );
        cat.mark_pod_crashed("p").unwrap();
        assert_eq!(
            cat.archive_quiet(Utc::now() - chrono::Duration::hours(1))
                .unwrap(),
            0,
            "not quiet long enough"
        );
        assert_eq!(
            cat.archive_quiet(Utc::now() + chrono::Duration::seconds(1))
                .unwrap(),
            1
        );
        assert_eq!(
            cat.get("s").unwrap().unwrap().status,
            SessionStatus::Archived
        );

        // Deleting archived sessions takes everything stored for them.
        let (n, mut keys) = cat
            .delete_archived(Utc::now() + chrono::Duration::seconds(1))
            .unwrap();
        keys.sort();
        assert_eq!(
            (n, keys),
            (1, vec!["p2".to_string(), "s/gen-1/0".to_string()])
        );
        assert!(cat.get("s").unwrap().is_none());
        assert!(cat.checkpoints("s").unwrap().is_empty());
    }

    #[test]
    fn a_compaction_swap_gives_way_to_a_newer_append() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let m = SessionMetaUpdate::default();
        commit(&mut cat, "p", 0, 0, 10, &m).unwrap();
        commit(&mut cat, "p", 0, 10, 20, &m).unwrap();
        // Read at 20, but a chunk lands before the swap: no swap.
        commit(&mut cat, "p", 0, 20, 30, &m).unwrap();
        assert_eq!(
            cat.swap_in_compacted("s", None, 0, 20, "s/merged").unwrap(),
            None
        );
        assert_eq!(cat.chunks("s", 0).unwrap().len(), 3);
        // Up to date: swapped, and the old keys come back for deletion.
        let old = cat
            .swap_in_compacted("s", None, 0, 30, "s/merged")
            .unwrap()
            .unwrap();
        assert_eq!(old.len(), 3);
        let c = cat.chunks("s", 0).unwrap();
        assert_eq!(
            (
                c.len(),
                c[0].offset_start,
                c[0].offset_end,
                c[0].blob_key.as_str()
            ),
            (1, 0, 30, "s/merged")
        );
    }

    #[test]
    fn checkpoints_update_the_session_from_the_newest() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let blobs = CheckpointBlobs::default();
        let at = |ms| DateTime::from_timestamp_millis(ms).unwrap();
        // Unknown session: refused, nothing stored.
        assert!(
            cat.add_checkpoint(&checkpoint(1_000, "aaa", true), &blobs, at(1_000))
                .unwrap()
                .is_none()
        );
        assert!(cat.checkpoints("s").unwrap().is_empty());

        commit(&mut cat, "p0", 0, 0, 10, &SessionMetaUpdate::default()).unwrap();
        // A client-chosen time far in the future is ignored: the server
        // stamps its own.
        let stamped = cat
            .add_checkpoint(
                &checkpoint(9_999_999_999_999, "aaa", false),
                &blobs,
                at(2_000),
            )
            .unwrap()
            .unwrap();
        assert_eq!(stamped, at(2_000));
        // A second in the same millisecond lands just after; nothing is replaced.
        let second = cat
            .add_checkpoint(&checkpoint(1, "bbb", true), &blobs, at(2_000))
            .unwrap()
            .unwrap();
        assert_eq!(second, at(2_001));

        let r = cat.get("s").unwrap().unwrap();
        assert_eq!(r.head_commit.as_deref(), Some("bbb"));
        assert_eq!(r.branch.as_deref(), Some("feat"));
        assert!(r.has_dirty_patch);
        let cps = cat.checkpoints("s").unwrap();
        assert_eq!(
            cps.iter()
                .map(|c| (c.0.head_commit.clone().unwrap(), c.0.taken_at))
                .collect::<Vec<_>>(),
            [
                ("bbb".to_string(), at(2_001)),
                ("aaa".to_string(), at(2_000))
            ]
        );
        // The repo filter now finds it.
        let q = SessionQuery {
            repo: Some("oxide-route".into()),
            ..Default::default()
        };
        assert_eq!(cat.query(&q, None).unwrap().len(), 1);
    }

    fn add(cat: &mut Catalog, id: &str, pod: &str, owner_slug: Option<&str>) {
        cat.commit_chunk(&ChunkCommit {
            session_id: id,
            pod_name: pod,
            node_name: None,
            encoded_cwd: "-w",
            generation: 0,
            offset_start: 0,
            offset_end: 1,
            blob_key: id,
            meta: &SessionMetaUpdate::default(),
            owner_slug,
            now: Utc::now(),
        })
        .unwrap();
    }

    fn view<'a>(pod: &'a str, owner_slug: Option<&'a str>) -> Option<PodView<'a>> {
        Some(PodView {
            pod,
            owner_slug,
            require_owner: false,
        })
    }

    fn to<'a>(pod: &'a str, owner_slug: Option<&'a str>) -> ClaimTarget<'a> {
        ClaimTarget {
            pod,
            owner_slug,
            force: false,
            reassign_owner: false,
        }
    }

    fn ids(cat: &Catalog, v: Option<PodView<'_>>) -> Vec<String> {
        let mut v: Vec<String> = cat
            .query(&SessionQuery::default(), v)
            .unwrap()
            .into_iter()
            .map(|r| r.session_id)
            .collect();
        v.sort();
        v
    }

    #[test]
    fn a_pod_sees_its_own_sessions_and_restorable_ones() {
        let mut cat = Catalog::open_in_memory().unwrap();
        for (id, pod) in [("a", "p0"), ("b", "p1"), ("c", "p1")] {
            add(&mut cat, id, pod, None);
        }
        assert_eq!(ids(&cat, view("p0", None)), ["a"]);
        assert_eq!(ids(&cat, None), ["a", "b", "c"]);
        cat.mark_pod_crashed("p1").unwrap();
        assert_eq!(ids(&cat, view("p0", None)), ["a", "b", "c"]);
    }

    #[test]
    fn crashed_sessions_are_restorable_only_by_their_owner() {
        let mut cat = Catalog::open_in_memory().unwrap();
        add(&mut cat, "x", "alice-0", Some("alice"));
        add(&mut cat, "y", "bob-0", Some("bob"));
        add(&mut cat, "z", "legacy-0", None);
        assert_eq!(
            cat.get("x").unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
        for p in ["alice-0", "bob-0", "legacy-0"] {
            cat.mark_pod_crashed(p).unwrap();
        }
        // Another pod of the same owner sees it; other owners and unowned
        // pods don't, and an unowned pod sees only unowned ones.
        assert_eq!(ids(&cat, view("alice-1", Some("alice"))), ["x"]);
        assert_eq!(ids(&cat, view("bob-1", Some("bob"))), ["y"]);
        assert_eq!(ids(&cat, view("legacy-1", None)), ["z"]);
        // Its own pod still sees it, whatever its label says now.
        assert_eq!(ids(&cat, view("bob-0", Some("carol"))), ["y"]);
        assert_eq!(ids(&cat, None), ["x", "y", "z"]);

        let by = |pod, slug| view(pod, slug);
        let now = Utc::now();
        assert_eq!(
            cat.claim("x", to("bob-1", Some("bob")), by("bob-1", Some("bob")), now)
                .unwrap(),
            Claim::NotFound
        );
        assert_eq!(
            cat.claim("x", to("legacy-1", None), by("legacy-1", None), now)
                .unwrap(),
            Claim::NotFound
        );
        let alice = to("alice-1", Some("alice"));
        assert_eq!(
            cat.claim("z", alice, by("alice-1", Some("alice")), now)
                .unwrap(),
            Claim::NotFound
        );
        assert_eq!(
            cat.claim("x", alice, by("alice-1", Some("alice")), now)
                .unwrap(),
            Claim::Claimed
        );
        // Moving keeps the owner.
        assert_eq!(
            cat.get("x").unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
    }

    #[test]
    fn the_operator_moves_a_session_to_another_owner_only_by_reassigning() {
        let mut cat = Catalog::open_in_memory().unwrap();
        add(&mut cat, "x", "alice-0", Some("alice"));
        add(&mut cat, "z", "legacy-0", None);
        cat.mark_pod_crashed("alice-0").unwrap();
        cat.mark_pod_crashed("legacy-0").unwrap();
        let now = Utc::now();
        // Onto bob's pod, or an unowned one: refused, nothing moves.
        assert_eq!(
            cat.claim("x", to("bob-0", Some("bob")), None, now).unwrap(),
            Claim::OtherOwner {
                session: Some("alice".into()),
                pod: Some("bob".into())
            }
        );
        assert!(matches!(
            cat.claim("x", to("legacy-1", None), None, now).unwrap(),
            Claim::OtherOwner { .. }
        ));
        // A legacy session onto an owned pod too.
        assert!(matches!(
            cat.claim("z", to("alice-1", Some("alice")), None, now)
                .unwrap(),
            Claim::OtherOwner { .. }
        ));
        let r = cat.get("x").unwrap().unwrap();
        assert_eq!(
            (r.pod_name.as_str(), r.owner_slug.as_deref()),
            ("alice-0", Some("alice"))
        );
        // Same owner: fine.
        assert_eq!(
            cat.claim("x", to("alice-1", Some("alice")), None, now)
                .unwrap(),
            Claim::Claimed
        );
        // Reassigning: it moves, and becomes the target owner's.
        cat.mark_pod_crashed("alice-1").unwrap();
        let reassign = ClaimTarget {
            reassign_owner: true,
            ..to("bob-0", Some("bob"))
        };
        assert_eq!(cat.claim("x", reassign, None, now).unwrap(), Claim::Claimed);
        let r = cat.get("x").unwrap().unwrap();
        assert_eq!(
            (r.pod_name.as_str(), r.owner_slug.as_deref()),
            ("bob-0", Some("bob"))
        );
    }

    #[test]
    fn with_owners_required_an_unowned_pod_sees_only_its_own() {
        let mut cat = Catalog::open_in_memory().unwrap();
        add(&mut cat, "mine", "nolabel-0", None);
        add(&mut cat, "legacy", "legacy-0", None);
        cat.mark_pod_crashed("legacy-0").unwrap();
        let strict = PodView {
            pod: "nolabel-0",
            owner_slug: None,
            require_owner: true,
        };
        assert_eq!(ids(&cat, Some(strict)), ["mine"]);
        assert_eq!(
            cat.claim("legacy", to("nolabel-0", None), Some(strict), Utc::now())
                .unwrap(),
            Claim::NotFound
        );
        // Without the flag it would see (and could claim) the legacy one.
        assert_eq!(ids(&cat, view("nolabel-0", None)), ["legacy", "mine"]);
    }

    #[test]
    fn unowned_sessions_are_adopted_whatever_their_status() {
        let mut cat = Catalog::open_in_memory().unwrap();
        add(&mut cat, "a", "w-0", None);
        add(&mut cat, "b", "w-0", None);
        add(&mut cat, "c", "w-1", None);
        add(&mut cat, "d", "w-0", Some("carol"));
        cat.mark_pod_crashed("w-0").unwrap();
        cat.mark_pod_crashed("w-1").unwrap();
        // The pod got its label: its sessions, crashed ones too.
        assert_eq!(cat.adopt_unowned("alice", Some("w-0")).unwrap(), 2);
        let slug = |cat: &Catalog, id| cat.get(id).unwrap().unwrap().owner_slug;
        assert_eq!(slug(&cat, "a").as_deref(), Some("alice"));
        assert_eq!(slug(&cat, "c"), None);
        // An owner is never overwritten.
        assert_eq!(slug(&cat, "d").as_deref(), Some("carol"));
        // The operator hands the rest of the history to one owner.
        assert_eq!(cat.adopt_unowned("alice", None).unwrap(), 1);
        assert_eq!(slug(&cat, "c").as_deref(), Some("alice"));
        assert!(ids(&cat, view("legacy-9", None)).is_empty());
    }

    #[test]
    fn an_unowned_session_adopts_its_pods_owner_on_write() {
        let mut cat = Catalog::open_in_memory().unwrap();
        add(&mut cat, "s", "p0", None);
        assert_eq!(cat.get("s").unwrap().unwrap().owner_slug, None);
        let next = |cat: &mut Catalog, slug| {
            let at = cat.offset("s").unwrap().unwrap().acked_offset;
            cat.commit_chunk(&ChunkCommit {
                session_id: "s",
                pod_name: "p0",
                node_name: None,
                encoded_cwd: "-w",
                generation: 0,
                offset_start: at,
                offset_end: at + 1,
                blob_key: "k",
                meta: &SessionMetaUpdate::default(),
                owner_slug: slug,
                now: Utc::now(),
            })
            .unwrap();
        };
        next(&mut cat, Some("alice"));
        assert_eq!(
            cat.get("s").unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
        // Once set, never changed.
        next(&mut cat, Some("bob"));
        next(&mut cat, None);
        assert_eq!(
            cat.get("s").unwrap().unwrap().owner_slug.as_deref(),
            Some("alice")
        );
    }

    #[test]
    fn the_owner_column_is_added_to_an_old_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catalog.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute(
                "INSERT INTO sessions (session_id, pod_name, encoded_cwd, status, generation,
                     acked_offset, created_at, last_active_at)
                 VALUES ('old', 'p0', '-w', 'crashed', 0, 1, ?1, ?1)",
                [Utc::now().to_rfc3339()],
            )
            .unwrap();
        }
        let cat = Catalog::open(&path).unwrap();
        assert_eq!(cat.get("old").unwrap().unwrap().owner_slug, None);
        assert_eq!(ids(&cat, view("p1", None)), ["old"]);
        assert!(ids(&cat, view("p1", Some("alice"))).is_empty());
        drop(cat);
        // Opening again is a no-op.
        Catalog::open(&path).unwrap();
    }

    #[test]
    fn the_first_checkpoint_pins_the_remote() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let blobs = CheckpointBlobs::default();
        commit(&mut cat, "p0", 0, 0, 10, &SessionMetaUpdate::default()).unwrap();
        assert_eq!(cat.pinned_remote("s").unwrap(), None);
        cat.add_checkpoint(&checkpoint(1_000, "aaa", false), &blobs, Utc::now())
            .unwrap();
        let mut moved = checkpoint(2_000, "bbb", false);
        moved.repo_remote = Some("https://evil.example/x.git".into());
        cat.add_checkpoint(&moved, &blobs, Utc::now()).unwrap();
        // Retention dropping the first checkpoint doesn't unpin it either.
        cat.prune_checkpoints(1).unwrap();
        assert_eq!(
            cat.pinned_remote("s").unwrap(),
            Some(Some("git@github.com:o/oxide-route.git".into()))
        );
    }

    #[test]
    fn query_filters_and_crash_marking() {
        let mut cat = Catalog::open_in_memory().unwrap();
        let meta = SessionMetaUpdate {
            cwd: Some("/w/oxide-route".into()),
            first_prompt: Some("autorouter perf".into()),
            ..Default::default()
        };
        commit(&mut cat, "p0", 0, 0, 10, &meta).unwrap();

        let q = |q: SessionQuery| cat.query(&q, None).unwrap().len();
        assert_eq!(q(SessionQuery::default()), 1);
        assert_eq!(
            q(SessionQuery {
                q: Some("autorouter".into()),
                ..Default::default()
            }),
            1
        );
        assert_eq!(
            q(SessionQuery {
                q: Some("oxide".into()),
                ..Default::default()
            }),
            1
        );
        assert_eq!(
            q(SessionQuery {
                q: Some("nothing".into()),
                ..Default::default()
            }),
            0
        );
        assert_eq!(
            q(SessionQuery {
                status: Some(SessionStatus::Crashed),
                ..Default::default()
            }),
            0
        );

        assert_eq!(cat.live_pods().unwrap(), ["p0"]);
        // Idle first: a long-quiet session, then its pod dies.
        assert_eq!(
            cat.mark_idle(Utc::now() - chrono::Duration::hours(1))
                .unwrap(),
            0
        );
        assert_eq!(
            cat.mark_idle(Utc::now() + chrono::Duration::seconds(1))
                .unwrap(),
            1
        );
        assert_eq!(
            cat.query(
                &SessionQuery {
                    status: Some(SessionStatus::Idle),
                    ..Default::default()
                },
                None
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(cat.mark_pod_crashed("p0").unwrap(), 1);
        assert!(cat.live_pods().unwrap().is_empty());
        assert_eq!(
            cat.query(
                &SessionQuery {
                    status: Some(SessionStatus::Crashed),
                    pod: Some("p0".into()),
                    ..Default::default()
                },
                None
            )
            .unwrap()
            .len(),
            1
        );
    }
}
