# cluster-sessions-rs

Backs up Claude Code sessions running on K3s worker pods and restores them on
any pod. A central server keeps a catalog and the backups. An agent in each
pod streams transcripts and git state to it and rehydrates them on restore.

It is the third piece next to [`herdr-cluster`](https://github.com/tyevco/herdr-cluster)
(one herdr-core over many pods) and
[`cluster-swap-rs`](https://github.com/tyevco/cluster-swap-rs) (shared Claude accounts).

> **Status:** backup, git checkpoints, crash detection and restore work end
> to end, with the `csess ls`, `inspect`, `snapshot` and `restore` commands.
> Not yet built: chunk compaction, and backing up a session's subagent folder.

## Why

herdr-cluster can re-run a command on another pod (`cluster.resume` with
`allow_relocate`), but the Claude Code conversation lives in the dead pod's
`~/.claude/projects/`. Lose the pod and you lose:

- **The transcript.** `claude --resume <id>` needs the `.jsonl` on the pod it
  runs on, under the same `cwd`.
- **Uncommitted work.** A fresh clone has none of the dirty tree.
- **The history.** There is no cluster-wide list of sessions.

## How it works

```
   Pods (app=herdr-worker)                 cluster-sessions-server
 ┌──────────────────────────┐            ┌─────────────────────────────┐
 │ csess-agent              │  chunks    │ catalog (SQLite)            │
 │  tailer: .jsonl offsets  ├───────────►│ blob store (PVC or S3)      │
 │  git_snap: HEAD + diff   │ checkpoints│ pod watcher: Active→Crashed │
 │  hydrator: restore       │◄───────────┤ restore orchestration       │
 └──────────────────────────┘  restore   └──────────────┬──────────────┘
                                                        │ pick pod / launch
                                                        ▼
                                                  herdr-cluster
```

**Incremental backup** (`csess-agent`, `tailer.rs`)

- Watches `~/.claude/projects/` (debounced ~1.5 s) and uploads only the bytes
  appended since the server's acked offset. Goal: lose at most ~2 s on a crash.
- Uploads end on a newline, so a half-written JSONL line is never sent.
- Chunks are zstd-compressed, sent with `X-Offset-Start`, `X-Offset-End` and
  `X-Prev-Sha256`; the local offset advances only after `200 OK`.
- If a file shrinks (rewrite or compaction), it starts a new generation from
  offset 0.
- Also backs up the session's `<session-uuid>/` folder (subagent
  transcripts, tool output).
- On SIGTERM it syncs every file once more (at most 15 s,
  `CSESS_FINAL_SYNC_SECS`) and exits, well inside the pod's grace period.
  The server stops on SIGTERM too, giving open requests 10 s.

**Git checkpoints** (`git_snap.rs`)

- Taken when a session starts, every 5 min while it is writing, on
  `csess snapshot`, and from the pod's preStop hook.
- Records `cwd`, `origin` remote, branch, `HEAD`, `git diff HEAD` and an archive
  of untracked, non-ignored files.
- Caps: patch 10 MB, untracked 25 MB (`CSESS_MAX_PATCH_BYTES`,
  `CSESS_MAX_UNTRACKED_BYTES`). Always skips `target/`, `node_modules/`,
  `.venv/`, `__pycache__/`, `.next/`, `dist/`. Over the cap, the transcript and
  `HEAD` still upload and the checkpoint is flagged `patch_truncated`.

**Catalog and crash detection** (`cluster-sessions-server`)

- One row per session: pod, node, owner slug, `cwd`, repo, branch, `HEAD`,
  summary, status (`Active` / `Idle` / `Crashed` / `Archived`), generation,
  acked offset.
- A pod watcher marks a pod's live sessions `Crashed` when the pod fails,
  is deleted or terminating, or a container restarts (OOMKilled, Error). A
  heartbeat sweep does the same after 20 s of silence (agents beat every 5 s,
  on their own task so slow uploads can't delay them); it is the only signal
  with `--no-k8s`. A crashed session turns `Active` again when its transcript
  grows.
- Idle sessions (>10 min) are compacted into one `transcript.jsonl.zst`.
- Times are the server's: `last_active_at` is when a chunk arrived (not the
  transcript's own timestamps), and a checkpoint is stamped on arrival,
  at least 1 ms after the session's previous one; an existing checkpoint is
  never replaced.
- A stream starts at generation 0 and a new generation is exactly the
  current one plus one; anything else is told where to resume.

**Restore** (`hydrator.rs`, `csess restore`)

Restore runs on the pod the session should come back on; it pulls the
transcript and the newest checkpoint from the server. From anywhere:

```sh
hc run --on k3s --label herdr-cluster/on=<pod> csess restore <id> --launch
```

`<id>` may be a prefix; the server searches every session the caller may
see, and a prefix matching more than one is refused with the candidates.

1. **Guard and claim:** refuses a session still active or idle on another
   pod (two copies would diverge), and one of another owner (it looks
   missing; see Ownership below). Otherwise the restoring pod claims it
   (`POST /v1/sessions/{id}/claim`): the session moves to it (its owner
   slug does not change), it is the only pod that may write to it from then
   on, and it joins the pod history. The server enforces the guard; `--force`
   moves a live session, and `--reassign-owner` onto another owner's pod,
   only with the operator token.
2. **Working tree** at the session's original path:
   - no repo there: clone `origin`, then check out the checkpoint's branch at
     its `HEAD`;
   - a clean repo there: check out a new branch `csess-restore/<id>` at `HEAD`;
   - a dirty repo there: left exactly as it is.
3. **Uncommitted work:** the diff is applied with `git apply --3way`, and
   untracked files are unpacked without overwriting anything. Whatever can't
   be applied goes to `<repo>/.csess-recovery/<id>.patch`. `--no-git-patch`
   skips this step.
4. **Transcript:** written atomically to
   `<config>/projects/<encoded-cwd>/<id>.jsonl`; an existing one is kept as
   `.bak-<unix-time>`.
5. With `--launch`: `hc run claude --resume <id>` in that `cwd`. Through the
   in-pod `hc` shim, it stays on this pod. The terminal is named after the
   session (its `/rename` title, else its agent name, both read from the
   transcript), else `resume-<id8>`; `--name` overrides.

Restoring the same session twice is a no-op.

**Everything at once:** `csess restore --crashed [--since 12h] [--launch]`
restores every crashed session this pod may restore (its own, and its
owner's), newest first. It is idempotent: a restored session belongs to
this pod and is no longer crashed, so a second run skips it. With
`--launch` it stops when herdr-cluster has no room. In a pod it calls
`terminal.run` on the pod's cluster `hc` socket itself (`HC_SOCKET`, else
`HERDR_HC_SOCKET` inside a terminal, as the `hc` shim does), so it sees the
whole error: `kind` `quota` or `at_capacity`, or `unavailable` with reason
`capacity` (or none), stop it; `unavailable`/`offline` (a gone pod) is only
that session's failure. Without a socket it runs `hc run --json`, which drops
the reason, so any `unavailable` stops it there. When it stops, the session it
had just restored is kept in `<claude config>/csess/pending-launch.json` and the rest
stay crashed. The next `--launch` run starts the waiting ones first, then
goes on. It exits non-zero when it stopped or a session failed.

**A checkpoint is untrusted input.** It was written by whichever pod owned the
session, so before anything runs:

- `head_commit` must be a full hex commit id, `branch` a valid branch name
  (also `git check-ref-format --branch`), and the remote `https://`,
  `ssh://` or `user@host:path`: no local paths, `file:`, `ext::`, nothing
  starting with `-`. The server refuses such checkpoints at upload too.
  Every clone and fetch passes `--` before its arguments and
  `-c protocol.file.allow=never -c protocol.ext.allow=never`.
- The remote must be the one the session's **first** checkpoint recorded
  (the server pins it); otherwise the restore is refused and says why.
- The repo root must hold the session's `cwd`, be a clean absolute path
  below an allowed root (`CSESS_RESTORE_ROOTS`, `:`-separated, default
  `/workspace`; also after resolving symlinks), contain no dot-folder, and
  not be or hold `$HOME` or Claude Code's config dir. Otherwise the working
  tree is skipped (the transcript is still restored) with the reason.
- The untracked-files archive only creates regular files and folders, mode
  0644 or 0755: no symlinks, hard links or devices, nothing under any `.git`,
  never through an existing symlink.
- Decompression is capped: the diff at 200 MB, the untracked archive at
  500 MB (and 200,000 entries), the bundle at 1 GB; downloads at their
  upload caps, the transcript at 1 GB, each folder file at 256 MB.

## Token usage

`csess usage` (`GET /v1/usage?by=repo|model|session&since=<RFC 3339>`) sums
Claude token usage (input, output, cache writes, cache reads) over the
stored transcripts of every session the caller may see: the same sessions
`csess ls` lists, so a pod sees its own and its owner's crashed or archived
ones, and the operator sees all. Subagent sidechains and the subagent
transcripts in a session's folder count too.

The server reads `message.id`, `message.model` and `message.usage` from
assistant lines as chunks arrive. Claude Code writes one line per content
block of a reply, so a reply counts once per `message.id`, also across
sessions (a forked session repeats its parent's replies). `--since` goes by
the reply's own timestamp. Sessions backed up before this existed are read
once from the blob store in the background (and get their names then).

## Retention and compaction

Every 10 minutes, a non-active session's backup chunks are merged into one
object per stream (the transcript, each folder file). Hourly, retention:

| Setting | Default | |
|---|---|---|
| `CSESS_KEEP_CHECKPOINTS` | 20 | newest checkpoints kept per session |
| (always) | | chunks of superseded generations are dropped |
| `CSESS_ARCHIVE_AFTER_DAYS` | 30 | idle/crashed sessions become `archived` (still restorable); 0 never |
| `CSESS_DELETE_ARCHIVED_AFTER_DAYS` | 0 (never) | archived sessions deleted with all their backups |

## Limits

| Setting | Default | |
|---|---|---|
| `CSESS_MAX_SESSIONS_PER_POD` | 500 | non-archived sessions a pod may own; a new one past it: `429` |
| `CSESS_MAX_GENERATION_BYTES` | 1 GiB | a transcript or folder-file generation; a chunk past it: `413` |
| `CSESS_MAX_FILES_PER_SESSION` | 10,000 | folder files per session; a new one past it: `429` |
| `CSESS_MAX_CONCURRENT_REQUESTS` | 64 | requests served at once; more wait up to 30 s, then `503` |
| `CSESS_REQUIRE_OWNER` | false | a worker pod without an owner label gets no other pod's sessions (see Owners) |
| (fixed) | 4 | checkpoint uploads buffered at once |

Transcript and folder-file downloads stream chunk by chunk, and compaction
decompresses each chunk straight into the merged object, so neither holds a
whole stream uncompressed. Still buffered: a checkpoint upload's parts (up to
~86 MB each, hence the 4 slots), a chunk upload (16 MB), the merged object
before it is stored, and the blob a detail view's tail is read from.

## Storage

| `CSESS_STORAGE` | Settings | Use |
|---|---|---|
| `local` (default) | `CSESS_DATA_DIR=/data/sessions` | single node, RWO PVC |
| `s3` | `CSESS_S3_BUCKET`, `AWS_ENDPOINT_URL` | MinIO / R2 / S3, multi-node |

Both go through the `object_store` crate, so there is one code path.

## Server API (port 9499)

| Endpoint | |
|---|---|
| `POST /v1/sessions/handshake` | agent startup: `{session_id → generation, acked_offset}` |
| `POST /v1/sessions/{id}/chunks` | append a compressed byte range + metadata |
| `POST /v1/sessions/{id}/checkpoint` | upload a git checkpoint |
| `GET /v1/sessions` | `?status=crashed&repo=…&q=…&limit=50` |
| `GET /v1/sessions/{id}` | details, checkpoint history, transcript tail |
| `GET /v1/usage` | `?by=repo\|model\|session&since=…`: token usage of the visible sessions |
| `POST /v1/sessions/{id}/claim` | the restoring pod takes the session over (`409` while live elsewhere, or onto another owner's pod without `reassign_owner`) |
| `POST /v1/owners/adopt` | operator only: `{owner_slug, pod_name?}` gives sessions with no owner to that owner |
| `POST /v1/sessions/{id}/restore` | not served: `csess restore` runs on the target pod |

## Authentication

Every `/v1` call carries a bearer token, one of two kinds:

| caller | token | may |
|---|---|---|
| a worker pod | its own projected ServiceAccount token, audience `cluster-sessions`, at `/var/run/secrets/herdr/cluster-sessions/token` (`CLUSTER_SESSIONS_TOKEN_FILE`; re-read on every request, the kubelet rotates it) | act as that pod only |
| the operator | the shared `CLUSTER_SESSIONS_TOKEN` (humans, scripts, via `kubectl port-forward` or `exec` into the control pod) | everything |

**Ownership.** A session is held by the pod that created it (its *pod*),
and moves only when another pod restores it (the claim above). Its *owner*
is the teammate, below; a pod move never changes it. A pod may:

- write (chunks, folder files, checkpoints) only to sessions it holds;
  anything else is `403` (the agent then stops backing that copy up), naming
  the holding pod only if it is of the same owner;
- list and read its own sessions, plus crashed and archived ones **of its
  owner** (which any pod of that owner may restore and claim); others look
  missing (`404`). `csess ls` in a pod shows exactly that. The operator
  token sees, claims and writes everything.

**Owners.** Each teammate's worker pods carry the label
`herdr.dev/owner-slug: <slug>` (from their own StatefulSet). The pod watcher
reads it, and a session records the owner slug of the pod that created it
(`owner_slug` in the catalog and in `GET /v1/sessions`). A pod without the
label, or with it empty, is unowned and its sessions have no owner; an
unowned pod sees only unowned crashed/archived sessions, or none of them with
`CSESS_REQUIRE_OWNER=true` (set it once every worker pod is labelled, so a
pod whose template lost the label is refused rather than shown the history).

A restore moves a session's pod, never its owner. Even the operator can't
move a session onto a pod of another owner (or an unowned one) by mistake:
the claim is `409` unless it says `reassign_owner` (`csess restore
--reassign-owner`), and then the session becomes the target pod's owner's.

Migrating: sessions from before owners existed have none. When the pod
watcher sees a labelled pod, every session that pod holds with no owner
(crashed and archived ones too) becomes its owner's; a write from a labelled
pod does the same. Sessions on pods that are gone stay ownerless (visible to
unowned pods, and to the operator) until the operator hands them over:

```sh
curl -H "Authorization: Bearer $CLUSTER_SESSIONS_TOKEN" -H 'content-type: application/json' \
  -d '{"owner_slug":"<slug>"}' http://<server>:9499/v1/owners/adopt   # add "pod_name" to limit it
```

Detail reads take full session UUIDs.

The server checks a pod token with a `TokenReview`: authenticated, for
audience `cluster-sessions`, as `system:serviceaccount:herdr:herdr-worker`
(`--worker-service-account` / `WORKER_SERVICE_ACCOUNT`), and the pod name in
`user.extra["authentication.kubernetes.io/pod-name"]` must be a worker pod
the pod watcher lists (until its first list: `503`). Verdicts are cached for
60 s by the token's SHA-256. That pod name is the caller: a heartbeat,
handshake or `x-csess-pod` header naming another pod gets `403`.

`--auth k8s|shared` (`AUTH_MODE`) picks the mode: `k8s` by default, `shared`
with `--no-k8s` (every caller is then the operator; tests and local runs).
The server's ServiceAccount needs `create` on
`authentication.k8s.io/tokenreviews` (ClusterRole `herdr-tokenreview`).
The shared token is never put in worker pods.

## CLI (inside a worker pod)

```sh
csess ls [--crashed] [--active] [--repo NAME] [--json]
csess inspect <session-id>          # pods, cwd, git state, offset, last 5 turns
csess snapshot [<session-id>]       # flush now
csess restore <session-id> [--target-pod POD] [--no-git-patch] [--launch [--name NAME]]
              [--force] [--reassign-owner]   # these two: operator token only
csess restore --crashed [--since 12h] [--launch] [--no-git-patch]
csess usage [--since 7d] [--by repo|model|session] [--json]
```

## Layout (planned)

| crate | role |
|---|---|
| `cluster-sessions-proto` | `SessionRecord`, `SessionStatus`, `GitCheckpoint`, chunk and restore types, `cwd` encoder |
| `cluster-sessions-server` | axum API, SQLite catalog, blob store, pod watcher |
| `csess-agent` | `csess-agent daemon` and the `csess` CLI: tailer, git_snap, hydrator |

Build order: proto → server → tailer + git_snap → hydrator, pod watcher, CLI and
a kill-a-pod-then-restore integration test → `deploy/` manifests.

## Claude Code format notes

Checked against current builds (2026-12):

- **`cwd` encoding:** every non-alphanumeric character becomes `-`
  (`/Users/me/.config` → `-Users-me--config`). See
  `cluster_sessions_proto::paths`.
- **No `sessions-index.json`.** Claude Code finds a session from its `.jsonl`
  alone, so the hydrator only writes the transcript and its `<uuid>/` folder.
- **No `~/.claude/todos/`.** Per-session state sits in
  `projects/<encoded-cwd>/<uuid>/`.
- **Metadata lines:** `cwd` and `gitBranch` on user/assistant lines,
  `message.model` on assistant lines, `aiTitle` on `ai-title` lines.

## Open questions

- **Long paths:** whether Claude Code shortens very long encoded names. The
  longest seen is 171 characters, unshortened.
- **Overlap with herdr-cluster.** `cluster.resume` already clones
  `repo_remote` on relocate. Decide which side owns workspace prep, so the two
  don't clone into the same `cwd`.
- **Secrets in transcripts.** Backups hold whatever the sessions saw. The blob
  store needs the same care as the account Secrets.

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```
