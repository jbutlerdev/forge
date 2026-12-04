//! API surface: `AppState`, shared helpers, the turn-dispatch glue
//! (`dispatch_message`, `execute_tool`), operator/observability
//! routes, auth middleware, and route assembly (`create_router`,
//! `build_app`). The per-resource handlers live in sibling modules:
//! [`profiles`], [`sessions`], [`messages`], [`admin`].

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    routing::{delete, get, patch, post, put},
    Router,
};
use serde::Deserialize;
use sqlx::PgPool;
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

use crate::agent_registry::AgentRegistry;

use crate::bus::MessageBus;
use crate::db::{Message, Profile, Session};
use crate::observability::Metrics;
use crate::recording::ToolRecorder;
use crate::sandbox::SandboxManager;
use crate::session_manager::SessionManager;
use crate::tool_executor::{ToolExecutor, ToolInput};

pub mod admin;
pub mod agents;
pub mod auth;
pub mod bitwarden;
pub mod events;
#[cfg(test)]
mod events_integration;
pub mod memory;
pub mod messages;
pub mod openai;
pub mod profiles;
pub mod ranch_tools;
pub mod research;
pub mod routing;
pub mod sandbox_pkgs;
mod secrets;
pub mod sessions;
pub mod sse;
pub mod steward;
pub mod voice;
pub mod web;
mod weblogin;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub session_manager: Arc<SessionManager>,
    pub sandbox_manager: Arc<SandboxManager>,
    pub agent_registry: Arc<AgentRegistry>,
    pub metrics: Arc<Metrics>,
    /// Records tool call intents (from the harness) and tool results
    /// (from the executor) to durable storage. Held as a trait object
    /// so we can swap the backend (e.g. a different DB or a separate
    /// audit-log table) without touching call sites.
    pub recorder: Arc<dyn ToolRecorder>,
    /// In-process pub/sub for new message rows. The harness and the
    /// tool executor publish to it; the SSE handler at
    /// `GET /sessions/:id/events` subscribes. See
    /// [`crate::bus::MessageBus`] for the design.
    pub bus: MessageBus,
    /// Pending `ranch_*` tool calls awaiting a ranchd worker (see
    /// [`api::ranch_tools`]).
    pub ranch_tools: Arc<ranch_tools::RanchToolQueue>,
    /// Herd H6.5: the web-sign-in one-time-token store (see
    /// [`api::weblogin`]).
    pub web_logins: Arc<weblogin::WebLoginStore>,
    /// Path to pi's `models.json`, used by `GET /v1/models/catalog`
    /// to populate the web UI's model-switcher dropdown. Defaults to
    /// `models_json_path()` (env `PI_MODELS_PATH` / `~/.pi/agent/models.json`);
    /// tests inject a temp file directly to avoid the process-global
    /// env-var race documented in `test_helpers`.
    pub models_path: std::path::PathBuf,
    /// Embedding + reranker config for the semantic message router.
    /// Resolved from env vars at startup (see `EmbeddingConfig::default`).
    /// If the endpoints are unreachable, the router degrades to the
    /// LLM-classification fallback.
    pub embedding_config: crate::embedding::EmbeddingConfig,
    /// Laya System-One decision client config for the router's fast
    /// lane (disabled when `FORGE_LAYA_URL` is unset — the router then
    /// behaves exactly as before). See [`crate::laya`].
    pub laya_config: crate::laya::LayaConfig,
    /// Layer-1 semantic cache for the router: repeat utterances (voice
    /// traffic is relentlessly repetitive) skip every model call on a
    /// hit. Keys fold the routable-session fingerprint so a new/deleted
    /// session cannot be shadowed by a stale decision.
    pub router_cache: std::sync::Arc<tokio::sync::Mutex<crate::laya::DecisionCache>>,
    /// The Node-harness handle (Herd H2.0). Disabled (no sockets,
    /// every harness-backed call → `HarnessError::Unavailable`) when
    /// `FORGE_HARNESS_SOCKET` is unset or the socket is absent — in
    /// which case every session write fails with 503 (the H2.6
    /// cutover left no legacy path). See `crate::harness`.
    pub harness: crate::harness::HarnessState,
    /// Herd H2.6 cutover kill switch (`FORGE_HARNESS_MESSAGES`, read
    /// once at construction from the env; defaults ON — only `=0`
    /// turns it off): when on, new sessions attach to durable harness
    /// conversations at creation and unstamped sessions migrate on
    /// their first write; when off, every session write is a 503.
    /// Tests override it via [`Self::with_harness_messages`] (the env
    /// read at construction would race between parallel tests in one
    /// binary).
    pub harness_messages: bool,
    /// Herd H5.2 wake-condition config (turn-end → mule event wake,
    /// agent-signal push wake, the file-watch worker). Every surface
    /// is OFF unless configured; read once at construction in
    /// [`Self::new`] (production path), injectable via
    /// [`Self::with_wake_config`] in tests (the env read at
    /// construction would race between parallel tests in one binary).
    pub wake: crate::wake::WakeConfig,
}

impl AppState {
    /// Same as [`Self::with_models_path`] with the production harness
    /// handle ([`crate::harness::HarnessState::from_env`]) and default
    /// embedding config.
    pub fn new(
        db: PgPool,
        session_manager: Arc<SessionManager>,
        sandbox_manager: Arc<SandboxManager>,
        agent_registry: Arc<AgentRegistry>,
        metrics: Arc<Metrics>,
        recorder: Arc<dyn ToolRecorder>,
        bus: MessageBus,
    ) -> Self {
        Self::with_models_path(
            db,
            session_manager,
            sandbox_manager,
            agent_registry,
            metrics,
            recorder,
            bus,
            crate::api::openai::models_json_path(),
            crate::embedding::EmbeddingConfig::default(),
            crate::harness::HarnessState::from_env(),
        )
        .with_wake_config(crate::wake::WakeConfig::from_env())
    }

    /// Same as [`AppState::new`] but with an explicit `models.json`
    /// path and harness state. Used by tests to inject a temp file
    /// (avoiding the process-global env-var race documented in
    /// `test_helpers`) and a disabled harness.
    #[allow(clippy::too_many_arguments)]
    pub fn with_models_path(
        db: PgPool,
        session_manager: Arc<SessionManager>,
        sandbox_manager: Arc<SandboxManager>,
        agent_registry: Arc<AgentRegistry>,
        metrics: Arc<Metrics>,
        recorder: Arc<dyn ToolRecorder>,
        bus: MessageBus,
        models_path: std::path::PathBuf,
        embedding_config: crate::embedding::EmbeddingConfig,
        harness: crate::harness::HarnessState,
    ) -> Self {
        Self {
            db,
            session_manager,
            sandbox_manager,
            agent_registry,
            metrics,
            recorder,
            ranch_tools: Arc::new(ranch_tools::RanchToolQueue::new()),
            web_logins: Arc::new(weblogin::WebLoginStore::new()),
            bus,
            models_path,
            embedding_config,
            laya_config: crate::laya::LayaConfig::default(),
            router_cache: std::sync::Arc::new(tokio::sync::Mutex::new(
                crate::laya::DecisionCache::new(std::time::Duration::from_secs(600), 2048),
            )),
            harness,
            harness_messages: crate::harness::harness_messages_enabled(),
            wake: crate::wake::WakeConfig::default(),
        }
    }

    /// Herd H2.6: flip the cutover kill switch (tests; the production
    /// value comes from `FORGE_HARNESS_MESSAGES` in
    /// [`Self::with_models_path`]).
    #[must_use]
    pub fn with_harness_messages(mut self, enabled: bool) -> Self {
        self.harness_messages = enabled;
        self
    }

    /// Herd H4: override the embedding endpoint config (tests inject a
    /// fake `/v1/embeddings` server; production value comes from env in
    /// [`Self::with_models_path`]).
    #[must_use]
    pub fn with_embedding_config(mut self, config: crate::embedding::EmbeddingConfig) -> Self {
        self.embedding_config = config;
        self
    }

    /// Override the laya fast-lane config (tests inject a fake
    /// `/v1/systemone` server; production value comes from env in
    /// [`Self::with_models_path`]).
    #[must_use]
    pub fn with_laya_config(mut self, config: crate::laya::LayaConfig) -> Self {
        self.laya_config = config;
        self
    }

    /// Herd H5.2: override the wake-condition config (tests inject a
    /// fake mule base/key or the file-watch spec; production value
    /// comes from env in [`Self::new`]).
    #[must_use]
    pub fn with_wake_config(mut self, config: crate::wake::WakeConfig) -> Self {
        self.wake = config;
        self
    }
}

pub(crate) fn err_resp(state: &AppState, status: StatusCode, message: &str) -> Response {
    state.metrics.inc_errors(status.as_u16());
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

/// Same as [`err_resp`] but for a **database** error: log the real
/// `sqlx::Error` (with the `ctx` label) before returning the generic
/// client-facing message. The majority of API handlers previously
/// wrote `Err(e) => db_err(&state, INTERNAL_SERVER_ERROR, "Failed
/// to X",
/// to X"e
/// to X")`, binding the error to `_` so it never reached the journal
/// — a prod 500 "Failed to list profiles" gave zero clue why
/// (connection dropped? a bad migration? pool exhausted?). This
/// helper keeps the client-facing message generic (no leaking of DB
/// internals) but makes the real cause visible in the journal so the
/// 500 is debuggable.
pub(crate) fn db_err(state: &AppState, status: StatusCode, ctx: &str, e: sqlx::Error) -> Response {
    tracing::error!(error = %e, ctx = %ctx, "database error surfaced as HTTP response");
    err_resp(state, status, ctx)
}

/// Look up a session's working directory directly from the database.
///
/// [`crate::session_manager::SessionManager`] keeps an in-memory map of
/// session id -> working directory. That map is populated when a
/// session is first created and lost whenever the API restarts. The
/// directory itself is durable (`/forge/sessions/<id>`), so for any
/// well-formed session we can recompute the path here and re-seed the
/// in-memory map so subsequent calls hit the cache.
/// Migration 032: the session id whose sandbox container serves tool
/// execution for `session_id`. Subagent children (`sandbox_inherit`)
/// execute in their parent's sandbox EXACTLY — same rootfs tree, same
/// working-dir bind, same tree lock (so parent/child execs serialize
/// on the nspawn flock rather than EBUSY-collide). Walks up to the
/// first non-inheriting ancestor; cycle-guarded (a pathological
/// parent cycle converges on the repeated id rather than spinning).
pub async fn sandbox_key_for_session(db: &sqlx::PgPool, session_id: Uuid) -> Uuid {
    let mut cur = session_id;
    let mut visited: Vec<Uuid> = vec![cur];
    for _ in 0..10 {
        let row: Option<(Option<Uuid>, bool)> =
            sqlx::query_as("SELECT parent_session_id, sandbox_inherit FROM sessions WHERE id = $1")
                .bind(cur)
                .fetch_optional(db)
                .await
                .ok()
                .flatten();
        match row {
            Some((Some(parent), true)) => {
                if visited.contains(&parent) {
                    tracing::warn!(
                        session_id = %cur, parent = %parent,
                        "sandbox_inherit parent cycle detected; converging"
                    );
                    return parent;
                }
                cur = parent;
                visited.push(parent);
            }
            _ => break,
        }
    }
    cur
}

pub async fn lookup_session_working_dir(state: &AppState, session_id: Uuid) -> Option<String> {
    // Anchored sessions (migration 014) run directly in their
    // `working_dir` column — no `/forge/sessions/<id>` tree exists.
    // Read the column first so anchored sessions resolve even though
    // the session-manager map has no entry for them.
    let anchored: Option<Option<String>> =
        sqlx::query_scalar("SELECT working_dir FROM sessions WHERE id = $1")
            .bind(session_id)
            .fetch_optional(&state.db)
            .await
            .ok()
            .flatten();
    if let Some(Some(dir)) = &anchored {
        let p = std::path::Path::new(dir);
        if p.is_dir() {
            return Some(dir.clone());
        }
        // Self-heal: the working dir is durable state that outlives the
        // machine (backed up/restored with the DB). After a VM
        // recreation the directory may be missing while the session row
        // (and its profile/workspace bindings) still point at it —
        // recreate it instead of 404'ing every turn.
        match std::fs::create_dir_all(p) {
            Ok(()) => {
                tracing::warn!(dir, "anchored session working dir missing; recreated");
                return Some(dir.clone());
            }
            Err(e) => {
                tracing::warn!(dir = %p.display(), %e, "anchored session working dir missing; cannot recreate");
                return None;
            }
        }
    }

    // Sandbox sessions: the directory is always `/forge/sessions/<id>`;
    // we don't need the profile to recompute it. We do still verify the
    // session exists in the DB so a bogus id returns None.
    anchored.as_ref()?;

    let dir = std::path::PathBuf::from("/forge/sessions").join(session_id.to_string());
    if !dir.exists() {
        // Self-heal across machine recreation: the session row is
        // durable (restored with the DB), the directory is not. A
        // missing dir must not 404 every turn for a live session.
        match std::fs::create_dir_all(&dir) {
            Ok(()) => {
                tracing::warn!(dir = %dir.display(), "sandbox session working dir missing; recreated");
            }
            Err(e) => {
                tracing::warn!(dir = %dir.display(), %e, "sandbox session working dir missing; cannot recreate");
                return None;
            }
        }
    }

    // Re-seed the in-memory map so future calls hit the fast path.
    if let Ok(profile_id) =
        sqlx::query_scalar::<_, uuid::Uuid>("SELECT profile_id FROM sessions WHERE id = $1")
            .bind(session_id)
            .fetch_one(&state.db)
            .await
    {
        state
            .session_manager
            .register_existing_session(session_id, profile_id, dir.clone())
            .await;
    }

    Some(dir.to_string_lossy().to_string())
}

/// Insert one assistant message row for the given chunk of
/// model text and publish it on the bus. Returns the inserted
/// row, or `None` if `content` is empty (the function is a
/// no-op in that case, so the harness can flush an empty
/// buffer — e.g. between `text_end` and the next `text_start` —
/// without writing an empty placeholder row).
///
/// Used by the harness event loop to flush text chunks as the
/// model produces them, once on `text_end` / `toolcall_start`
/// (chunk boundary) and once more after `agent_end` (catch any
/// trailing text). Each call produces one assistant row, so a
/// multi-tool turn yields one row per text chunk rather than
/// one big concatenated row at the end of the turn.
pub(crate) async fn insert_and_publish_assistant(
    pool: &PgPool,
    bus: &MessageBus,
    session_id: Uuid,
    content: &str,
) -> Option<Message> {
    if content.is_empty() {
        return None;
    }
    // Single-statement INSERT: `get_next_sequence` is called *inside*
    // the INSERT so the advisory-xact-lock transaction wraps both the
    // sequence allocation and the insert. Splitting them into a
    // `SELECT get_next_sequence` + separate INSERT autocommits each
    // (releasing the lock between), so two concurrent dispatches can
    // harvest the same sequence -> `duplicate key value violates
    // unique constraint "messages_session_id_sequence_key"`.
    let row = match sqlx::query_as::<_, Message>(
        r#"INSERT INTO messages (session_id, sequence, role, content) VALUES ($1, get_next_sequence($1), 'assistant', $2) RETURNING *"#,
    )
    .bind(session_id)
    .bind(content)
    .fetch_one(pool)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(
                session_id = %session_id,
                error = %e,
                "failed to insert assistant message chunk"
            );
            return None;
        }
    };
    bus.publish_message(row.clone());
    Some(row)
}
// ============================================
// Message Routes
// ============================================

/// Herd H5.3 kill-switch predicate: is `session_id` bound to a
/// PAUSED agent (`sessions.agent_id → agents.paused`)?
///
/// Fail-open on a query error (a DB blip must not wedge every write
/// with a bogus 409 — the very next statement in the write path would
/// fail anyway, with the real error). A session with no `agent_id`
/// (legacy / profile-only sessions) is never paused.
pub(crate) async fn session_agent_paused(db: &PgPool, session_id: Uuid) -> bool {
    sqlx::query_scalar(
        "SELECT a.paused FROM sessions s JOIN agents a ON a.id = s.agent_id WHERE s.id = $1",
    )
    .bind(session_id)
    .fetch_optional(db)
    .await
    .ok()
    .flatten()
    .unwrap_or(false)
}

/// Core message-dispatch logic shared by `create_message` and the
/// router. Inserts the user row, publishes it to the bus, ensures the
/// session owns a durable harness conversation (lazily migrating
/// pre-cutover sessions on this first write), and submits the prompt
/// to the harness. Returns the inserted `Message` on success.
///
/// Herd H2.6 (cutover): there is no legacy turn path. An unstamped
/// session is migrated here — `createConversation` + one bulk
/// `importEntries` + the stamp — and any failure is a 503: the user
/// row is already persisted (audit log), and the next write retries
/// (migration and request ids are both idempotent).
/// Migration 032 helper: see the call site in `dispatch_message`.
/// No-op (one indexed SELECT) for rows already bound or agents
/// without a workspace. Never touches anchored rows (host-side by
/// design) and never creates directories the agent did not declare.
pub(crate) async fn ensure_workspace_binding(db: &sqlx::PgPool, session_id: Uuid) {
    let row: Option<(String, Option<String>, bool)> = sqlx::query_as(
        r"SELECT a.workspace_dir, s.working_dir, s.anchored
           FROM sessions s JOIN agents a ON a.id = s.agent_id
          WHERE s.id = $1
            AND a.workspace_dir IS NOT NULL
            AND btrim(a.workspace_dir) <> ''",
    )
    .bind(session_id)
    .fetch_optional(db)
    .await
    .ok()
    .flatten();
    let Some((want, have, anchored)) = row else {
        return;
    };
    let want = want.trim();
    if anchored || have.as_deref() == Some(want) {
        return;
    }
    let path = std::path::Path::new(want);
    if let Err(e) = std::fs::create_dir_all(path) {
        tracing::warn!(
            session_id = %session_id,
            dir = want,
            %e,
            "workspace binding self-heal: cannot create dir; leaving column as-is"
        );
        return;
    }
    if let Err(e) = sqlx::query("UPDATE sessions SET working_dir = $2 WHERE id = $1")
        .bind(session_id)
        .bind(want)
        .execute(db)
        .await
    {
        tracing::warn!(
            session_id = %session_id,
            %e,
            "workspace binding self-heal: UPDATE failed"
        );
    } else {
        tracing::info!(
            session_id = %session_id,
            dir = want,
            previous = ?have,
            "workspace binding converged onto agent.workspace_dir"
        );
    }
}

/// Outcome of a successful [`dispatch_message`]: either the user row
/// was recorded and submitted, or the fire was COALESCED — an
/// identical wake prompt (same `[mule wake <id>]` wake id) is
/// already queued-but-not-yet-answered for the session, so the new
/// duplicate was dropped (F-00x backlog guard; callers answer with a
/// `{"coalesced": true}` success marker).
#[allow(clippy::large_enum_variant)] // Message is the hot arm; boxing the cold Coalesced arm costs an alloc per dispatch check for no gain
pub(crate) enum DispatchOutcome {
    Dispatched(Message),
    Coalesced {
        /// The wake id from the dropped prompt's `[mule wake <id>]`
        /// marker.
        wake_id: String,
    },
    /// 30-min check-in cadence: the wake fire was dropped because the
    /// agent is STILL working from the previous trigger (active
    /// generation or queued backlog, conversation alive). A success
    /// for the caller — the next tick re-checks.
    SkippedBusy {
        /// The wake id from the dropped prompt's `[mule wake <id>]`
        /// marker.
        wake_id: String,
    },
}

/// F-00x: the pending-submission snapshot for a conversation that
/// the coalescing gate needs — the `request_id`s of the harness's
/// queued-but-not-yet-answered submissions (`status IN
/// ('queued','placed')`; settled `done`/`unanswered` rows are
/// excluded, so an answered wake never suppresses a later fire).
///
/// `None` = the check could not run (query failure — fail-OPEN with
/// a warn: a transient durable-table error must not refuse ordinary
/// traffic, only the guard degrades). `Some(vec)` = the pending
/// request ids (rows without a `request_id` still count toward the
/// cap but cannot match a wake id).
pub(crate) async fn pending_submission_request_ids(
    state: &AppState,
    conversation_id: i64,
) -> Option<Vec<String>> {
    let schema = state.harness.durable_schema();
    // The schema identifier is validated at read time
    // (`durable_schema_from_env` → `is_sql_identifier`), the
    // conversation id is a bind param — same interpolation pattern
    // as `sessions.rs::search_session_history`.
    let sql = format!(
        r#"SELECT request_id FROM "{schema}".durable_submissions
             WHERE conversation_id = $1 AND status IN ('queued', 'placed')"#
    );
    match sqlx::query_scalar::<_, Option<String>>(&sql)
        .bind(conversation_id)
        .fetch_all(&state.db)
        .await
    {
        Ok(rows) => Some(rows.into_iter().flatten().collect()),
        Err(e) => {
            tracing::warn!(
                conversation_id,
                error = %e,
                "F-00x wake guard: pending-submission query failed; coalescing check skipped (fail-open)"
            );
            None
        }
    }
}

/// Count of NON-TERMINAL durable tasks for this conversation
/// (pending/running/waiting/completing) — the busy signal for the
/// wake busy-skip. `None` = query failed ⇒ caller FAILS OPEN
/// (dispatches): a degraded busy-check must never block ordinary
/// traffic, only the guard degrades.
pub(crate) async fn active_task_count(state: &AppState, conversation_id: i64) -> Option<i64> {
    let schema = state.harness.durable_schema();
    let sql = format!(
        r#"SELECT count(*) FROM "{schema}".durable_tasks
             WHERE conversation_id = $1
               AND status IN ('pending','running','waiting','completing')"#
    );
    match sqlx::query_scalar::<_, i64>(&sql)
        .bind(conversation_id)
        .fetch_one(&state.db)
        .await
    {
        Ok(n) => Some(n),
        Err(e) => {
            tracing::warn!(
                conversation_id,
                error = %e,
                "wake busy-check: active-task query failed; failing open (dispatch)"
            );
            None
        }
    }
}

/// Newest message row's timestamp for a session — the liveness signal
/// behind the busy-skip TTL (a wedged `running` task with a silent
/// conversation is a zombie, not work). `None` = no rows yet or query
/// failed; `decide_wake_busy` treats both as alive.
pub(crate) async fn last_message_at(
    state: &AppState,
    session_id: Uuid,
) -> Option<chrono::DateTime<chrono::Utc>> {
    sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
        "SELECT max(created_at) FROM messages WHERE session_id = $1",
    )
    .bind(session_id)
    .fetch_one(&state.db)
    .await
    .ok()
    .flatten()
}

pub(crate) async fn dispatch_message(
    state: &AppState,
    session_id: Uuid,
    content: &str,
) -> Result<DispatchOutcome, (StatusCode, String)> {
    // Herd H5.3 kill switch: a paused agent's sessions reject NEW
    // turns before the user row lands and before ANY harness contact
    // — no partial state, no 503/claim/migration side effects. The
    // agent-talk alias (`POST /agents/:id/conversations/:cid/messages`)
    // and the router both flow through here, so the 409 covers every
    // session-write surface. In-flight turns are NOT interrupted; the
    // read surfaces stay open (pause halts new work, not
    // observability).
    if session_agent_paused(&state.db, session_id).await {
        tracing::info!(
            session_id = %session_id,
            "turn rejected: agent paused (H5.3 kill switch)"
        );
        return Err((StatusCode::CONFLICT, "agent paused".to_string()));
    }

    // Migration 032: lazy workspace-binding convergence. An agent
    // with `agents.workspace_dir` must carry that path in the
    // conversation's `working_dir` (exec-time resolution reads the
    // column first). Rows minted before the binding feature — or
    // polluted with the empty string by the 003286d6 blanket write —
    // self-heal here, on every message dispatch, so sticky
    // conversations re-bind without a re-mint.
    ensure_workspace_binding(&state.db, session_id).await;

    // Herd H2.6 kill switch: `FORGE_HARNESS_MESSAGES=0` refuses every
    // write BEFORE the user row lands — no claim, no insert, no
    // migration. The client's prompt is not recorded; the operator
    // flips the switch back on and the client retries. (A socket that
    // is merely UNREACHABLE while the switch is on is different: the
    // row lands and the migration retries on the next write.)
    if !state.harness_messages {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "harness disabled (FORGE_HARNESS_MESSAGES=0); writes are unavailable".to_string(),
        ));
    }

    // F-00x backlog guard: coalesce duplicate wake prompts and cap
    // the pending-submission queue BEFORE the user row lands, so a
    // dropped fire leaves no audit row and no harness contact. An
    // unstamped session has no durable conversation, hence no
    // possible backlog — the gate (and its query) is skipped.
    let wake_id = crate::wake::parse_wake_id(content);
    if let Some(conversation_id) = state
        .harness
        .conversation_for_session(&state.db, session_id)
        .await
    {
        if let Some(pending) = pending_submission_request_ids(state, conversation_id).await {
            // Check-in cadence (2026-10-26): a wake fire whose previous
            // trigger is STILL in flight (active generation or queued
            // backlog, conversation alive) is dropped — at 30-min
            // cadence it adds backlog, not a check-in; the next tick
            // re-checks. Human messages never take this path.
            if let Some(wid) = wake_id {
                if let Some(active) = active_task_count(state, conversation_id).await {
                    let last_msg = last_message_at(state, session_id).await;
                    if crate::wake::decide_wake_busy(
                        Some(wid),
                        active,
                        pending.len(),
                        last_msg,
                        chrono::Utc::now(),
                    ) {
                        tracing::info!(
                            session_id = %session_id,
                            conversation_id,
                            wake_id = %wid,
                            active_tasks = active,
                            pending = pending.len(),
                            "check-in cadence: wake skipped — agent still working from the previous trigger"
                        );
                        return Ok(DispatchOutcome::SkippedBusy {
                            wake_id: wid.to_string(),
                        });
                    }
                }
            }
            match crate::wake::decide_wake_gate(
                wake_id,
                &pending,
                crate::wake::MAX_PENDING_SUBMISSIONS,
            ) {
                crate::wake::WakeGate::Coalesce { wake_id } => {
                    tracing::info!(
                        session_id = %session_id,
                        conversation_id,
                        wake_id = %wake_id,
                        "F-00x: duplicate wake fire coalesced — identical prompt already queued (dropped, not submitted)"
                    );
                    return Ok(DispatchOutcome::Coalesced {
                        wake_id: wake_id.to_string(),
                    });
                }
                crate::wake::WakeGate::RejectFull { pending, cap } => {
                    tracing::warn!(
                        session_id = %session_id,
                        conversation_id,
                        pending,
                        cap,
                        "F-00x: message rejected — pending-submission queue full"
                    );
                    return Err((
                        StatusCode::TOO_MANY_REQUESTS,
                        format!(
                            "session has {pending} pending harness submissions (cap {cap}); message rejected — retry once the agent catches up"
                        ),
                    ));
                }
                crate::wake::WakeGate::Dispatch => {}
            }
        }
    }

    // Claim + INSERT in one transaction (H2.6): the migration claim's
    // atomic UPDATE and the user row's sequence allocation share a
    // transaction so that, on a winning claim, no OTHER dispatch's row
    // can ever be allocated below this one — the import's
    // `sequence < this row` cap then provably imports exactly the
    // pre-write transcript and never a concurrent prompt that its own
    // dispatch will also submit. (The insert still uses the advisory-
    // locked `get_next_sequence` allocator; the claim rides along in
    // the same transaction.)
    let mut tx = match state.db.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            tracing::error!(
                session_id = %session_id,
                error = %e,
                "failed to begin user-message transaction"
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to create message".to_string(),
            ));
        }
    };

    let claim_won: bool = match sqlx::query(
        r#"UPDATE sessions
              SET harness_migrating = TRUE, harness_migration_at = NOW()
            WHERE id = $1
              AND durable_conversation_id IS NULL
              AND (harness_migrating = FALSE
                   OR harness_migration_at < NOW() - INTERVAL '10 minutes')"#,
    )
    .bind(session_id)
    .execute(&mut *tx)
    .await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => {
            tracing::error!(
                session_id = %session_id,
                error = %e,
                "failed to take the migration claim"
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to create message".to_string(),
            ));
        }
    };

    let message: Message = match sqlx::query_as::<_, Message>(
        r#"INSERT INTO messages (session_id, sequence, role, content) VALUES ($1, get_next_sequence($1), 'user', $2) RETURNING *"#,
    )
    .bind(session_id)
    .bind(content)
    .fetch_one(&mut *tx)
    .await
    {
        Ok(m) => m,
        Err(e) => {
            // Roll back: releases the claim too, so a failed write
            // never strands a migration claim.
            let _ = tx.rollback().await;
            // Don't leak the raw driver error to the client; log it
            // server-side instead (same pattern as `db_err`).
            tracing::error!(
                session_id = %session_id,
                error = %e,
                "failed to insert user message"
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to create message".to_string(),
            ))
        }
    };

    if let Err(e) = tx.commit().await {
        tracing::error!(
            session_id = %session_id,
            error = %e,
            "failed to commit user message (claim released)"
        );
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to create message".to_string(),
        ));
    }

    state.bus.publish_message(message.clone());

    // Bump `sessions.last_active` at the moment the user row lands,
    // so idle bookkeeping measures wall time from the user's message.
    crate::db::touch_session(&state.db, &session_id).await;

    // Ensure the session is on the harness. Stamped sessions take the
    // fast path (no harness contact); unstamped ones are migrated in
    // place. `message.sequence` is excluded from the migration import:
    // it is about to be submitted as a normal input, and importing it
    // too would make the model see the prompt twice.
    let conversation_id = if claim_won {
        crate::harness_migration::run_migration_claimed(state, session_id, Some(message.sequence))
            .await
    } else {
        match crate::harness_migration::stamped_conversation(&state.db, session_id).await {
            Some(id) => Ok(id),
            None => crate::harness_migration::wait_for_stamp(state, session_id).await,
        }
    };
    let conversation_id = match conversation_id {
        Ok(id) => id,
        Err(e) => {
            tracing::error!(
                session_id = %session_id,
                error = %e,
                "turn not started: session is not on the harness (user row is already persisted)"
            );
            return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("harness unavailable: {e} (turn was not started; the user message is already recorded)"),
                ));
        }
    };

    // `request_id` is freshly minted per attempt: the harness dedupes
    // exactly-once per (conversation, request_id), so retries after a
    // mid-flight disconnect mint a new id and start a new turn —
    // the user row for the failed attempt is already persisted
    // (audit log), and the 503 below tells the client the turn did
    // NOT start. Wake dispatches carry the wake id as a queryable
    // request-id prefix (F-00x coalescing; the nonce keeps each fire
    // a distinct admission).
    let request_id = match wake_id {
        Some(wake_id) => crate::wake::wake_request_id(wake_id),
        None => Uuid::new_v4().to_string(),
    };
    let draft = serde_json::json!({ "type": "input", "content": content });
    match state
        .harness
        .client()
        .submit(conversation_id, &request_id, &draft)
        .await
    {
        Ok(submission_id) => {
            tracing::info!(
                session_id = %session_id,
                conversation_id,
                request_id = %request_id,
                submission_id,
                "turn submitted to the harness; assistant projection arrives on turn_end"
            );
            Ok(DispatchOutcome::Dispatched(message))
        }
        Err(e) => {
            tracing::error!(
                session_id = %session_id,
                conversation_id,
                request_id = %request_id,
                error = %e,
                "harness submit failed; turn was not started (user row is already persisted)"
            );
            Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!(
                    "harness submit failed (turn was not started; the user message is already recorded — resubmitting mints a fresh request id): {e}"
                ),
            ))
        }
    }
}
// ============================================
// Tool Execution Routes
// ============================================

async fn execute_tool(State(state): State<AppState>, Json(payload): Json<ToolInput>) -> Response {
    state.metrics.inc_requests("POST /tools/execute");
    state.metrics.inc_tool_execution(&payload.tool);

    let session_id = match Uuid::parse_str(&payload.session_id) {
        Ok(id) => id,
        Err(_) => return err_resp(&state, StatusCode::BAD_REQUEST, "Invalid session ID format"),
    };

    // ranch_* tools never run in the sandbox executor — they relay to
    // the ranch daemon that owns the pane registry (see ranch_tools).
    if let Some(resp) =
        ranch_tools::relay_ranch_tool(&state, session_id, &payload.tool, payload.input.clone())
            .await
    {
        return resp;
    }

    // Prefer the in-memory cache populated when the session was first
    // created, but fall back to the canonical working dir on disk so
    // tool calls keep working after an API restart (which would have
    // wiped the in-memory map).
    let working_dir = match state.session_manager.get_session_dir(session_id).await {
        Ok(dir) => dir.to_string_lossy().to_string(),
        Err(_) => match lookup_session_working_dir(&state, session_id).await {
            Some(dir) => dir,
            None => return err_resp(&state, StatusCode::NOT_FOUND, "Session not initialized"),
        },
    };

    let nix_shell: Option<String> = sqlx::query_scalar::<_, Option<String>>(
        "SELECT p.nix_shell FROM sessions s JOIN profiles p ON s.profile_id = p.id WHERE s.id = $1",
    )
    .bind(session_id)
    .fetch_one(&state.db)
    .await
    .ok()
    .flatten();

    let tool_call_id = payload.tool_call_id_str();

    // Look up the session's container. If it has one, the
    // executor will wrap bash calls in a per-session
    // `systemd-nspawn` namespace. If not (e.g. an old session
    // predating the sandbox, or a session that failed to
    // bootstrap), bash falls back to running on the host in
    // `working_dir` — the legacy behavior.
    let sandbox_key = crate::api::sandbox_key_for_session(&state.db, session_id).await;
    let sandbox = if crate::sandbox::sandbox_disabled() {
        None
    } else {
        state
            .sandbox_manager
            .get_container(sandbox_key)
            .await
            .ok()
            .map(|_| state.sandbox_manager.clone())
    };

    let executor = ToolExecutor::new(
        session_id,
        working_dir,
        sandbox.is_some(),
        nix_shell,
        state.recorder.clone(),
        state.bus.clone(),
        sandbox,
    )
    // Herd H6.5: credential slots for this session's agent, resolved
    // at exec time inside the sandboxed bash path.
    .with_db(state.db.clone())
    // Migration 032: subagent children execute in the parent's sandbox.
    .with_sandbox_key(sandbox_key);

    match executor
        .execute(&tool_call_id, &payload.tool, payload.input.clone())
        .await
    {
        Ok(output) => {
            tracing::info!(
                "Tool {} completed: success={}",
                payload.tool,
                output.success
            );
            Json(serde_json::json!({ "success": output.success, "output": output.output, "error": output.error })).into_response()
        }
        Err(e) => {
            tracing::error!("Tool error: {}", e);
            Json(serde_json::json!({ "success": false, "output": serde_json::Value::Null, "error": e.to_string() })).into_response()
        }
    }
}

// ============================================
// Health Check
// ============================================

async fn health() -> &'static str {
    "OK"
}

// ============================================
// Sandbox Routes
// ============================================

async fn list_sandbox_containers(State(state): State<AppState>) -> Response {
    let containers = state.sandbox_manager.list_containers().await;
    let list: Vec<_> = containers.into_iter().map(|c| {
        serde_json::json!({ "name": c.name, "session_id": c.session_id.to_string(), "state": format!("{:?}", c.state), "working_dir": c.working_dir.to_string_lossy(), "pid": c.pid })
    }).collect();
    Json(serde_json::json!({ "containers": list })).into_response()
}

#[derive(Debug, Deserialize)]
struct SessionPath {
    session_id: Uuid,
}

async fn create_sandbox_for_session(
    State(state): State<AppState>,
    Path(params): Path<SessionPath>,
) -> Response {
    let session = match sqlx::query_as::<_, Session>("SELECT * FROM sessions WHERE id = $1")
        .bind(params.session_id)
        .fetch_optional(&state.db)
        .await
    {
        Ok(Some(s)) => s,
        Ok(None) => return err_resp(&state, StatusCode::NOT_FOUND, "Session not found"),
        Err(e) => {
            return db_err(
                &state,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Database error",
                e,
            )
        }
    };
    let profile = match sqlx::query_as::<_, Profile>("SELECT * FROM profiles WHERE id = $1")
        .bind(session.profile_id)
        .fetch_optional(&state.db)
        .await
    {
        Ok(Some(p)) => p,
        Ok(None) => return err_resp(&state, StatusCode::NOT_FOUND, "Profile not found"),
        Err(e) => {
            return db_err(
                &state,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Database error",
                e,
            )
        }
    };
    match state
        .sandbox_manager
        .create_container(params.session_id, &profile)
        .await
    {
        Ok(container) => {
            tracing::info!(
                "Created sandbox container {} for session {}",
                container.name,
                params.session_id
            );
            Json(serde_json::json!({ "container": { "name": container.name, "session_id": container.session_id.to_string(), "working_dir": container.working_dir.to_string_lossy(), "state": format!("{:?}", container.state) } })).into_response()
        }
        Err(e) => err_resp(
            &state,
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("Failed to create sandbox: {}", e),
        ),
    }
}

async fn destroy_sandbox_for_session(
    State(state): State<AppState>,
    Path(params): Path<SessionPath>,
) -> Response {
    match state
        .sandbox_manager
        .destroy_container(params.session_id)
        .await
    {
        Ok(()) => {
            tracing::info!("Destroyed sandbox for session {}", params.session_id);
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => err_resp(
            &state,
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("Failed to destroy sandbox: {}", e),
        ),
    }
}

// ============================================
// Metrics Handlers
// ============================================

async fn get_metrics(State(state): State<AppState>) -> Response {
    let snapshot = state.metrics.snapshot().await;
    let error_rate = if snapshot.requests_total > 0 {
        snapshot.errors_total as f64 / snapshot.requests_total as f64
    } else {
        0.0
    };
    Json(serde_json::json!({
        "metrics": snapshot,
        "error_rate": format!("{:.2}%", error_rate * 100.0),
        "timestamp": chrono::Utc::now().to_rfc3339(),
    }))
    .into_response()
}

async fn get_prometheus_metrics(State(state): State<AppState>) -> Response {
    let snapshot = state.metrics.snapshot().await;
    let mut output = String::new();

    output.push_str("# HELP forge_requests_total Total number of HTTP requests\n");
    output.push_str("# TYPE forge_requests_total counter\n");
    output.push_str(&format!(
        "forge_requests_total {}\n",
        snapshot.requests_total
    ));

    output.push_str("# HELP forge_active_sessions Number of active sessions\n");
    output.push_str("# TYPE forge_active_sessions gauge\n");
    output.push_str(&format!(
        "forge_active_sessions {}\n",
        snapshot.active_sessions
    ));

    output.push_str("# HELP forge_active_agents Number of active pi agents\n");
    output.push_str("# TYPE forge_active_agents gauge\n");
    output.push_str(&format!("forge_active_agents {}\n", snapshot.active_agents));

    // SSE chunks dropped from the live stream because the
    // consumer fell behind. The audit-log row for each
    // affected call also carries a per-call
    // `dropped_sse_chunks` count in its `tool_output`
    // jsonb; this metric is the process-wide total. See
    // `api::sse::execute_bash_streaming` for the
    // rationale and the per-call exposure.
    output.push_str("# HELP forge_sse_chunks_dropped_total SSE chunks dropped because the live consumer fell behind\n");
    output.push_str("# TYPE forge_sse_chunks_dropped_total counter\n");
    output.push_str(&format!(
        "forge_sse_chunks_dropped_total {}\n",
        snapshot.sse_chunks_dropped
    ));

    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    )
        .into_response()
}

// ============================================
// Authentication Middleware
// ============================================

use axum::body::Body;
use axum::http::Request;
use axum::middleware::Next;

/// Bound on the JSON body size the tool-execution tenancy gate buffers
/// to inspect the `session_id` field. Tool inputs (bash commands, file
/// paths, edit patches) are small; anything larger is rejected with
/// 413 before it reaches the handler.
const TOOL_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// Tenancy gate for `POST /tools/execute` and `POST /tools/execute/stream`.
///
/// The pi extension callback authenticates with the process-scoped tool
/// token (in-process, trusted) and stays unscoped. For callers holding a
/// real user API key, the session referenced by the request body must
/// belong to that user (or the caller must be an admin); otherwise the
/// request is rejected with 404 (no existence leak) and no tool runs.
///
/// The request body is fully read here and re-attached, so the handler
/// sees the same payload. Lives in the middleware (rather than the
/// handlers) so the streaming endpoint in `api::sse` — which this
/// workstream does not own — gets the same gate.
///
/// Returns `None` when the request may proceed; `Some(response)` is
/// the rejection the caller should return verbatim.
async fn check_tool_session_ownership(
    state: &AppState,
    user: &crate::api::auth::AuthenticatedUser,
    request: &mut Request<Body>,
) -> Option<Response> {
    let (parts, body) = std::mem::take(request).into_parts();
    let bytes = match axum::body::to_bytes(body, TOOL_BODY_LIMIT).await {
        Ok(b) => b,
        Err(_) => {
            return Some(err_resp(
                state,
                StatusCode::PAYLOAD_TOO_LARGE,
                "Request body too large",
            ))
        }
    };

    let session_id: Option<Uuid> = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .as_ref()
        .and_then(|v| v.get("session_id"))
        .and_then(|s| s.as_str())
        .and_then(|s| Uuid::parse_str(s).ok());

    // Re-attach the buffered body so the handler reads the same payload.
    *request = Request::from_parts(parts, bytes.into());

    // No parseable session_id in the payload: nothing to gate; the
    // handler will reject malformed input itself.
    let session_id = match session_id {
        Some(id) => id,
        None => return None,
    };

    let owner: Option<Option<Uuid>> =
        match sqlx::query_scalar("SELECT user_id FROM sessions WHERE id = $1")
            .bind(session_id)
            .fetch_optional(&state.db)
            .await
        {
            Ok(o) => o,
            Err(e) => {
                tracing::error!(error = %e, "tenancy gate: failed to look up session owner");
                return Some(err_resp(
                    state,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal error",
                ));
            }
        };
    let allowed = match owner {
        None => false,
        Some(owner_id) => crate::api::auth::can_access(user, owner_id),
    };
    if !allowed {
        return Some(err_resp(state, StatusCode::NOT_FOUND, "Session not found"));
    }
    None
}

/// Build the 401 response for a failed/absent credential.
///
/// The OpenAI-compatible surface (`/v1/*`) must return OpenAI's
/// error envelope (`{"error": {"code": "invalid_api_key", ...}}`),
/// or unmodified OpenAI clients can't surface the failure. Every
/// other path gets forge's native `{"error": ...}` shape.
fn unauthorized_response(path: &str) -> Response {
    if path.starts_with("/v1/") {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({
                "error": {
                    "message": "missing or invalid API key",
                    "type": "invalid_request_error",
                    "code": "invalid_api_key",
                }
            })),
        )
            .into_response();
    }
    (
        StatusCode::UNAUTHORIZED,
        Json(serde_json::json!({"error": "Missing or invalid API key"})),
    )
        .into_response()
}

/// Real per-request authentication for every route defined in
/// [`create_router`] (applied in [`build_app`] via
/// `from_fn_with_state` so the middleware can reach the DB and the
/// tool token). Unlike the old presence-only check — which let any
/// `X-API-Key` value (or no header at all on `/tools/execute*`)
/// through — this runs the actual hash + DB lookup
/// (`auth::extract_auth_user`) and only forwards requests carrying
/// a key that exists in `api_keys`, hasn't expired, and belongs to a
/// known user.
///
/// The validated caller is stashed in the request extensions as
/// [`crate::api::auth::AuthenticatedUser`]; the admin endpoints
/// (`/admin/self-update`, `/admin/sandbox-reset`,
/// `/admin/session-replay`) extract it and require `role ==
/// "admin"`.
///
/// Allowlist (no credential required):
///   * `/health`, `/metrics*` — health checks and observability
///     scrape endpoints, typically polled by load balancers /
///     Prometheus.
///   * `/auth/register`, `/auth/login` — you can't authenticate
///     before you have an account or a key.
///   * `/auth/logout` — self-revocation: presenting the key (or
///     nothing, for a stale UI) can only ever delete that key's row.
///
/// `/tools/execute` and `/tools/execute/stream` are **not** in the
/// allowlist anymore. They used to be ("the extension is
/// in-process"), which made them unauthenticated remote code
/// execution for anyone who could reach port 8080. The
/// `forge-tools` extension now authenticates with either a real
/// forge API key (CLI / tests / operators) or the process-scoped
/// tool token the API hands its own pi subprocesses
/// ([`crate::agent_registry::AgentRegistry::tool_auth_token`],
/// exported to pi as `FORGE_API_KEY`).
async fn auth_middleware(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let path = request.uri().path();

    match path {
        "/health"
        | "/metrics"
        | "/metrics/prometheus"
        | "/auth/register"
        | "/auth/login"
        | "/auth/logout"
        // Herd H6.5: the web-sign-in handoff page + token exchange.
        // Deliberately OUTSIDE the API-key middleware: the user's own
        // browser has no forge key, and the ONE-TIME handoff token in
        // the URL/body IS the credential (single-use, 30 min TTL, see
        // `api::weblogin`). Operators keep forge loopback/tunnel-gated
        // (documented in ranch-2 docs/design/agent-builder.md §7).
        | "/auth/browser-handoff" => {
            return next.run(request).await;
        }
        _ => {}
    }

    // Both `X-API-Key` and `Authorization: Bearer <key>` are
    // accepted everywhere (the OpenAI-compatible surface can only
    // send the latter). A request with neither is anonymous → 401.
    let Some(key) = auth::extract_api_key_header(request.headers()) else {
        return unauthorized_response(path);
    };

    // Tool execution accepts either a real api key or the
    // process-scoped tool token forge-api passes to its own pi
    // subprocesses. The token path is in-process and stays unscoped;
    // a real user key additionally has to own the session the call
    // targets (or be an admin) — see `check_tool_session_ownership`.
    // Everything else requires a real, valid, non-expired
    // DB api key.
    let is_tool_exec = path == "/tools/execute" || path == "/tools/execute/stream";
    if is_tool_exec && key == state.agent_registry.tool_auth_token() {
        // Trusted in-process extension (or an operator who knows
        // the token). No DB row backs the token, so there is no
        // AuthenticatedUser to stash — the tool endpoints don't
        // need one, and no tenancy scoping applies. Restricted
        // (demo) keys are real DB keys, so the token path can't
        // be reached with one; the restriction lands in the real-
        // key branch below.
    } else {
        match auth::extract_auth_user(&state.db, request.headers()).await {
            Ok(user) => {
                // Restricted (demo) keys: no tool execution. The
                // demo agent is pure chat — tools would let the
                // public run commands (even sandboxed ones burn
                // host resources and widen the attack surface).
                // The forge-tools extension surfaces the 403 to
                // the model, which treats the tools as unavailable.
                if is_tool_exec && user.restricted {
                    return err_resp(
                        &state,
                        StatusCode::FORBIDDEN,
                        "Restricted key: tool execution is not available",
                    );
                }
                if is_tool_exec {
                    if let Some(resp) =
                        check_tool_session_ownership(&state, &user, &mut request).await
                    {
                        return resp;
                    }
                }
                // Handlers that need the caller's identity (the
                // admin endpoints, the tenancy gates on
                // profiles/sessions/messages) extract it from the
                // request extensions.
                request.extensions_mut().insert(user);
            }
            Err(_) => return unauthorized_response(path),
        }
    }

    next.run(request).await
}

// ============================================
// Routes Aggregation
// ============================================

pub fn create_router() -> Router<AppState> {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(get_metrics))
        .route("/metrics/prometheus", get(get_prometheus_metrics))
        .route("/auth/register", post(auth::register))
        .route("/auth/login", post(auth::login))
        .route("/auth/logout", post(auth::logout))
        // Herd H6.5: web sign-in handoff (token = credential; no API
        // key — see the auth middleware allowlist).
        .route("/auth/browser-handoff", get(weblogin::browser_handoff_page))
        .route(
            "/auth/browser-handoff",
            post(weblogin::browser_handoff_post),
        )
        // Herd H6.5: the named credential slots (secret-store seam).
        .route("/secrets", get(secrets::list_secrets))
        .route("/secrets/:name", put(secrets::upsert_secret))
        .route("/secrets/:name", delete(secrets::remove_secret))
        .route("/api-keys", get(auth::list_api_keys))
        .route("/api-keys", post(auth::create_api_key))
        .route("/api-keys/:id", get(auth::get_api_key))
        .route("/api-keys/:id", delete(auth::delete_api_key))
        .route("/users", get(auth::list_users))
        .route("/users/:id", get(auth::get_user))
        .route("/users/:id", patch(auth::update_user))
        .route("/users/:id", delete(auth::delete_user))
        .route("/profiles", post(profiles::create_profile))
        .route("/profiles", get(profiles::list_profiles))
        .route("/profiles/get", get(profiles::get_profile_by_id))
        .route("/profiles/delete", delete(profiles::delete_profile_by_id))
        .route("/profiles/update", patch(profiles::update_profile_by_id))
        .route("/profiles/:id", get(profiles::get_profile_by_uuid))
        .route("/profiles/:id", delete(profiles::delete_profile_by_uuid))
        // Agent entity (Herd H1.1/H1.2) — see `api/agents.rs`. The
        // `/agents/:id/*` routes are the agent-scoped surfaces (talk
        // to an agent from any surface); `POST /messages` stays the
        // raw-session entrypoint for ranchd's forge worker.
        .route("/agents", post(agents::create_agent))
        .route("/agents", get(agents::list_agents))
        .route("/agents/:id", get(agents::get_agent_by_uuid))
        .route("/agents/:id", patch(agents::update_agent_by_uuid))
        .route("/agents/:id", delete(agents::delete_agent_by_uuid))
        .route("/agents/:id/conversations", get(agents::list_conversations))
        .route(
            "/agents/:id/conversations",
            post(agents::create_conversation),
        )
        .route(
            "/agents/:id/conversations/:cid/messages",
            post(agents::create_agent_message),
        )
        .route("/agents/:id/tasks", get(agents::agent_tasks))
        .route("/agents/:id/pause", post(agents::pause_agent))
        .route("/agents/:id/resume", post(agents::resume_agent))
        // Herd H6.5: the web-login tool round-trip + the
        // web_login_done status probe.
        .route("/sessions/:id/web-login", post(weblogin::session_web_login))
        .route("/sessions/:id/web-login", get(weblogin::web_login_status))
        .route(
            "/agents/:id/research",
            get(research::list_agent_research).post(research::agent_research),
        )
        .route("/agents/:id/active", get(agents::agent_active))
        // Herd H4: agent memory — read routes (search / beliefs /
        // belief+audit), the `memory_remember` tool endpoint
        // (`POST …/memory/beliefs`), and the H4.4 reflection governance
        // surface: the proposals endpoint (writes `pending` beliefs +
        // pushes `memory_review` approval cards) and the direct
        // keep/forget doors. See `api/memory.rs`.
        .route("/agents/:id/memory/search", get(memory::memory_search))
        // Sandbox package governance (2026-10-18): agent-side requests,
        // the mobile Sandbox section's read/decide/reset doors, and the
        // EA escalation. See `api/sandbox_pkgs.rs`.
        // Bitwarden Secrets Manager bridge (2026-10-18): the human-
        // only vault connection + key-name feeds (api/bitwarden.rs).
        .route(
            "/bitwarden",
            axum::routing::put(bitwarden::put_config)
                .delete(bitwarden::delete_config)
                .get(bitwarden::get_config),
        )
        .route("/bitwarden/test", post(bitwarden::test_connection))
        .route("/bitwarden/secrets", get(bitwarden::list_secrets))
        .route(
            "/agents/:id/sandbox/requests",
            post(sandbox_pkgs::request_packages),
        )
        .route(
            "/agents/:id/sandbox/packages",
            get(sandbox_pkgs::list_sandbox_packages),
        )
        .route(
            "/agents/:id/sandbox/reset",
            post(sandbox_pkgs::reset_sandbox),
        )
        .route(
            "/sandbox/requests/:id/decision",
            post(sandbox_pkgs::decide_request),
        )
        .route(
            "/sandbox/requests/:id/escalate",
            post(sandbox_pkgs::escalate_request),
        )
        // Steward support (2026-10-19): log shipper ingest + the
        // steward's read surfaces. All under the API-key middleware;
        // restricted keys are refused in-handler.
        .route("/logs/ingest", post(steward::ingest_logs))
        .route("/logs", get(steward::list_logs))
        .route("/audit/tools", get(steward::audit_tools))
        .route(
            "/agents/:id/memory/beliefs",
            get(memory::list_beliefs).post(memory::remember),
        )
        .route(
            "/agents/:id/memory/beliefs/proposals",
            post(memory::propose_beliefs),
        )
        .route("/agents/:id/memory/beliefs/:bid", get(memory::get_belief))
        .route(
            "/agents/:id/memory/beliefs/:bid/keep",
            post(memory::keep_belief),
        )
        .route(
            "/agents/:id/memory/beliefs/:bid/forget",
            post(memory::forget_belief),
        )
        // H4.5 memory trigger queue: the mule forwarder lane's pull +
        // ACK (`internal/wake/memory_trigger.go`). H4.6 cross-agent
        // signals: the `agent_signal` tool's post door + the
        // `memory_signals` prompt section's pull (implicit consumption
        // in one statement). See `api/memory.rs`.
        .route(
            "/agents/:id/memory/triggers/pending",
            get(memory::pending_triggers),
        )
        .route(
            "/agents/:id/memory/triggers/:tid/consumed",
            post(memory::trigger_consumed),
        )
        // H4.6 cross-agent signals: the `agent_signal` tool's door +
        // the `memory_signals` prompt section's pull (implicit
        // consumption in one statement).
        .route("/agents/:id/memory/signals", post(memory::post_signal))
        .route(
            "/agents/:id/memory/signals/unread",
            get(memory::unread_signals),
        )
        .route("/sessions", post(sessions::create_session))
        .route("/sessions", get(sessions::list_all_sessions))
        .route("/sessions/get", get(sessions::get_session_by_id))
        .route("/sessions/delete", delete(sessions::delete_session_by_id))
        .route(
            "/sessions/:id",
            get(sessions::get_session_by_uuid).patch(sessions::update_session),
        )
        .route("/sessions/:id", delete(sessions::delete_session_by_uuid))
        .route("/sessions/:id/sever", post(sessions::sever_session))
        // Herd H2.3: durable timers on harness-backed sessions
        // (503 on legacy sessions / a disabled harness).
        .route(
            "/sessions/:id/timers",
            post(sessions::create_session_timer).get(sessions::list_session_timers),
        )
        .route(
            "/sessions/:id/timers/:timer_id",
            delete(sessions::delete_session_timer),
        )
        // Herd H5.2: the `schedule_reminder` agent tool's door (a
        // durable timer with a `[reminder]` prompt — the H2.3
        // machinery underneath).
        .route(
            "/sessions/:id/reminders",
            post(sessions::create_session_reminder),
        )
        .route("/sessions/:id/context", get(sessions::get_session_context))
        .route("/sessions/:id/compact", post(sessions::compact_session))
        .route("/sessions/:id/reset", post(sessions::reset_session))
        .route(
            "/sessions/:id/history",
            get(sessions::search_session_history),
        )
        .route(
            "/sessions/:id/documents/:name",
            get(sessions::get_session_document),
        )
        .route(
            "/sessions/:id/documents/:name",
            put(sessions::put_session_document),
        )
        .route("/sessions/:id/interrupt", post(sessions::interrupt_session))
        .route("/messages", get(messages::list_messages_by_session))
        .route("/messages", post(messages::create_message))
        // H2.7: harness-side assistant projection (compaction fallback
        // ⚠ rows); auth-gated like every other route.
        .route(
            "/messages/assistant",
            post(messages::create_assistant_message),
        )
        // Collapsible check-ins (mobile): harness pin_checkin tool
        // expands the current scheduled wake turn's fold.
        .route("/pin_checkin", post(messages::pin_checkin))
        // Message router — universal entrypoint that classifies a
        // message via a routing LLM call and forwards it to the
        // right session (existing or new). See `api/routing.rs`.
        .route("/router/message", post(routing::route_message))
        .route("/router/ask", post(routing::route_ask))
        .route(
            "/router/decision/:id/confirm",
            post(routing::confirm_decision),
        )
        .route("/tools/execute", post(execute_tool))
        .route("/tools/execute/stream", post(sse::stream_tool_execution))
        .route(
            "/ranch-tools/:id/result",
            post(ranch_tools::ranch_tool_result),
        )
        .route("/sessions/:id/notify", post(ranch_tools::session_notify))
        .route(
            "/sessions/:id/policy-ask",
            post(ranch_tools::session_policy_ask),
        )
        .route("/sessions/:id/events", get(events::stream_session_events))
        .route("/sandbox/containers", get(list_sandbox_containers))
        .route(
            "/sandbox/sessions/:session_id",
            post(create_sandbox_for_session),
        )
        .route(
            "/sandbox/sessions/:session_id",
            delete(destroy_sandbox_for_session),
        )
        .route(
            "/admin/self-update",
            post(admin::self_update)
                // The release binary is ~10 MiB; axum's default
                // 2 MiB request-body limit would reject it. The
                // `/admin/self-update` endpoint takes the new
                // binary as its raw request body, so disable the
                // limit on this route only. The auth middleware
                // still gates access.
                .layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route("/admin/sandbox-reset", post(admin::reset_sandbox))
        .route("/admin/session-replay", post(admin::admin_session_replay))
        // OpenAI-compatible surface. `/v1/chat/completions` and
        // `/v1/models` let any OpenAI client (the `openai` SDK,
        // LangChain, Continue, etc.) drive a forge agent without
        // learning forge's native API. Auth is `Authorization:
        // Bearer <forge-api-key>` (the standard OpenAI header);
        // `auth_middleware` accepts either header, and the handlers
        // run the real key validation via `auth::extract_auth_user`.
        // See `api/openai.rs` for the model->profile mapping and
        // the stateless/stateful session semantics.
        .route("/v1/chat/completions", post(openai::chat_completions))
        .route("/v1/models", get(openai::list_models))
        .route("/v1/models/catalog", get(openai::list_model_catalog))
        // OpenAI-compatible STT/TTS proxies. Forward to the voice
        // container (Parakeet :5093 / Kokoro :8766) so a browser
        // that can't reach the LAN still gets voice. See
        // `api/voice.rs`. `GET /v1/audio/voices` reports
        // availability (always 200); the POSTs return 503/502 on
        // disabled/unreachable backends.
        .route("/v1/audio/transcriptions", post(voice::transcribe))
        .route("/v1/audio/speech", post(voice::speech))
        .route("/v1/audio/voices", get(voice::voices))
    // NOTE: the auth middleware is NOT layered here. It needs
    // `AppState` (DB for real key validation + the tool token),
    // which doesn't exist until `build_app` calls `.with_state`.
    // `build_app` applies `from_fn_with_state` around this
    // router before adding the static/SPA fallback, so every
    // API route is authenticated and the web assets stay public.
}

/// Resolve the directory holding the web UI's static assets.
///
/// Order:
/// 1. `FORGE_WEB_DIR` env var (absolute path; operator override).
/// 2. `<repo root>/web` — derived from `CARGO_MANIFEST_DIR`
///    (`crates/forge-api` → `../../web`). This is where the web
///    UI lives in the repo, so a `cargo run` from the source tree
///    serves it with no config.
/// 3. `None` if neither exists — the API still works, it just
///    doesn't serve a UI (e.g. a slim prod deploy, or a test
///    build). `main.rs` skips the static fallback in that case.
///
/// Returns `None` (not an error) so the server can boot without a
/// web dir; the API surface is independent of the UI.
pub fn resolve_web_dir() -> Option<std::path::PathBuf> {
    if let Ok(dir) = std::env::var("FORGE_WEB_DIR") {
        let p = std::path::PathBuf::from(&dir);
        if p.is_dir() {
            return Some(p);
        }
        tracing::warn!("FORGE_WEB_DIR={dir:?} is not a directory; ignoring");
    }
    // CARGO_MANIFEST_DIR = .../forge/crates/forge-api
    if let Ok(manifest) = std::env::var("CARGO_MANIFEST_DIR") {
        let p = std::path::PathBuf::from(manifest).join("../../web");
        if p.is_dir() {
            return Some(p);
        }
    }
    None
}

/// Assemble the full axum app: the API router (all routes + auth
/// middleware), an optional static-file fallback for the web UI,
/// and the permissive CORS layer. `main.rs` and the test harness
/// both call this so the app assembly isn't duplicated.
///
/// `web_dir`: pass `Some(dir)` to serve the UI from **disk** (dev /
/// `FORGE_WEB_DIR` override — live edits, no rebuild); `None` to
/// serve the **compile-time-embedded** UI (`api::web::embedded_spa`)
/// so a deployed `/opt/forge/forge-api` binary is self-contained
/// with no external files or env config. When a disk dir is set,
/// any path not matched by an API route falls through to
/// `ServeDir`, with `index.html` as the SPA fallback so deep links
/// (`/chat/<id>`) resolve client-side.
pub fn build_app(state: AppState, web_dir: Option<std::path::PathBuf>) -> axum::Router {
    // Real, stateful auth middleware: every route defined in
    // `create_router` runs through hash + DB validation (or the
    // tool-execution token check) — not just the presence check the
    // old stateless middleware did. The router is built without
    // state, so the middleware is applied here where the state
    // exists (`from_fn_with_state`). The static/SPA fallback is
    // added AFTER the middleware so web assets stay publicly
    // served.
    let app = create_router()
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ))
        .with_state(state);
    let app = if let Some(dir) = web_dir {
        let index = dir.join("index.html");
        // `.fallback` (not `.not_found_service`) so deep links get
        // `index.html` with HTTP 200 — `not_found_service` would
        // serve the same body but force a 404, which breaks SPA
        // reloads on a deep link (browsers/clients treat 404 as
        // "gone", and some routers refuse to render).
        let serve = tower_http::services::ServeDir::new(dir)
            .fallback(tower_http::services::ServeFile::new(index));
        // Per-request handler so we can attach the same headers the
        // embedded UI gets: `index.html` (the only HTML response
        // here) gets `no-store` + the app CSP; other static assets
        // get a short cache TTL.
        let handler = move |req: axum::extract::Request| {
            let serve = serve.clone();
            async move {
                let mut resp = serve
                    .oneshot(req)
                    .await
                    .expect("static file service failed");
                let is_html = resp
                    .headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .is_some_and(|v| v.to_str().unwrap_or("").starts_with("text/html"));
                let cache = if is_html {
                    axum::http::header::HeaderValue::from_static("no-store")
                } else {
                    axum::http::header::HeaderValue::from_static("public, max-age=600")
                };
                resp.headers_mut()
                    .insert(axum::http::header::CACHE_CONTROL, cache);
                if is_html {
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_SECURITY_POLICY,
                        axum::http::header::HeaderValue::from_static(web::INDEX_CSP),
                    );
                }
                resp
            }
        };
        app.fallback(get(handler))
    } else {
        // Deployed binary: serve the compile-time-embedded UI so
        // the host needs no `FORGE_WEB_DIR` / external `web/` dir.
        // `embedded_spa` serves any of the 7 known assets and falls
        // back to `index.html` (200) for deep links.
        app.fallback(web::embedded_spa)
    };
    app.layer(tower_http::cors::CorsLayer::permissive())
}
