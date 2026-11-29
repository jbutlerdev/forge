pub mod agent_registry;
pub mod api;
pub mod bitwarden;
pub mod bus;
/// Herd H6.5: the agent credentials scope (secret slots resolved at
/// tool-execution time; see the module docs for the leak invariants).
pub mod credentials;
pub mod db;
pub mod embedding;
pub mod filewatch;
pub mod harness;
pub mod harness_migration;
pub mod laya;
pub mod logging;
pub mod memory;
pub mod memory_capture;
pub mod observability;
pub mod recording;
pub mod sandbox;
pub mod session_manager;
pub mod tool_executor;
pub mod wake;

pub use agent_registry::AgentRegistry;
pub use api::auth::{AuthError, AuthenticatedUser};
pub use bus::{BusEvent, MessageBus};
pub use db::{
    ApiKey, ApiKeyCreated, ApiKeyResponse, CreateApiKey, CreateMessage, CreateProfile,
    CreateSession, CreateUser, LoginRequest, LoginResponse, Message, Profile, Session,
    UpdateProfile, UpdateUser, User, UserResponse,
};
pub use logging::audit as audit_log;
pub use logging::{log_audit, request_log_middleware, AuditEvent, LogContext};
pub use observability::{Metrics, MetricsSnapshot, ObservabilityState};
pub use sandbox::{SandboxContainer, SandboxError, SandboxManager, SandboxState};
pub use session_manager::{SessionError, SessionManager, SessionState};
pub use tool_executor::{ToolError, ToolExecutor, ToolInput, ToolOutput};

use crate::recording::DbToolRecorder;
use sqlx::postgres::PgPoolOptions;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::broadcast;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

/// Full server startup: tracing init, env parsing, DB pool +
/// migrations, admin bootstrap, background tasks, and the axum
/// listener with graceful shutdown. The binary in `main.rs` is a
/// thin wrapper around this.
pub async fn run() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;
    tracing::info!("Connected to database");

    sqlx::migrate!("./migrations").run(&pool).await?;

    // No default admin ships anymore (migration 009 deleted the
    // seeded admin@forge.local backdoor). Create an admin only when
    // the operator has configured FORGE_ADMIN_EMAIL +
    // FORGE_ADMIN_PASSWORD.
    api::auth::bootstrap_admin(&pool).await;

    let sandbox_manager = Arc::new(SandboxManager::new());
    if let Err(e) = sandbox_manager.init().await {
        tracing::warn!("Sandbox initialization failed: {}", e);
    }

    let agent_registry = Arc::new(AgentRegistry::new());

    let session_manager = Arc::new(SessionManager::new());
    if let Err(e) = session_manager.init().await {
        tracing::warn!("Session manager initialization failed: {}", e);
    }

    let metrics = Arc::new(Metrics::new());

    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);

    let metrics_pool = pool.clone();
    let metrics_metrics = metrics.clone();
    // One shutdown channel, one subscriber: the metrics task exits on
    // the same signal that drains the HTTP server.

    tokio::spawn(async move {
        metrics_task(metrics_metrics, metrics_pool, shutdown_rx).await;
    });

    let recorder = Arc::new(DbToolRecorder::new(pool.clone()));
    let bus = MessageBus::new();

    // Herd H2.0: `AppState::new` attaches the Node-harness handle
    // (`crate::harness::HarnessState::from_env`): disabled + warn log
    // when FORGE_HARNESS_SOCKET is unset or the socket is absent, in
    // which case every session write fails with 503 (the H2.6
    // cutover left no legacy path). The event consumer runs only in
    // enabled mode.
    let state = api::AppState::new(
        pool,
        session_manager,
        sandbox_manager,
        agent_registry,
        metrics.clone(),
        recorder,
        bus,
    );
    let state_arc: Arc<api::AppState> = Arc::new(state.clone());
    if state_arc.harness.is_enabled() {
        crate::harness::spawn_event_consumer(state_arc.clone());
    }

    // Herd H5.2 wake-condition wiring (all OFF unless configured; a
    // misconfig degrades to a warn at config-parse time, never here).
    // The turn-end forwarder is a tokio task (dies with the runtime);
    // the file-watch worker is a std thread the shutdown path joins
    // after the HTTP drain (bounded by its 1 s poll heartbeat).
    let _turnend_forwarder = crate::wake::spawn_turnend_forwarder(state_arc.clone());
    let filewatch_handle = crate::filewatch::spawn_filewatch(state_arc.clone()).await;

    // Assemble the full app: API router + web UI static fallback
    // (if a web dir is resolved) + permissive CORS. Shared with
    // the test harness via `api::build_app` so the assembly isn't
    // duplicated. If no web dir is found, the API is served alone.
    let web_dir = api::resolve_web_dir();
    if let Some(ref d) = web_dir {
        tracing::info!("serving web UI from {:?}", d);
    } else {
        tracing::info!("no web dir found; serving API only (set FORGE_WEB_DIR to enable the UI)");
    }
    let app = api::build_app(state, web_dir);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    tracing::info!("Starting server on {addr}");

    let listener = tokio::net::TcpListener::bind(addr).await?;
    let shutdown_server = shutdown_tx.clone();

    // `with_graceful_shutdown` is what actually stops the HTTP
    // server: without it, ctrl-c (or systemd's SIGTERM) only woke
    // the signal handler above, the cleanup task exited, but
    // `axum::serve` kept serving requests forever and `main` never
    // reached the shutdown sends below. The future completes on
    // ctrl-c AND SIGTERM (systemd `kill -TERM` for unit stops);
    // `shutdown_signal` registers both handlers so a systemd stop
    // drains in-flight requests instead of killing them outright.
    // Herd steward F-001 (2026-10-19): the drain must be BOUNDED —
    // and the bound has to wrap `serve` itself, not just the shutdown
    // future. Long-lived SSE streams (`GET /sessions/:id/events`;
    // ranchd keeps four open permanently, mobile more) never finish
    // on their own, and axum's `serve().await` does not return until
    // every in-flight request has completed — so even after the
    // shutdown future resolved, `serve` hung on the SSE watchers
    // until systemd's TimeoutStopSec (90s default) SIGKILLed the
    // process mid-drain: four 90s outage windows in one hour today,
    // each killing the very streams we were "gracefully" draining
    // (in-flight agent tool calls died with the container: F-008).
    // Fix: race `serve` against a post-signal timer and abandon
    // stragglers when it fires. All SSE clients reconnect and resync
    // via `?since=`, so force-closing after DRAIN_TIMEOUT_SECS is
    // the same end-state as today's SIGKILL, minus the 90s hang and
    // minus killing requests still legitimately draining within 5s.
    //
    // Subscribe BEFORE constructing/polling `serve`: broadcast
    // delivers only to subscribers that existed when the send
    // happened, and the in-server shutdown future sends as soon as
    // a signal is pending at first poll — a late subscribe could
    // miss it and leave us hanging on stragglers after all.
    let mut force_sub = shutdown_tx.subscribe();
    // `.with_graceful_shutdown(..)` yields an IntoFuture (axum 0.7
    // builder), not a Future — wrap in an async block so it can be
    // pinned and polled by the select below (caught by CI on the
    // first attempt of this fix; E0277).
    let serve = async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown_signal().await;
                tracing::info!(
                    timeout_s = DRAIN_TIMEOUT_SECS,
                    "Received shutdown signal; draining HTTP connections"
                );
                let _ = shutdown_server.send(());
            })
            .await
    };
    tokio::pin!(serve);
    let force = async {
        // arm only once the shutdown future has fired, then allow
        // the drain window for ordinary in-flight requests
        let _ = force_sub.recv().await;
        tokio::time::sleep(std::time::Duration::from_secs(DRAIN_TIMEOUT_SECS)).await;
    };
    tokio::pin!(force);
    tokio::select! {
        r = &mut serve => r?,
        () = &mut force => {
            tracing::warn!(
                "drain timeout ({DRAIN_TIMEOUT_SECS}s) reached with connections still open; \
                 exiting despite stragglers (SSE watchers reconnect via ?since=)"
            );
        }
    }

    // One send reaches both subscribers (cleanup + metrics tasks).
    let _ = shutdown_tx.send(());

    // Herd H5.2: stop the file-watch worker thread (the turn-end
    // forwarder is a tokio task — it dies with the runtime teardown).
    if let Some(handle) = filewatch_handle {
        handle.stop();
    }

    tracing::info!("Server shutdown complete");
    Ok(())
}

/// Wait for a shutdown signal: ctrl-c (SIGINT) or SIGTERM (systemd
/// unit stops / `kill -TERM`). `tokio::signal::ctrl_c()` alone only
/// listens for SIGINT — without an explicit SIGTERM handler, systemd
/// stops fell through to the default disposition and killed the
/// process without draining, orphaning in-flight requests (a tool
/// call mid-execution loses its SSE connection; its pi subprocess
/// stays wedged until the next message or the read timeout).
///
/// The two signal futures are built *before* the `tokio::select!`
/// (per the axum docs' recommended shape) so each listener is
/// registered exactly once instead of being re-created on every
/// select iteration.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

async fn metrics_task(
    metrics: Arc<Metrics>,
    db: sqlx::PgPool,
    mut shutdown: broadcast::Receiver<()>,
) {
    tracing::info!("Metrics task started");
    let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));

    loop {
        tokio::select! {
            _ = interval.tick() => {
                if let Ok(count) = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sessions WHERE ended_at IS NULL").fetch_one(&db).await {
                    metrics.set_active_sessions(count as u64);
                }
            }
            _ = shutdown.recv() => break,
        }
    }
}

/// Seconds `run()` waits for in-flight HTTP requests to drain after
/// a shutdown signal before abandoning stragglers (F-001): long-lived
/// SSE watchers never close themselves, and an unbounded drain made
/// every `systemctl restart` cost a full systemd TimeoutStopSec (90s)
/// plus a SIGKILL of live tool-call streams.
const DRAIN_TIMEOUT_SECS: u64 = 5;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    /// The graceful-shutdown future must complete on SIGTERM (the
    /// signal systemd sends on unit stops), not just on ctrl-c.
    /// Previously `with_graceful_shutdown` only awaited
    /// `tokio::signal::ctrl_c()` (SIGINT); a SIGTERM fell through to
    /// the default disposition and killed the process without
    /// draining in-flight requests.
    ///
    /// We poll the future once first so tokio registers the SIGTERM
    /// handler; sending the signal before that would hit the default
    /// disposition and kill the whole test process.
    #[tokio::test]
    async fn shutdown_signal_completes_on_sigterm() {
        let mut signal = std::pin::pin!(crate::shutdown_signal());
        // First poll: creates the `Signal` instances / registers the
        // OS handlers (returns Pending).
        let _ = futures::poll!(&mut signal);

        let pid = std::process::id();
        let status = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status();
        assert!(status.is_ok(), "failed to send SIGTERM to self");

        tokio::time::timeout(Duration::from_secs(5), &mut signal)
            .await
            .expect("shutdown_signal must complete when SIGTERM arrives");
    }
}
