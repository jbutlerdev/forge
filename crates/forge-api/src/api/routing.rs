//! Message router — a "universal entrypoint" that classifies an
//! incoming message and forwards it to the right conversation.
//!
//! The router is its own forge profile (`name = "message-router"`).
//! It specifies the provider + model used for the **classification
//! LLM call** — a single, fast completion that decides whether the
//! message belongs to an existing session or should start a new one
//! in one of the other profiles. The router profile does not run pi
//! and does not need a working directory or tools; it only makes
//! one HTTP call to the LLM and then dispatches the message via the
//! normal [`crate::api::dispatch_message`] path.
//!
//! ## Endpoint
//!
//! `POST /router/message` — `{ content: String }` →
//! `{ session_id, profile_id, routed_to: "existing"|"new", reason }`.
//!
//! The message is dispatched fire-and-forget (the agent turn runs in
//! a background task, same as `POST /messages`). The client opens
//! the SSE stream for the returned `session_id` to see the response.
//!
//! ## Provider config resolution
//!
//! The LLM call needs a base URL + API key + API format. These come
//! from (in order of precedence):
//! 1. The router profile's own `base_url` / `api_key` (if set).
//! 2. pi's `models.json` (the `providers.<name>` entry, which has
//!    `baseUrl`, `apiKey`, and `api` — either `openai-completions`
//!    or `anthropic-messages`).
//!
//! If neither source has a base URL, the router returns 400.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use uuid::Uuid;

use crate::api::auth::{can_access, extract_auth_user, AuthenticatedUser};
use crate::api::AppState;
use crate::db::{Profile, Session};

/// The conventional name of the router profile. The endpoint looks
/// up the profile by this name.
pub const ROUTER_PROFILE_NAME: &str = "message-router";

// ============================================
// Request / response types
// ============================================

#[derive(Debug, Deserialize)]
pub struct RouterRequest {
    pub content: String,
}

#[derive(Debug, Serialize)]
pub struct RouterResponse {
    pub session_id: Uuid,
    pub profile_id: Uuid,
    pub profile_name: String,
    /// "existing" if routed to an existing session, "new" if a fresh
    /// session was created.
    pub routed_to: &'static str,
    pub reason: String,
    /// Which lane committed this decision: cache | laya_session |
    /// laya_profile | semantic | llm. Lets consumers (the voice TTS
    /// receipt, dashboards) show and audit *how* the message landed.
    pub lane: &'static str,
    /// The `routing_decisions` row id, for
    /// `POST /router/decision/:id/confirm` (the fit-corpus loop).
    pub decision_id: Option<Uuid>,
}

// ============================================
// Provider config (full, with secrets — never serialized to clients)
// ============================================

/// Full provider config from `models.json`, including secrets.
/// Used internally to make the routing LLM call. Unlike the catalog
/// endpoint (which strips `apiKey`/`baseUrl`), this needs them.
#[derive(Debug, Clone)]
pub(crate) struct ProviderConfig {
    pub(crate) base_url: String,
    pub(crate) api_key: String,
    /// The API format: `"openai-completions"` or `"anthropic-messages"`.
    pub(crate) api_format: String,
}

/// Read the full provider config from `models.json` for a given
/// provider name. Returns `None` if the provider isn't listed or
/// the file is missing/unreadable.
pub(crate) fn read_provider_config(
    models_path: &PathBuf,
    provider: &str,
) -> Option<ProviderConfig> {
    let contents = std::fs::read_to_string(models_path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&contents).ok()?;
    let cfg = v.get("providers")?.get(provider)?;
    let base_url = cfg.get("baseUrl")?.as_str()?.to_string();
    let api_key = cfg
        .get("apiKey")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string();
    let api_format = cfg
        .get("api")
        .and_then(|x| x.as_str())
        .unwrap_or("openai-completions")
        .to_string();
    Some(ProviderConfig {
        base_url,
        api_key,
        api_format,
    })
}

// ============================================
// Truncation helper
// ============================================

/// Truncate a string to at most `max_chars` characters without
/// panicking on a UTF-8 char boundary. Byte-slicing
/// `&s[..s.len().min(n)]` aborts (task panic / 500) when the cut
/// lands in the middle of a multi-byte char, e.g. an LLM response or
/// user message containing `é`/emoji crossing the boundary.
fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

// ============================================
// Routing decision
// ============================================

#[derive(Debug, Deserialize)]
struct RoutingDecision {
    /// `"session"` or `"profile"`.
    target_type: String,
    /// The UUID of the target session or profile.
    target_id: Uuid,
    /// A brief human-readable explanation of the routing choice.
    #[serde(default)]
    reason: String,
}

// ============================================
// Session summary (for the routing prompt + semantic search)
// ============================================

/// A lightweight summary of a session for the routing prompt.
/// Fetched with a single joined query to avoid N+1.
#[derive(Debug, sqlx::FromRow)]
struct SessionSummary {
    id: Uuid,
    title: Option<String>,
    profile_name: String,
    last_message: Option<String>,
}

/// A session's embedding + summary, loaded from `session_embeddings`
/// for semantic routing.
#[derive(Debug, sqlx::FromRow)]
struct SessionEmbeddingRow {
    session_id: Uuid,
    embedding: Vec<f32>,
    summary: String,
}

/// A candidate session for routing, with its cosine similarity score.
struct RoutingCandidate {
    session_id: Uuid,
    summary: String,
    score: f32,
}

// ============================================
// Handler
// ============================================

/// `POST /router/message` — classify and forward.
///
/// Tenancy: the caller's `user_id` is stamped on sessions the router
/// creates, and the caller may only be routed to sessions / profiles
/// they can access (owner-or-admin, [`can_access`]). The session list
/// embedded in the routing LLM prompt is likewise restricted to the
/// caller's accessible sessions so foreign conversation content never
/// reaches the LLM.
pub async fn route_message(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<RouterRequest>,
) -> Response {
    let user: AuthenticatedUser = match extract_auth_user(&state.db, &headers).await {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!("router: auth failed: {e}");
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"error": "Unauthorized"})),
            )
                .into_response();
        }
    };
    state.metrics.inc_requests("POST /router/message");

    if payload.content.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "content is required"})),
        )
            .into_response();
    }

    // 1. Find the router profile by name.
    let router_profile = match sqlx::query_as::<_, Profile>(
        "SELECT * FROM profiles WHERE name = $1 LIMIT 1",
    )
    .bind(ROUTER_PROFILE_NAME)
    .fetch_optional(&state.db)
    .await
    {
        Ok(Some(p)) => p,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({
                    "error": format!(
                        "Router profile '{}' not found. Create a profile named '{}' to use the universal entrypoint.",
                        ROUTER_PROFILE_NAME, ROUTER_PROFILE_NAME
                    )
                })),
            )
                .into_response()
        }
        Err(e) => {
            tracing::error!("router: failed to look up router profile: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Database error"})),
            )
                .into_response()
        }
    };

    // 2. Resolve the provider config for the LLM call.
    // Prefer the router profile's own base_url/api_key; fall back
    // to models.json.
    let provider_config = {
        let base_url = router_profile.base_url.as_deref().filter(|s| !s.is_empty());
        let api_key = router_profile.api_key.as_deref().filter(|s| !s.is_empty());
        match base_url {
            Some(url) => ProviderConfig {
                base_url: url.to_string(),
                api_key: api_key.unwrap_or("").to_string(),
                // If the profile overrides the base URL, assume
                // OpenAI format (the most common). The `api` field
                // is only in models.json.
                api_format: "openai-completions".to_string(),
            },
            None => match read_provider_config(&state.models_path, &router_profile.provider) {
                Some(cfg) => cfg,
                None => {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "error": format!(
                                "No base URL for provider '{}'. Set base_url on the router profile or add it to models.json.",
                                router_profile.provider
                            )
                        })),
                    )
                        .into_response()
                }
            },
        }
    };

    // 3. Fetch all profiles (excluding the router) and recent sessions.
    // No artificial limit — the context window is large enough (48k
    // max_tokens) to include everything. A future filter for
    // conversations can narrow this further.
    let profiles: Vec<Profile> = match sqlx::query_as::<_, Profile>(
        "SELECT * FROM profiles WHERE name != $1 ORDER BY created_at DESC",
    )
    .bind(ROUTER_PROFILE_NAME)
    .fetch_all(&state.db)
    .await
    {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("router: failed to fetch profiles: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Database error"})),
            )
                .into_response();
        }
    };

    // Tenant scope: every lane below (semantic recall, LLM classifier,
    // laya pick, dispatch) must only see profiles the caller can access.
    // Previously only the laya fast lane applied `accessible_profiles`,
    // which leaked cross-user profiles through the classifier lane and
    // made the fast lane's own filter fail silently as a fallthrough
    // (pve-alc CT 151 (forge), 2026-11-30).
    let profiles: Vec<Profile> = profiles
        .into_iter()
        .filter(|p| can_access(&user, p.user_id))
        .collect();

    if profiles.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "No non-router profiles exist. Create at least one profile for the router to target."
            })),
        )
            .into_response();
    }

    // 3a-0. laya fast lane: open System-One decisions (single forward
    // pass, calibrated probabilities, abstain) replace the Qwen3
    // reranker and the LLM classifier whenever the layad endpoint is
    // configured (FORGE_LAYA_URL, see `crate::laya`). Every step
    // degrades to the pre-laya lanes on abstention or error, so this
    // block can only speed routing up, never block it.
    //
    // The cache key folds the caller's identity in (the cache is
    // process-global — one user's utterance must never resolve to
    // another user's session) AND a fingerprint of the routable
    // session set (a new/deleted session changes the right answer;
    // a stale hit must not keep routing to a dead session).
    if crate::laya::enabled(&state.laya_config) {
        tracing::info!(
            "router: laya fast lane active (url={})",
            state.laya_config.url.trim_end_matches('/')
        );
        let fingerprint = session_set_fingerprint(&state.db).await;
        let cache_key = crate::laya::cache_key(
            &format!("{}\u{1}{}", user.user_id, payload.content),
            &fingerprint,
        );

        // Layer-1 semantic cache: a repeat utterance costs zero
        // model calls.
        if let Some(hit) = state.router_cache.lock().await.get(&cache_key) {
            if let Err((status, msg)) =
                crate::api::dispatch_message(&state, hit.session_id, &payload.content).await
            {
                return (status, Json(serde_json::json!({"error": msg}))).into_response();
            }
            tracing::info!("router: cache hit -> session {}", hit.session_id);
            let decision_id = record_decision(
                &state,
                &user,
                &payload.content,
                DecisionDraft {
                    lane: "cache",
                    session_id: Some(hit.session_id),
                    profile_id: Some(hit.profile_id),
                    confidence: Some(hit.confidence),
                    reason: &hit.reason,
                },
            )
            .await;
            let pname = profile_name_of(&state.db, hit.profile_id).await;
            return Json(RouterResponse {
                session_id: hit.session_id,
                profile_id: hit.profile_id,
                profile_name: pname,
                routed_to: "existing",
                reason: hit.reason,
                lane: "cache",
                decision_id,
            })
            .into_response();
        }

        // Fast lane A — session continuation. Embedding recall
        // (cosine top-K) still supplies the candidates: laya is a
        // decision model, not a retriever. Its batched `noul` answers
        // replace the reranker's LLM-as-judge verdicts with one
        // calibrated forward pass over all candidates.
        if let Some(candidates) = recall_candidates(&state, &payload.content, 5).await {
            let pairs: Vec<(Uuid, String)> = candidates
                .iter()
                .map(|c| (c.session_id, c.summary.clone()))
                .collect();
            if let Some((matched, prob)) =
                crate::laya::session_match(&state.laya_config, &payload.content, &pairs).await
            {
                // Same tenancy check as the semantic lane (legacy
                // NULL-owned and foreign sessions are not routable).
                let s: Option<(Uuid, Uuid, Option<Uuid>)> =
                    sqlx::query_as("SELECT id, profile_id, user_id FROM sessions WHERE id = $1")
                        .bind(matched)
                        .fetch_optional(&state.db)
                        .await
                        .ok()
                        .flatten();
                if let Some((sid, pid, _owner)) =
                    s.filter(|(_, _, owner)| can_access(&user, *owner))
                {
                    if let Err((status, msg)) =
                        crate::api::dispatch_message(&state, sid, &payload.content).await
                    {
                        return (status, Json(serde_json::json!({"error": msg}))).into_response();
                    }
                    let reason = format!("laya session match (p={prob:.3})");
                    let decision_id = record_decision(
                        &state,
                        &user,
                        &payload.content,
                        DecisionDraft {
                            lane: "laya_session",
                            session_id: Some(sid),
                            profile_id: Some(pid),
                            confidence: Some(prob),
                            reason: &reason,
                        },
                    )
                    .await;
                    state.router_cache.lock().await.insert(
                        cache_key.clone(),
                        crate::laya::CachedDecision {
                            session_id: sid,
                            profile_id: pid,
                            lane: "laya_session",
                            confidence: prob,
                            reason: reason.clone(),
                        },
                    );
                    tracing::info!(
                        "router: laya fast lane -> existing session {sid} (p={prob:.3})"
                    );
                    let pname = profile_name_of(&state.db, pid).await;
                    return Json(RouterResponse {
                        session_id: sid,
                        profile_id: pid,
                        profile_name: pname,
                        routed_to: "existing",
                        reason,
                        lane: "laya_session",
                        decision_id,
                    })
                    .into_response();
                }
            }
        }

        // Fast lane B — project/profile pick for a new conversation.
        // One `choice` question over the caller-accessible profiles
        // plus an explicit `other` option; `other`, abstention, or a
        // sub-threshold answer all fall through to LLM classification.
        let pickable: Vec<(String, String, Option<String>)> = accessible_profiles(&user, &profiles)
            .iter()
            .enumerate()
            .map(|(i, p)| (format!("p{i}"), p.name.clone(), p.description.clone()))
            .collect();
        tracing::info!("router: laya project-pick over {} profiles", pickable.len());
        if let Some((key, prob)) =
            crate::laya::profile_pick(&state.laya_config, &payload.content, &pickable).await
        {
            if let Some(idx) = key.strip_prefix('p').and_then(|s| s.parse::<usize>().ok()) {
                if let Some(profile) = accessible_profiles(&user, &profiles).get(idx) {
                    match create_new_session(&state, user.user_id, &profile.id, &profile.name).await
                    {
                        Ok(sid) => {
                            if let Err((status, msg)) =
                                crate::api::dispatch_message(&state, sid, &payload.content).await
                            {
                                return (status, Json(serde_json::json!({"error": msg})))
                                    .into_response();
                            }
                            let reason =
                                format!("laya project pick: {} (p={prob:.3})", profile.name);
                            let decision_id = record_decision(
                                &state,
                                &user,
                                &payload.content,
                                DecisionDraft {
                                    lane: "laya_profile",
                                    session_id: Some(sid),
                                    profile_id: Some(profile.id),
                                    confidence: Some(prob),
                                    reason: &reason,
                                },
                            )
                            .await;
                            state.router_cache.lock().await.insert(
                                cache_key,
                                crate::laya::CachedDecision {
                                    session_id: sid,
                                    profile_id: profile.id,
                                    lane: "laya_profile",
                                    confidence: prob,
                                    reason: reason.clone(),
                                },
                            );
                            tracing::info!(
                                "router: laya fast lane -> new session {sid} on profile {} (p={prob:.3})",
                                profile.name
                            );
                            return Json(RouterResponse {
                                session_id: sid,
                                profile_id: profile.id,
                                profile_name: profile.name.clone(),
                                routed_to: "new",
                                reason,
                                lane: "laya_profile",
                                decision_id,
                            })
                            .into_response();
                        }
                        Err(msg) => return session_create_err(msg),
                    }
                }
            }
        }
    }

    // 3a. Try semantic routing first: embed the message, cosine-retrieve
    // the top-5 sessions from session_embeddings, rerank with
    // Qwen3-Reranker-4B. If a match is found, route there directly —
    // no LLM classification needed. Falls back to LLM classification
    // if there are no embeddings, the embedding endpoint is down, or
    // no candidate scores "yes".
    if let Some(candidate) = semantic_route(&state, &payload.content, 5).await {
        // Verify the session exists, the caller may access it, and
        // get its profile. Legacy (`user_id IS NULL`) and foreign
        // sessions are not routable for non-admins — fall through to
        // LLM classification (which only sees the caller's sessions).
        let s: Option<(Uuid, Uuid, Option<Uuid>)> =
            sqlx::query_as("SELECT id, profile_id, user_id FROM sessions WHERE id = $1")
                .bind(candidate.session_id)
                .fetch_optional(&state.db)
                .await
                .ok()
                .flatten();
        if let Some((sid, pid, _owner)) = s.filter(|(_, _, owner)| can_access(&user, *owner)) {
            let pname = sqlx::query_scalar::<_, String>("SELECT name FROM profiles WHERE id = $1")
                .bind(pid)
                .fetch_one(&state.db)
                .await
                .unwrap_or_else(|_| "unknown".to_string());
            // Dispatch the message to the matched session.
            if let Err((status, msg)) =
                crate::api::dispatch_message(&state, sid, &payload.content).await
            {
                return (status, Json(serde_json::json!({"error": msg}))).into_response();
            }
            let reason = format!(
                "Semantic match (cosine {:.3}): {}",
                candidate.score, candidate.summary
            );
            let decision_id = record_decision(
                &state,
                &user,
                &payload.content,
                DecisionDraft {
                    lane: "semantic",
                    session_id: Some(sid),
                    profile_id: Some(pid),
                    confidence: Some(candidate.score as f64),
                    reason: &reason,
                },
            )
            .await;
            return Json(RouterResponse {
                session_id: sid,
                profile_id: pid,
                profile_name: pname,
                routed_to: "existing",
                reason,
                lane: "semantic",
                decision_id,
            })
            .into_response();
        }
        // Session was deleted since the embedding was stored, or the
        // caller can't access it — fall through to LLM classification.
        tracing::warn!(
            "router: semantic match {} not routable (missing or inaccessible), falling back to LLM",
            candidate.session_id
        );
    }

    // 3b. Semantic routing didn't find a match — fall back to LLM
    // classification. Fetch sessions for the LLM prompt (it picks a
    // profile for a new conversation, or an existing session we
    // missed). No artificial limit — the context window (48k
    // max_tokens) can handle all of them. The prompt embeds each
    // session's last user message, so it must only contain sessions
    // the caller may access (owner-or-admin; legacy NULL-owned
    // sessions are admin-only, so `user_id = $2` excludes them for
    // non-admins). Admins see every session.
    let sessions: Vec<SessionSummary> = if user.role == "admin" {
        match sqlx::query_as::<_, SessionSummary>(
            r#"SELECT s.id, s.title, p.name AS profile_name,
                  (SELECT content FROM messages m
                   WHERE m.session_id = s.id AND m.role = 'user'
                   ORDER BY m.sequence DESC LIMIT 1) AS last_message
               FROM sessions s
               JOIN profiles p ON s.profile_id = p.id
               WHERE p.name != $1
               ORDER BY s.last_active DESC"#,
        )
        .bind(ROUTER_PROFILE_NAME)
        .fetch_all(&state.db)
        .await
        {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("router: failed to fetch sessions: {}", e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "Database error"})),
                )
                    .into_response();
            }
        }
    } else {
        match sqlx::query_as::<_, SessionSummary>(
            r#"SELECT s.id, s.title, p.name AS profile_name,
                  (SELECT content FROM messages m
                   WHERE m.session_id = s.id AND m.role = 'user'
                   ORDER BY m.sequence DESC LIMIT 1) AS last_message
               FROM sessions s
               JOIN profiles p ON s.profile_id = p.id
               WHERE p.name != $1 AND s.user_id = $2
               ORDER BY s.last_active DESC"#,
        )
        .bind(ROUTER_PROFILE_NAME)
        .bind(user.user_id)
        .fetch_all(&state.db)
        .await
        {
            Ok(s) => s,
            Err(e) => {
                tracing::error!("router: failed to fetch sessions: {}", e);
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "Database error"})),
                )
                    .into_response();
            }
        }
    };

    // 4. Build the routing prompt and make the LLM call.
    let prompt = build_routing_prompt(&profiles, &sessions, &payload.content);
    let response_text = match make_llm_call(
        &provider_config,
        &router_profile.model,
        &prompt.system,
        &prompt.user,
    )
    .await
    {
        Ok(text) => text,
        Err(e) => {
            tracing::error!("router: LLM call failed: {}", e);
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": format!("Routing LLM call failed: {}", e)})),
            )
                .into_response();
        }
    };

    // 5. Parse the routing decision.
    let decision = match parse_routing_decision(&response_text) {
        Some(d) => d,
        None => {
            tracing::warn!(
                "router: could not parse routing decision from LLM response: {}",
                &truncate_chars(&response_text, 500)
            );
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": "Could not parse routing decision from LLM. Try again.",
                    "raw_response": response_text,
                })),
            )
                .into_response();
        }
    };

    // 6. Execute the routing decision: create or reuse a session.
    // Tenancy: the caller may only be routed to a session / profile
    // they can access (owner-or-admin). An invalid or inaccessible
    // LLM pick falls back to a new session on the first accessible
    // profile (legacy NULL-owned rows are admin-only, so a
    // non-admin whose prompt had no accessible profiles gets a 404
    // rather than an admin-owned session).
    let (session_id, profile_id, profile_name, routed_to) = match decision.target_type.as_str() {
        "session" => {
            // Verify the session exists, the caller may access it, and
            // get its profile.
            let s: Option<(Uuid, Uuid, Option<Uuid>)> =
                sqlx::query_as("SELECT id, profile_id, user_id FROM sessions WHERE id = $1")
                    .bind(decision.target_id)
                    .fetch_optional(&state.db)
                    .await
                    .ok()
                    .flatten();
            match s {
                Some((sid, pid, owner)) if can_access(&user, owner) => {
                    let pname =
                        sqlx::query_scalar::<_, String>("SELECT name FROM profiles WHERE id = $1")
                            .bind(pid)
                            .fetch_one(&state.db)
                            .await
                            .unwrap_or_else(|_| "unknown".to_string());
                    (sid, pid, pname, "existing")
                }
                _ => {
                    // The LLM picked a session that doesn't exist or
                    // the caller can't access (foreign / legacy). Fall
                    // back to creating a new session on the first
                    // accessible profile.
                    tracing::warn!(
                        "router: LLM picked non-existent or inaccessible session {}, falling back to new session",
                        decision.target_id
                    );
                    match fallback_new_session(&state, &user, &profiles).await {
                        Some((sid, pid, pname)) => (sid, pid, pname, "new"),
                        None => return no_accessible_profile_err(),
                    }
                }
            }
        }
        "profile" => {
            // Verify the profile exists AND the caller may use it,
            // then create a new session.
            let p = profiles.iter().find(|p| p.id == decision.target_id);
            match p {
                Some(profile) if can_access(&user, profile.user_id) => {
                    match create_new_session(&state, user.user_id, &profile.id, &profile.name).await
                    {
                        Ok(sid) => (sid, profile.id, profile.name.clone(), "new"),
                        Err(msg) => return session_create_err(msg),
                    }
                }
                _ => {
                    // The LLM picked a profile that doesn't exist or
                    // the caller can't use. Fall back to the first
                    // accessible profile.
                    tracing::warn!(
                        "router: LLM picked non-existent or inaccessible profile {}, falling back to first accessible profile",
                        decision.target_id
                    );
                    match fallback_new_session(&state, &user, &profiles).await {
                        Some((sid, pid, pname)) => (sid, pid, pname, "new"),
                        None => return no_accessible_profile_err(),
                    }
                }
            }
        }
        other => {
            tracing::warn!("router: LLM returned unknown target_type '{}'", other);
            // Fall back to a new session on the first accessible
            // profile.
            match fallback_new_session(&state, &user, &profiles).await {
                Some((sid, pid, pname)) => (sid, pid, pname, "new"),
                None => return no_accessible_profile_err(),
            }
        }
    };

    // 7. Dispatch the message to the target session.
    if let Err((status, msg)) =
        crate::api::dispatch_message(&state, session_id, &payload.content).await
    {
        return (status, Json(serde_json::json!({"error": msg}))).into_response();
    }

    // 8. Return the routing result. The client opens SSE on the
    // returned session_id to see the agent's response.
    let decision_id = record_decision(
        &state,
        &user,
        &payload.content,
        DecisionDraft {
            lane: "llm",
            session_id: Some(session_id),
            profile_id: Some(profile_id),
            confidence: None,
            reason: &decision.reason,
        },
    )
    .await;
    Json(RouterResponse {
        session_id,
        profile_id,
        profile_name,
        routed_to,
        reason: decision.reason,
        lane: "llm",
        decision_id,
    })
    .into_response()
}

/// Map a `create_new_session` failure to the 500 JSON response the
/// router's call sites return to the client.
fn session_create_err(msg: String) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({ "error": msg })),
    )
        .into_response()
}

/// 404 response for the tenancy edge case where the caller has no
/// accessible profile to create a new session on (e.g. a non-admin
/// whose only profiles are legacy NULL-owned rows).
fn no_accessible_profile_err() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({
            "error": "No accessible profile to create a session. Create a profile first."
        })),
    )
        .into_response()
}

/// Create a new session on the first profile the caller may access
/// (owner-or-admin). `None` when no profile is accessible.
async fn fallback_new_session(
    state: &AppState,
    user: &AuthenticatedUser,
    profiles: &[Profile],
) -> Option<(Uuid, Uuid, String)> {
    let p = profiles.iter().find(|p| can_access(user, p.user_id))?;
    match create_new_session(state, user.user_id, &p.id, &p.name).await {
        Ok(sid) => Some((sid, p.id, p.name.clone())),
        Err(msg) => {
            tracing::error!("router: fallback session creation failed: {}", msg);
            None
        }
    }
}

/// Create a new session for the given profile, including the session
/// directory. Stamps the caller's `user_id` on the session (tenancy:
/// router-created sessions belong to the caller, not NULL/admin).
/// Returns the session UUID on success, or a client-facing error
/// message on failure.
async fn create_new_session(
    state: &AppState,
    user_id: Uuid,
    profile_id: &Uuid,
    profile_name: &str,
) -> Result<Uuid, String> {
    let title = format!(
        "{} · {}",
        profile_name,
        chrono::Utc::now().format("%Y-%m-%d %H:%M")
    );
    let session: Session = match sqlx::query_as::<_, Session>(
        r#"INSERT INTO sessions (profile_id, title, user_id) VALUES ($1, $2, $3) RETURNING *"#,
    )
    .bind(profile_id)
    .bind(&title)
    .bind(user_id)
    .fetch_one(&state.db)
    .await
    {
        Ok(s) => s,
        Err(e) => return Err(format!("Failed to create session: {}", e)),
    };

    // Create the session directory (needed for the agent's working
    // dir). If this fails, clean up the session row and error out.
    let profile = match sqlx::query_as::<_, Profile>("SELECT * FROM profiles WHERE id = $1")
        .bind(profile_id)
        .fetch_one(&state.db)
        .await
    {
        Ok(p) => p,
        Err(e) => {
            let _ = sqlx::query("DELETE FROM sessions WHERE id = $1")
                .bind(session.id)
                .execute(&state.db)
                .await;
            return Err(format!("Failed to load profile: {}", e));
        }
    };

    if let Err(e) = state
        .session_manager
        .create_session_dir(session.id, &profile)
        .await
    {
        let _ = sqlx::query("DELETE FROM sessions WHERE id = $1")
            .bind(session.id)
            .execute(&state.db)
            .await;
        return Err(format!("Failed to create session directory: {}", e));
    }

    Ok(session.id)
}

// ============================================
// Semantic routing (embedding recall + reranker)
// ============================================

/// Embedding recall only: embed the message, cosine-rank all stored
/// session summaries, return the top-K `(session_id, summary)` pairs.
/// `None` when embeddings are disabled/down or nothing is embedded
/// yet. Shared by the reranker lane and the laya fast lane (laya is a
/// decision model, not a retriever — recall stays embedding-based).
async fn recall_candidates(
    state: &AppState,
    message: &str,
    k: usize,
) -> Option<Vec<RoutingCandidate>> {
    let query_vec = match crate::embedding::embed(&state.embedding_config, message).await {
        Ok(v) => v,
        Err(e) => {
            tracing::info!("router: embedding unavailable, falling back: {}", e);
            return None;
        }
    };
    let rows: Vec<SessionEmbeddingRow> = match sqlx::query_as::<_, SessionEmbeddingRow>(
        "SELECT session_id, embedding, summary FROM session_embeddings",
    )
    .fetch_all(&state.db)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("router: failed to load session_embeddings: {}", e);
            return None;
        }
    };
    if rows.is_empty() {
        tracing::debug!("router: no session embeddings yet");
        return None;
    }
    let mut candidates: Vec<RoutingCandidate> = rows
        .into_iter()
        .map(|r| RoutingCandidate {
            session_id: r.session_id,
            summary: r.summary,
            score: crate::embedding::cosine_similarity(&query_vec, &r.embedding),
        })
        .collect();
    candidates.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Some(candidates.into_iter().take(k).collect())
}

/// The caller-accessible subset of profiles (owner-or-admin). The laya
/// fast lane must only present profiles the caller may actually use.
fn accessible_profiles<'a>(user: &AuthenticatedUser, profiles: &'a [Profile]) -> Vec<&'a Profile> {
    profiles
        .iter()
        .filter(|p| can_access(user, p.user_id))
        .collect()
}

/// Profile display name (router responses are best-effort on this).
async fn profile_name_of(db: &sqlx::PgPool, profile_id: Uuid) -> String {
    sqlx::query_scalar::<_, String>("SELECT name FROM profiles WHERE id = $1")
        .bind(profile_id)
        .fetch_one(db)
        .await
        .unwrap_or_else(|_| "unknown".to_string())
}

/// Fingerprint of the routable-session set for the routing cache key:
/// (count, newest update) of `session_embeddings`. Any create/delete
/// changes the count; any summary refresh changes the timestamp — so
/// a stale routing decision can never outlive the session set it was
/// computed against by more than the cache TTL (a refresh-only change
/// invalidates conservatively, which is fine).
async fn session_set_fingerprint(db: &sqlx::PgPool) -> String {
    let row: Option<(i64, Option<chrono::DateTime<chrono::Utc>>)> =
        sqlx::query_as("SELECT count(*), max(updated_at) FROM session_embeddings")
            .fetch_optional(db)
            .await
            .ok()
            .flatten();
    match row {
        Some((count, Some(ts))) => format!("{count}:{}", ts.to_rfc3339()),
        Some((count, None)) => format!("{count}:-"),
        None => "0:-".to_string(),
    }
}

/// Record a routing decision (migration 036). Best-effort: a failure
/// to record must never fail the routing itself. Returns the row id
/// when it lands (the client uses it for `/router/decision/:id/confirm`).
/// One routing decision to record (keeps `record_decision` under the
/// argument budget while staying a single INSERT site).
struct DecisionDraft<'a> {
    lane: &'a str,
    session_id: Option<Uuid>,
    profile_id: Option<Uuid>,
    confidence: Option<f64>,
    reason: &'a str,
}

async fn record_decision(
    state: &AppState,
    user: &AuthenticatedUser,
    content: &str,
    draft: DecisionDraft<'_>,
) -> Option<Uuid> {
    let DecisionDraft {
        lane,
        session_id,
        profile_id,
        confidence,
        reason,
    } = draft;
    let row = sqlx::query_as::<_, (Uuid,)>(
        r#"INSERT INTO routing_decisions (user_id, content, lane, session_id, profile_id, confidence, reason)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id"#,
    )
    .bind(user.user_id)
    .bind(content)
    .bind(lane)
    .bind(session_id)
    .bind(profile_id)
    .bind(confidence)
    .bind(reason)
    .fetch_optional(&state.db)
    .await
    .ok()
    .flatten();
    row.map(|(id,)| id)
}

/// Body of `POST /router/decision/:id/confirm`.
#[derive(Debug, Deserialize)]
pub struct ConfirmRequest {
    /// `true` = the routing was right, `false` = wrong (the labeled
    /// signal the laya fit corpus consumes).
    pub correct: bool,
}

/// `POST /router/decision/:id/confirm` — judge a routing decision.
/// Tenancy: owner-or-admin (same rule as the decision's creator).
/// Judged rows are exported by `layad/fit.py` to calibrate/fit the
/// laya decision head on lab traffic; they also power the routing
/// accuracy metrics the rollout gates on (docs/ROUTING.md).
pub async fn confirm_decision(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
    Json(payload): Json<ConfirmRequest>,
) -> Response {
    let user: AuthenticatedUser = match extract_auth_user(&state.db, &headers).await {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"error": "Unauthorized"})),
            )
                .into_response();
        }
    };
    let owner: Option<(Option<Uuid>,)> =
        match sqlx::query_as("SELECT user_id FROM routing_decisions WHERE id = $1")
            .bind(id)
            .fetch_optional(&state.db)
            .await
        {
            Ok(row) => row,
            Err(e) => {
                tracing::error!("router/confirm: db error looking up decision {id}: {e}");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "Database error"})),
                )
                    .into_response();
            }
        };
    let Some((owner_id,)) = owner else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "No such routing decision"})),
        )
            .into_response();
    };
    if !(user.role == "admin" || owner_id == Some(user.user_id)) {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({"error": "Forbidden"})),
        )
            .into_response();
    }
    if let Err(e) = sqlx::query("UPDATE routing_decisions SET confirmed = $1 WHERE id = $2")
        .bind(payload.correct)
        .bind(id)
        .execute(&state.db)
        .await
    {
        tracing::error!("router/confirm: failed to update decision {id}: {e}");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "Database error"})),
        )
            .into_response();
    }
    Json(serde_json::json!({
        "ok": true,
        "id": id,
        "confirmed": payload.correct,
    }))
    .into_response()
}

/// Truncate a possibly-large error body for log/response use
/// (char-safe; also used by `crate::laya`).
pub(crate) fn truncate_report(s: &str, max_chars: usize) -> String {
    truncate_chars(s, max_chars)
}

// ============================================
// Quick chat — ask-class one-shot answer via the router
// ============================================

/// Body of `POST /router/ask`.
#[derive(Debug, Deserialize)]
pub struct AskRequest {
    pub content: String,
}

/// Response of `POST /router/ask`.
#[derive(Debug, Serialize)]
pub struct AskResponse {
    pub answer: String,
    /// The project whose profile contextualized the answer.
    pub profile_name: String,
    /// Classification lane: laya_profile | llm | ask_default.
    pub lane: &'static str,
    /// `routing_decisions` row id for the 👍/👎 confirm loop.
    pub decision_id: Option<Uuid>,
}

/// Base system prompt for the quick-chat completion. Deliberately
/// forbids tools/code-execution behavior: quick chat is a single
/// cheap completion, not an agent turn.
const QUICK_CHAT_SYSTEM: &str = "You are Forge Quick Chat, a lab assistant answering \
one short question. Answer from the project context given, concisely (at most five \
sentences), in plain prose — no tools, no code execution, no file access. If the \
context is not enough to answer reliably, say so in one sentence instead of guessing.";

fn quick_chat_system(profile_name: &str, description: Option<&str>) -> String {
    match description.map(str::trim).filter(|d| !d.is_empty()) {
        Some(d) => format!("{QUICK_CHAT_SYSTEM}\nProject context: {profile_name} — {d}"),
        None => format!("{QUICK_CHAT_SYSTEM}\nProject context: {profile_name}"),
    }
}

/// Resolve the provider config for an arbitrary profile, mirroring
/// `route_message`'s router-profile resolution: the profile's own
/// `base_url` wins (OpenAI format assumed); otherwise pi's
/// `models.json` entry for its provider.
fn profile_provider_config(state: &AppState, profile: &Profile) -> Option<ProviderConfig> {
    match profile.base_url.as_deref().filter(|s| !s.is_empty()) {
        Some(url) => Some(ProviderConfig {
            base_url: url.to_string(),
            api_key: profile.api_key.clone().unwrap_or_default(),
            api_format: "openai-completions".to_string(),
        }),
        None => read_provider_config(&state.models_path, &profile.provider),
    }
}

/// `POST /router/ask` — quick chat: classify the question to a
/// project (same fast lanes as `/router/message`: laya pick → LLM
/// classifier), then answer with ONE tool-less completion on that
/// profile's model, framed by the profile's description. No session
/// is created and nothing is dispatched — this is the `ask`-class
/// path: instant, cheap, disposable. The classification still lands
/// a `routing_decisions` row (session_id NULL) so the 👍/👎 feedback
/// feeds the same laya fit corpus as the voice router.
pub async fn route_ask(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<AskRequest>,
) -> Response {
    let user: AuthenticatedUser = match extract_auth_user(&state.db, &headers).await {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!("router/ask: auth failed: {e}");
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"error": "Unauthorized"})),
            )
                .into_response();
        }
    };
    state.metrics.inc_requests("POST /router/ask");

    if payload.content.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "content is required"})),
        )
            .into_response();
    }

    // Router profile: supplies the classifier model/provider.
    let router_profile = match sqlx::query_as::<_, Profile>(
        "SELECT * FROM profiles WHERE name = $1 LIMIT 1",
    )
    .bind(ROUTER_PROFILE_NAME)
    .fetch_optional(&state.db)
    .await
    {
        Ok(Some(p)) => p,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({
                    "error": format!("Router profile '{ROUTER_PROFILE_NAME}' not found.")
                })),
            )
                .into_response()
        }
        Err(e) => {
            tracing::error!("router/ask: router profile lookup failed: {e}");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Database error"})),
            )
                .into_response();
        }
    };
    let router_config = match router_profile
        .base_url
        .as_deref()
        .filter(|s| !s.is_empty())
    {
        Some(url) => ProviderConfig {
            base_url: url.to_string(),
            api_key: router_profile.api_key.clone().unwrap_or_default(),
            api_format: "openai-completions".to_string(),
        },
        None => match read_provider_config(&state.models_path, &router_profile.provider) {
            Some(cfg) => cfg,
            None => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "error": format!(
                            "No base URL for router provider '{}'.",
                            router_profile.provider
                        )
                    })),
                )
                    .into_response()
            }
        },
    };

    // Caller-accessible project profiles (the classifier's option set).
    let profiles: Vec<Profile> =
        match sqlx::query_as::<_, Profile>("SELECT * FROM profiles WHERE name != $1 ORDER BY name")
            .bind(ROUTER_PROFILE_NAME)
            .fetch_all(&state.db)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                tracing::error!("router/ask: profile fetch failed: {e}");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": "Database error"})),
                )
                    .into_response();
            }
        };
    let candidates = accessible_profiles(&user, &profiles);
    if candidates.is_empty() {
        return no_accessible_profile_err();
    }

    // Lane 1 — laya project pick (33 ms; abstains until calibrated).
    let pickable: Vec<(String, String, Option<String>)> = candidates
        .iter()
        .enumerate()
        .map(|(i, p)| (format!("p{i}"), p.name.clone(), p.description.clone()))
        .collect();
    let mut chosen: Option<(&Profile, &'static str, Option<f64>, String)> = None;
    if let Some((key, prob)) =
        crate::laya::profile_pick(&state.laya_config, &payload.content, &pickable).await
    {
        if let Some(idx) = key.strip_prefix('p').and_then(|s| s.parse::<usize>().ok()) {
            if let Some(p) = candidates.get(idx) {
                chosen = Some((
                    p,
                    "laya_profile",
                    Some(prob),
                    format!("laya project pick: {} (p={prob:.3})", p.name),
                ));
            }
        }
    }

    // Lane 2 — LLM classifier, profile-only prompt (no sessions: an
    // ask never attaches to a conversation).
    if chosen.is_none() {
        let list = candidates
            .iter()
            .map(|p| {
                format!(
                    "- {} [{}] — {}",
                    p.name,
                    p.id,
                    p.description.as_deref().unwrap_or("no description")
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let system = "You route one question to the project it belongs to. Reply with ONLY a JSON object — no prose, no code fences: {\"target_type\":\"profile\",\"target_id\":\"<profile uuid>\",\"reason\":\"<few words>\"}. Pick the closest fit; if nothing fits, pick the most general project.";
        let user_prompt = format!("Projects:\n{list}\n\nQuestion: {}", payload.content);
        match make_llm_call(&router_config, &router_profile.model, system, &user_prompt).await {
            Ok(text) => {
                if let Some(d) = parse_routing_decision(&text) {
                    if d.target_type == "profile" {
                        if let Some(p) = candidates.iter().copied().find(|p| p.id == d.target_id) {
                            chosen = Some((
                                p,
                                "llm",
                                None,
                                format!("llm project pick: {} — {}", p.name, d.reason),
                            ));
                        }
                    }
                }
            }
            Err(e) => tracing::warn!("router/ask: classifier failed: {e}"),
        }
    }

    // Fallback: answer with the router model itself, unscoped.
    let (profile, lane, confidence, reason) = match chosen {
        Some(t) => t,
        None => (
            &router_profile,
            "ask_default",
            None,
            "no project matched; answered unscoped on the router model".to_string(),
        ),
    };

    // Record the decision (session_id NULL) — the 👍/👎 on the answer
    // confirms it into the laya fit corpus.
    let decision_id = record_decision(
        &state,
        &user,
        &payload.content,
        DecisionDraft {
            lane,
            session_id: None,
            profile_id: Some(profile.id),
            confidence,
            reason: &reason,
        },
    )
    .await;

    // One tool-less completion on the picked profile's model.
    let config = profile_provider_config(&state, profile).unwrap_or_else(|| router_config.clone());
    let system = quick_chat_system(&profile.name, profile.description.as_deref());
    match make_llm_call(&config, &profile.model, &system, &payload.content).await {
        Ok(answer) => {
            tracing::info!("router/ask: lane={lane} profile={} answered", profile.name);
            Json(AskResponse {
                answer: truncate_chars(answer.trim(), 4000),
                profile_name: profile.name.clone(),
                lane,
                decision_id,
            })
            .into_response()
        }
        Err(e) => {
            tracing::warn!("router/ask: completion failed: {e}");
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({ "error": format!("quick chat failed: {e}") })),
            )
                .into_response()
        }
    }
}

/// Try semantic routing: embedding recall (top-K) then rerank each
/// (message, summary) pair.
///
/// `k` is the number of candidates to rerank (recall depth). 5 is a
/// good default — enough recall without overloading the reranker.
async fn semantic_route(state: &AppState, message: &str, k: usize) -> Option<RoutingCandidate> {
    // 1–3. Embedding recall (embed → cosine rank → top-K).
    let top_k = match recall_candidates(state, message, k).await {
        Some(t) => t,
        None => {
            tracing::info!("router: recall unavailable, falling back to LLM");
            return None;
        }
    };

    // 4. Rerank each candidate: is this session relevant to the message?
    for candidate in &top_k {
        match crate::embedding::rerank(&state.embedding_config, message, &candidate.summary).await {
            Ok(true) => {
                tracing::info!(
                    "router: semantic match found (session {}, cosine {:.3})",
                    candidate.session_id,
                    candidate.score
                );
                return Some(RoutingCandidate {
                    session_id: candidate.session_id,
                    summary: candidate.summary.clone(),
                    score: candidate.score,
                });
            }
            Ok(false) => continue,
            Err(e) => {
                tracing::warn!(
                    "router: reranker error for session {}: {}",
                    candidate.session_id,
                    e
                );
                continue;
            }
        }
    }

    tracing::info!(
        "router: no semantic match ({} candidates, none scored yes)",
        top_k.len()
    );
    None
}

/// Generate (or refresh) a session's conversation summary and embedding.
/// Called after each agent turn ends so the semantic router has
/// up-to-date context. Uses the router profile's LLM to summarize,
/// then embeds the summary via Qwen3-Embedding-4B.
///
/// Skips silently if there's no router profile or the LLM/embedding
/// endpoints are unreachable (the router falls back to LLM
/// classification, so a missing summary is non-fatal).
pub(crate) async fn refresh_session_summary(
    db: &sqlx::PgPool,
    models_path: &std::path::PathBuf,
    embedding_config: &crate::embedding::EmbeddingConfig,
    session_id: Uuid,
) {
    // 1. Find the router profile (for the LLM config).
    let router_profile =
        match sqlx::query_as::<_, Profile>("SELECT * FROM profiles WHERE name = $1 LIMIT 1")
            .bind(ROUTER_PROFILE_NAME)
            .fetch_optional(db)
            .await
        {
            Ok(Some(p)) => p,
            _ => return,
        };

    // 2. Resolve the provider config.
    let provider_config = {
        let base_url = router_profile.base_url.as_deref().filter(|s| !s.is_empty());
        let api_key = router_profile.api_key.as_deref().filter(|s| !s.is_empty());
        match base_url {
            Some(url) => ProviderConfig {
                base_url: url.to_string(),
                api_key: api_key.unwrap_or("").to_string(),
                api_format: "openai-completions".to_string(),
            },
            None => match read_provider_config(models_path, &router_profile.provider) {
                Some(cfg) => cfg,
                None => return,
            },
        }
    };

    // 3. Fetch the session's recent messages for the summary. The
    // LIMIT 30 caps only the *transcript* sent to the summarizer; the
    // refresh-threshold check below must use the session's total
    // message count (separate COUNT(*) query).
    let messages: Vec<(String, String)> = match sqlx::query_as::<_, (String, String)>(
        "SELECT role, content FROM messages WHERE session_id = $1 AND role IN ('user', 'assistant') AND tool_name IS NULL ORDER BY sequence ASC LIMIT 30",
    )
    .bind(session_id)
    .fetch_all(db)
    .await
    {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!("summary: failed to fetch messages for {}: {}", session_id, e);
            return;
        }
    };

    if messages.is_empty() {
        return;
    }

    // 4. Check if we need to refresh (every 10 messages, or first
    // time). `current_count` is the session's TOTAL message count,
    // not the length of the LIMIT-30 window above — using the window
    // length capped at 30 meant `current_count - last_count < 10` was
    // permanently true once a session passed 30 messages, so the
    // summary/embedding was never regenerated and semantic routing
    // went permanently stale.
    let current_count: i64 =
        match sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE session_id = $1")
            .bind(session_id)
            .fetch_one(db)
            .await
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    "summary: failed to count messages for {}: {}",
                    session_id,
                    e
                );
                return;
            }
        };
    let existing: Option<(i64,)> =
        sqlx::query_as("SELECT message_count FROM session_embeddings WHERE session_id = $1")
            .bind(session_id)
            .fetch_optional(db)
            .await
            .ok()
            .flatten();
    if let Some((last_count,)) = existing {
        if current_count - last_count < 10 {
            return; // Summary is fresh enough.
        }
    }

    // 5. Build the conversation transcript for the summary LLM.
    let transcript: String = messages
        .iter()
        .map(|(role, content)| {
            let label = if role == "user" { "User" } else { "Assistant" };
            format!(
                "{}: {}",
                label,
                content.chars().take(500).collect::<String>()
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let summary_prompt = format!(
        "Summarize the following conversation in 1-2 sentences. Focus on what the conversation is about (the topic/task), not the details.\n\n{}",
        transcript
    );

    // 6. Generate the summary via the LLM.
    let summary = match make_llm_call(
        &provider_config,
        &router_profile.model,
        "You are a conversation summarizer. Respond with a 1-2 sentence summary of what the conversation is about.",
        &summary_prompt,
    )
    .await
    {
        Ok(s) => s.trim().to_string(),
        Err(e) => {
            tracing::warn!("summary: LLM call failed for {}: {}", session_id, e);
            return;
        }
    };

    if summary.is_empty() {
        return;
    }

    // 7. Embed the summary.
    let embedding = match crate::embedding::embed(embedding_config, &summary).await {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!("summary: embedding failed for {}: {}", session_id, e);
            return;
        }
    };

    // 8. Upsert into session_embeddings.
    match sqlx::query(
        "INSERT INTO session_embeddings (session_id, embedding, summary, message_count, updated_at) VALUES ($1, $2, $3, $4, NOW()) ON CONFLICT (session_id) DO UPDATE SET embedding = EXCLUDED.embedding, summary = EXCLUDED.summary, message_count = EXCLUDED.message_count, updated_at = NOW()",
    )
    .bind(session_id)
    .bind(&embedding)
    .bind(&summary)
    .bind(current_count as i32)
    .execute(db)
    .await
    {
        Ok(_) => {
            tracing::info!(
                "summary: refreshed embedding for session {} ({} msgs)",
                session_id,
                current_count
            );
        }
        Err(e) => {
            tracing::warn!("summary: failed to upsert embedding for {}: {}", session_id, e);
        }
    }
}

// ============================================
// Routing prompt
// ============================================

struct RoutingPrompt {
    system: String,
    user: String,
}

fn build_routing_prompt(
    profiles: &[Profile],
    sessions: &[SessionSummary],
    content: &str,
) -> RoutingPrompt {
    let system = "You are a message router. Your job is to decide where a user's message should go: either an existing conversation (if it's a follow-up) or a new conversation using one of the available profiles (if it starts a new topic).

Respond with ONLY a JSON object — no markdown, no code fences, no explanation outside the JSON:
{\"target_type\": \"session\" | \"profile\", \"target_id\": \"<uuid>\", \"reason\": \"<brief explanation>\"}

Rules:
- If the message is clearly a follow-up to an existing conversation, set target_type to \"session\" and use that conversation's UUID.
- If the message starts a new topic, set target_type to \"profile\" and pick the most appropriate profile UUID.
- The target_id MUST be one of the UUIDs listed below. Do not make up UUIDs.
- Keep the reason under 20 words.";

    let mut user = String::new();
    user.push_str("Available profiles (for new conversations):\n");
    for p in profiles {
        user.push_str(&format!(
            "- {} : {} — {}/{}\n",
            p.id, p.name, p.provider, p.model
        ));
        if let Some(desc) = &p.description {
            user.push_str(&format!("    Description: {}\n", desc));
        }
    }

    if !sessions.is_empty() {
        user.push_str("\nExisting conversations (most recent first):\n");
        for s in sessions {
            let title = s.title.as_deref().unwrap_or("Untitled");
            let snippet = s.last_message.as_deref().unwrap_or("(no messages yet)");
            // Truncate the snippet to keep the prompt small.
            let snippet = truncate_chars(snippet, 200);
            user.push_str(&format!(
                "- {} : \"{}\" (profile: {}, last message: \"{}\")\n",
                s.id, title, s.profile_name, snippet
            ));
        }
    } else {
        user.push_str("\n(No existing conversations.)\n");
    }

    user.push_str(&format!("\nUser's message:\n{}", content));
    user.push_str("\n\nRespond with the JSON routing decision now.");

    RoutingPrompt {
        system: system.to_string(),
        user,
    }
}

// ============================================
// LLM call
// ============================================

/// Make a single LLM completion call and return the text response.
/// Supports both OpenAI-compatible and Anthropic API formats.
pub(crate) async fn make_llm_call(
    config: &ProviderConfig,
    model: &str,
    system: &str,
    user: &str,
) -> Result<String, String> {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| format!("HTTP client build failed: {}", e))?;

    match config.api_format.as_str() {
        "anthropic-messages" => {
            make_anthropic_call(
                &client,
                &config.base_url,
                &config.api_key,
                model,
                system,
                user,
            )
            .await
        }
        _ => {
            // Default: OpenAI-compatible chat completions.
            make_openai_call(
                &client,
                &config.base_url,
                &config.api_key,
                model,
                system,
                user,
            )
            .await
        }
    }
}

/// OpenAI-compatible chat completions call.
/// POST {base_url}/chat/completions
async fn make_openai_call(
    client: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    model: &str,
    system: &str,
    user: &str,
) -> Result<String, String> {
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));
    let body = serde_json::json!({
        "model": model,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
        "temperature": 0,
        "max_tokens": 48000,
    });

    let mut req = client.post(&url).json(&body);
    if !api_key.is_empty() {
        req = req.bearer_auth(api_key);
    }

    tracing::info!("router LLM call: POST {} model={}", url, model);

    let resp = req
        .send()
        .await
        .map_err(|e| format!("Request failed: {}", e))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("Read body failed: {}", e))?;
    tracing::debug!(
        "router LLM response: status={} body_len={} body_preview={}",
        status,
        text.len(),
        truncate_chars(&text, 500)
    );
    if !status.is_success() {
        return Err(format!(
            "LLM returned {}: {}",
            status,
            truncate_chars(&text, 500)
        ));
    }

    let v: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("Invalid JSON response: {}", e))?;
    // Extract the first choice's message content.
    let content = v
        .get("choices")
        .and_then(|c| c.get(0))
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(|c| c.as_str())
        .map(|s| s.to_string());
    match content {
        Some(ref c) if !c.is_empty() => Ok(c.clone()),
        Some(_) => {
            // Content is empty — reasoning models (Qwen) sometimes
            // put the answer in a `reasoning` field. Try that.
            tracing::warn!("router: LLM returned empty content, trying reasoning field");
            let reasoning = v
                .get("choices")
                .and_then(|c| c.get(0))
                .and_then(|c| c.get("message"))
                .and_then(|m| m.get("reasoning"))
                .and_then(|r| r.as_str());
            match reasoning {
                Some(r) if !r.is_empty() => Ok(r.to_string()),
                _ => Err(format!(
                    "Empty content and no reasoning in response: {}",
                    truncate_chars(&text, 200)
                )),
            }
        }
        None => Err(format!(
            "No content in response: {}",
            truncate_chars(&text, 200)
        )),
    }
}

/// Anthropic messages API call.
/// POST {base_url}/messages
async fn make_anthropic_call(
    client: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    model: &str,
    system: &str,
    user: &str,
) -> Result<String, String> {
    let url = format!("{}/messages", base_url.trim_end_matches('/'));
    let body = serde_json::json!({
        "model": model,
        "max_tokens": 48000,
        "system": system,
        "messages": [
            {"role": "user", "content": user},
        ],
    });

    let mut req = client
        .post(&url)
        .json(&body)
        .header("anthropic-version", "2023-06-01");
    if !api_key.is_empty() {
        req = req.header("x-api-key", api_key);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| format!("Request failed: {}", e))?;
    let status = resp.status();
    let text = resp
        .text()
        .await
        .map_err(|e| format!("Read body failed: {}", e))?;
    if !status.is_success() {
        return Err(format!(
            "LLM returned {}: {}",
            status,
            truncate_chars(&text, 500)
        ));
    }

    let v: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| format!("Invalid JSON response: {}", e))?;
    // Anthropic returns content as an array of blocks.
    v.get("content")
        .and_then(|c| c.as_array())
        .and_then(|blocks| {
            blocks
                .iter()
                .find(|b| b.get("type").and_then(|t| t.as_str()) == Some("text"))
                .and_then(|b| b.get("text"))
                .and_then(|t| t.as_str())
        })
        .map(|s| s.to_string())
        .ok_or_else(|| {
            format!(
                "No text in Anthropic response: {}",
                truncate_chars(&text, 200)
            )
        })
}

// ============================================
// Routing decision parsing
// ============================================

/// Parse the routing decision from the LLM's text response.
/// Tolerant of markdown code fences and leading/trailing whitespace.
fn parse_routing_decision(text: &str) -> Option<RoutingDecision> {
    let trimmed = text.trim();

    // Direct parse (best case — the LLM returned pure JSON).
    if let Ok(d) = serde_json::from_str::<RoutingDecision>(trimmed) {
        return Some(d);
    }

    // Strip markdown code fences: ```json\n...\n``` or ```\n...\n```.
    let stripped = strip_code_fences(trimmed);
    if let Ok(d) = serde_json::from_str::<RoutingDecision>(&stripped) {
        return Some(d);
    }

    // Extract the first {...} block (in case the LLM added text
    // before/after the JSON).
    if let Some(json_str) = extract_json_object(trimmed) {
        if let Ok(d) = serde_json::from_str::<RoutingDecision>(&json_str) {
            return Some(d);
        }
    }

    None
}

/// Remove ```...``` fences from a string.
fn strip_code_fences(s: &str) -> String {
    let s = s.trim();
    if !s.starts_with("```") {
        return s.to_string();
    }
    // Remove the opening fence.
    let after_open = &s[3..];
    // Skip the optional language tag (e.g. "json") and the newline
    // that follows it. Everything up to the first newline is the
    // language tag (or empty if the content starts on the same line).
    let after_open = match after_open.find('\n') {
        Some(idx) => &after_open[idx + 1..],
        None => after_open,
    };
    // Remove the closing fence.
    let without_close = after_open.trim_end_matches("```").trim();
    without_close.to_string()
}

/// Extract the first balanced `{...}` object from a string.
fn extract_json_object(s: &str) -> Option<String> {
    let start = s.find('{')?;
    let mut depth = 0;
    let mut in_string = false;
    let mut escape = false;
    for (i, c) in s[start..].char_indices() {
        if escape {
            escape = false;
            continue;
        }
        match c {
            '\\' if in_string => escape = true,
            '"' => in_string = !in_string,
            '{' if !in_string => depth += 1,
            '}' if !in_string => {
                depth -= 1;
                if depth == 0 {
                    return Some(s[start..start + i + 1].to_string());
                }
            }
            _ => {}
        }
    }
    None
}

// ============================================
// Tests
// ============================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_pure_json() {
        let d = parse_routing_decision(
            r#"{"target_type":"session","target_id":"550e8400-e29b-41d4-a716-446655440000","reason":"follow-up"}"#,
        )
        .unwrap();
        assert_eq!(d.target_type, "session");
        assert_eq!(
            d.target_id,
            Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap()
        );
        assert_eq!(d.reason, "follow-up");
    }

    #[test]
    fn parse_with_code_fences() {
        let d = parse_routing_decision(
            "```json\n{\"target_type\":\"profile\",\"target_id\":\"550e8400-e29b-41d4-a716-446655440000\",\"reason\":\"new topic\"}\n```",
        )
        .unwrap();
        assert_eq!(d.target_type, "profile");
        assert_eq!(d.reason, "new topic");
    }

    #[test]
    fn parse_with_surrounding_text() {
        let d = parse_routing_decision(
            "Here is the decision:\n{\"target_type\":\"session\",\"target_id\":\"550e8400-e29b-41d4-a716-446655440000\",\"reason\":\"yes\"}\nDone.",
        )
        .unwrap();
        assert_eq!(d.target_type, "session");
    }

    #[test]
    fn parse_missing_reason_defaults_to_empty() {
        let d = parse_routing_decision(
            r#"{"target_type":"session","target_id":"550e8400-e29b-41d4-a716-446655440000"}"#,
        )
        .unwrap();
        assert_eq!(d.reason, "");
    }

    #[test]
    fn parse_invalid_returns_none() {
        assert!(parse_routing_decision("not json at all").is_none());
        assert!(parse_routing_decision("{}").is_none()); // missing fields
    }

    #[test]
    fn strip_fences_plain() {
        assert_eq!(strip_code_fences("```\nhello\n```"), "hello");
    }

    #[test]
    fn strip_fences_json_tag() {
        assert_eq!(strip_code_fences("```json\n{\"a\":1}\n```"), "{\"a\":1}");
    }

    #[test]
    fn strip_fences_no_fence() {
        assert_eq!(strip_code_fences("just text"), "just text");
    }

    #[test]
    fn extract_json_simple() {
        assert_eq!(
            extract_json_object(r#"prefix {"a":1} suffix"#),
            Some(r#"{"a":1}"#.to_string())
        );
    }

    #[test]
    fn extract_json_nested() {
        assert_eq!(
            extract_json_object(r#"before {"a":{"b":2},"c":3} after"#),
            Some(r#"{"a":{"b":2},"c":3}"#.to_string())
        );
    }

    #[test]
    fn extract_json_with_brace_in_string() {
        assert_eq!(
            extract_json_object(r#"{"a":"} is a brace"}"#),
            Some(r#"{"a":"} is a brace"}"#.to_string())
        );
    }

    #[test]
    fn build_prompt_includes_profiles_and_sessions() {
        let p = Profile {
            id: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            name: "coder".to_string(),
            description: Some("codes stuff".to_string()),
            provider: "proxy".to_string(),
            model: "qwen".to_string(),
            base_url: None,
            api_key: None,
            working_dir: "/tmp".to_string(),
            git_url: None,
            git_ref: None,
            nix_shell: None,
            system_prompt: "".to_string(),
            tools: "[]".to_string(),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
            user_id: None,
        };
        let s = SessionSummary {
            id: Uuid::parse_str("660e8400-e29b-41d4-a716-446655440000").unwrap(),
            title: Some("test chat".to_string()),
            profile_name: "coder".to_string(),
            last_message: Some("hello world".to_string()),
        };
        let prompt = build_routing_prompt(&[p], &[s], "write a function");
        assert!(prompt.user.contains("coder"));
        assert!(prompt.user.contains("test chat"));
        assert!(prompt.user.contains("write a function"));
        assert!(prompt.system.contains("target_type"));
    }
}
