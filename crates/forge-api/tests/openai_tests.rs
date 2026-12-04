//! Integration tests for the OpenAI-compatible API surface
//! (`POST /v1/chat/completions`, `GET /v1/models`).
//!
//! These tests exercise the request-validation, auth, and
//! model-resolution paths — all of which run *before* the agent
//! subprocess is spawned, so they don't need the `pi` binary on
//! PATH and run in CI. The full happy-path (agent runs a turn and
//! returns text) needs `pi` and is in `test_openai_chat_completions_end_to_end`,
//! marked `#[ignore]` for the same reason the native
//! `test_send_message` is.

mod test_helpers;

use serde_json::json;

async fn create_test_app() -> (test_helpers::TestApp, String) {
    test_helpers::TestApp::new().await
}

/// Register + log in, returning the forge API key (`sk_forge_…`).
async fn register_and_login(app: &test_helpers::TestApp) -> String {
    let resp = app
        .post("/auth/register")
        .json(&json!({
            "email": "openai@example.com",
            "name": "OpenAI Test",
            "password": "password123"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);

    let resp = app
        .post("/auth/login")
        .json(&json!({
            "email": "openai@example.com",
            "password": "password123"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    body["api_key"].as_str().unwrap().to_string()
}

/// Create a forge profile with the given name and return its id.
/// Uses a non-existent `working_dir` so the session-dir creation
/// doesn't try to copy anything (matches the pattern in the
/// existing integration suite).
async fn create_profile(app: &test_helpers::TestApp, api_key: &str, name: &str) -> String {
    let resp = app
        .post("/profiles")
        .header("X-API-Key", api_key)
        .json(&json!({
            "name": name,
            "provider": "anthropic",
            "model": "claude-sonnet-4-20250514",
            "working_dir": "/tmp/openai-test-profile"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201, "profile creation should succeed");
    let body: serde_json::Value = resp.json().await.unwrap();
    body["profile"]["id"].as_str().unwrap().to_string()
}

// Create a forge session for the given profile id via the native API
// and return the session id. Used by the stateful `forge:<session-id>`
// tests, which target an existing session rather than a profile name.
async fn create_session(app: &test_helpers::TestApp, api_key: &str, profile_id: &str) -> String {
    let resp = app
        .post("/sessions")
        .header("X-API-Key", api_key)
        .json(&json!({ "profile_id": profile_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201, "session creation should succeed");
    let body: serde_json::Value = resp.json().await.unwrap();
    body["session"]["id"].as_str().unwrap().to_string()
}

// ============================================
// GET /v1/models
// ============================================

#[tokio::test]
async fn test_openai_models_requires_auth() {
    let (app, _db_url) = create_test_app().await;

    // No auth header at all → the middleware rejects it before
    // the handler runs.
    let resp = app.get("/v1/models").send().await.unwrap();
    assert_eq!(resp.status(), 401, "no auth → 401");
}

#[tokio::test]
async fn test_openai_models_requires_valid_bearer() {
    let (app, _db_url) = create_test_app().await;

    // A Bearer header with a bogus key passes the middleware's
    // presence check but fails the handler's real validation
    // (`extract_auth_user`) → 401 with the OpenAI error envelope.
    let resp = app
        .get("/v1/models")
        .header("Authorization", "Bearer sk_forge_bogus_not_a_real_key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "invalid bearer → 401");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "invalid_api_key");
}

#[tokio::test]
async fn test_openai_models_lists_profiles_with_bearer() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    create_profile(&app, &api_key, "coder-agent").await;
    create_profile(&app, &api_key, "reviewer-agent").await;

    // The OpenAI convention: `Authorization: Bearer <forge-key>`.
    let resp = app
        .get("/v1/models")
        .header("Authorization", &format!("Bearer {}", api_key))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "valid bearer → 200");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["object"], "list");
    let ids: Vec<String> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_string())
        .collect();
    assert!(
        ids.contains(&"coder-agent".to_string()),
        "profiles should appear as models: {:?}",
        ids
    );
    assert!(
        ids.contains(&"reviewer-agent".to_string()),
        "profiles should appear as models: {:?}",
        ids
    );
    // Each entry should be OpenAI-model-shaped.
    for model in body["data"].as_array().unwrap() {
        assert_eq!(model["object"], "model");
        assert_eq!(model["owned_by"], "forge");
        assert!(
            model["created"].is_i64(),
            "created should be a unix timestamp"
        );
    }
}

#[tokio::test]
async fn test_openai_models_also_accepts_x_api_key() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    create_profile(&app, &api_key, "x-key-agent").await;

    // The native forge header should work on the OpenAI surface
    // too, so a client that already has a forge key can use
    // either surface without reconfiguring.
    let resp = app
        .get("/v1/models")
        .header("X-API-Key", &api_key)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "X-API-Key should also be accepted");
}

// ============================================
// POST /v1/chat/completions — validation (no pi needed)
// ============================================

#[tokio::test]
async fn test_openai_chat_completions_requires_auth() {
    let (app, _db_url) = create_test_app().await;

    let resp = app
        .post("/v1/chat/completions")
        .json(&json!({
            "model": "anything",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "no auth → 401");
}

#[tokio::test]
async fn test_openai_chat_completions_empty_messages_is_400() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // A valid bearer gets past auth; the empty `messages` array
    // is a client error → 400 with the OpenAI envelope.
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "coder-agent",
            "messages": []
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "empty messages → 400");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("at least one message"),
        "message should explain the empty-messages error: {}",
        body["error"]["message"]
    );
}

#[tokio::test]
async fn test_openai_chat_completions_last_message_must_be_user() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // Ending on an assistant message is not a valid chat prompt
    // for a forge agent → 400.
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "coder-agent",
            "messages": [
                {"role": "user", "content": "hi"},
                {"role": "assistant", "content": "hello"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400, "last message not user → 400");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("user message"),
        "message should explain the last-message error: {}",
        body["error"]["message"]
    );
}

#[tokio::test]
async fn test_openai_chat_completions_unknown_profile_is_404() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // `model` is a profile name that doesn't exist → 404, before
    // any session is created or pi is spawned.
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "no-such-profile",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "unknown profile → 404");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn test_openai_chat_completions_malformed_session_model_is_404() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // `forge:not-a-uuid` is the stateful form but with a
    // non-parseable session id → ModelNotFound (404), not a 500.
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "forge:not-a-uuid",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "malformed forge: session model → 404");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn test_openai_chat_completions_nonexistent_session_is_404() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // `forge:<valid-uuid-not-in-db>` parses but the session row
    // doesn't exist → SessionNotFound (404).
    let bogus_session = uuid::Uuid::new_v4().to_string();
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": format!("forge:{}", bogus_session),
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "nonexistent session → 404");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn test_openai_chat_completions_accepts_unknown_fields() {
    // OpenAI clients send a lot of fields forge ignores
    // (`temperature`, `top_p`, `n`, `presence_penalty`, …). The
    // request must not 422 for them. We drive this to the
    // model-not-found error (a 404, past deserialization) to
    // prove the body parsed successfully with the extra fields.
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "no-such-profile",
            "messages": [{"role": "user", "content": "hi"}],
            "temperature": 0.7,
            "top_p": 0.9,
            "n": 1,
            "presence_penalty": 0.0,
            "frequency_penalty": 0.0,
            "stream": false,
            "user": "test-user"
        }))
        .send()
        .await
        .unwrap();
    // 404 (model not found) means the body deserialized fine and
    // we reached model resolution; a 400/422 would mean we
    // rejected the extra fields.
    assert_eq!(
        resp.status(),
        404,
        "extra fields should be accepted, not 422"
    );
}

#[tokio::test]
async fn test_openai_chat_completions_x_api_key_accepted() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;

    // The native X-API-Key header should authenticate the OpenAI
    // endpoint too. We drive to the empty-messages 400 to prove
    // auth passed (a 401 would mean it didn't).
    let resp = app
        .post("/v1/chat/completions")
        .header("X-API-Key", &api_key)
        .json(&json!({
            "model": "coder-agent",
            "messages": []
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        400,
        "X-API-Key should authenticate; 400 means auth passed and we hit validation"
    );
}

#[tokio::test]
async fn test_openai_chat_completions_stateful_bogus_session_is_404() {
    // Stateful resolution with a bogus session id → 404, and the
    // error MESSAGE should say the session is not found (not the
    // profile). Both `ModelNotFound` and `SessionNotFound` map to
    // 404 / code `model_not_found` (OpenAI has no session-not-found
    // code); the message is what distinguishes the two resolution
    // paths. We create a profile + a real session first (the same
    // native-API setup the stateful e2e test uses) so the request
    // is unambiguously targeted at the stateful path.
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    let profile_id = create_profile(&app, &api_key, "stateful-agent").await;
    create_session(&app, &api_key, &profile_id).await;

    let bogus_session = uuid::Uuid::new_v4();
    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": format!("forge:{}", bogus_session),
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "bogus stateful session → 404");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "model_not_found");
    // The message must be the *session* variant — proving the request
    // went through the `forge:` prefix lookup (session row check), not
    // the stateless profile-name lookup.
    let msg = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.contains("session") && msg.contains(bogus_session.to_string().as_str()),
        "message should say the session is not found: {}",
        msg
    );
    assert!(
        !msg.contains("model '"),
        "should not be the profile-not-found message: {}",
        msg
    );
}

// ============================================
// Agent-turn plumbing — needs `pi` on PATH, no provider key
// ============================================

/// Verify the OpenAI path runs the agent turn end-to-end (auth →
/// model resolution → session creation → harness submit) without a
/// harness: these test apps boot with the harness socket disabled,
/// so `run_agent_turn` fails at `ensure_migrated` with
/// "harness unavailable (disabled mode)" and surfaces it as a 500
/// OpenAI error envelope. A 500 here proves the request made it all
/// the way into the turn loop; a 400/401/404 would mean it failed
/// earlier (validation / auth / model resolution). No `pi` binary
/// or provider key needed (the cutover deleted the legacy spawn
/// path).
#[tokio::test]
async fn test_openai_chat_completions_runs_agent_turn() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    create_profile(&app, &api_key, "plumbing-agent").await;

    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "plumbing-agent",
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();

    // 500 = the turn ran and hit the disabled harness. Not
    // 400/401/404 (those would mean the request never reached the
    // harness path).
    assert_eq!(
        resp.status(),
        500,
        "no-harness request should reach the agent turn and fail with 500, not fail earlier"
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body["error"].is_object(),
        "should be an OpenAI error envelope"
    );
    assert_eq!(body["error"]["code"], "internal_error");
    // The message should mention the harness — proving the request
    // actually entered the turn loop (vs. a forge-internal error).
    let msg = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.to_lowercase().contains("harness"),
        "error should mention the harness (proves the turn ran); got: {}",
        msg
    );
}

/// Stateful-mode plumbing: with a real session created via the
/// native API, `model: "forge:<session-id>"` resolves to the
/// existing session (not a fresh one) and the request reaches the
/// agent turn. With the harness disabled, the turn fails at
/// `ensure_migrated` and the handler surfaces 500 — same assertion
/// as the stateless plumbing test, but driven through the
/// `ResolvedTarget::Existing` branch (`resolve_target`'s `forge:`
/// prefix lookup + session-row check + `get_or_create` reuse). No
/// `pi` binary or provider key needed.
#[tokio::test]
async fn test_openai_chat_completions_stateful_runs_agent_turn() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    let profile_id = create_profile(&app, &api_key, "stateful-plumbing").await;
    let session_id = create_session(&app, &api_key, &profile_id).await;

    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": format!("forge:{}", session_id),
            "messages": [{"role": "user", "content": "hi"}]
        }))
        .send()
        .await
        .unwrap();

    // 500 = stateful resolution succeeded (session found) and the
    // turn ran; it failed because the harness is disabled.
    // 404 would mean the session lookup failed; 400/401 would mean
    // we failed earlier.
    assert_eq!(
        resp.status(),
        500,
        "stateful no-harness request should reach the agent turn and fail with 500; body: {}",
        resp.text()
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "internal_error");
    let msg = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        msg.to_lowercase().contains("harness"),
        "error should mention the harness (proves the turn ran); got: {}",
        msg
    );
}

// ============================================
// Full happy path — needs `pi` + a paid provider key
// ============================================

/// End-to-end happy path: a valid profile + a real user message
/// drives the agent for one turn and returns an OpenAI-shaped
/// `chat.completion` with the model's text. Post-cutover the turn
/// runs on the harness, so this needs a running harness
/// (`FORGE_HARNESS_SOCKET`, as in `harness_migration_tests`) plus a
/// configured provider API key (the profile's `api_key` or the
/// matching `ANTHROPIC_API_KEY` / `OPENAI_API_KEY` env var) to get a
/// 200. CI doesn't stand the harness up here (and shouldn't), so
/// this stays `#[ignore]`'d; the plumbing test above covers the
/// CI-runnable portion, and the harness E2E suites cover the turn
/// itself.
#[tokio::test]
#[ignore = "requires a running harness + a configured provider API key; run with --ignored"]
async fn test_openai_chat_completions_end_to_end() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    create_profile(&app, &api_key, "e2e-agent").await;

    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": "e2e-agent",
            "messages": [{"role": "user", "content": "Say hello in one word."}]
        }))
        .send()
        .await
        .unwrap();

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], "e2e-agent");
    assert_eq!(body["choices"][0]["message"]["role"], "assistant");
    assert!(
        body["choices"][0]["message"]["content"].is_string(),
        "content should be a string"
    );
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert!(body["usage"]["total_tokens"].is_i64());
}

/// End-to-end happy path for **stateful** mode: create a profile +
/// session via the native API, then drive a turn through
/// `POST /v1/chat/completions` with `model: "forge:<session-id>"`.
/// The session must already exist (stateful mode reuses it and
/// ignores all but the last message in the request), and the
/// response must be OpenAI-shaped with `model` echoing the
/// `forge:<session-id>` form back to the client.
///
/// Needs `pi` on PATH, the built forge-tools extension
/// (`cd extensions/forge-tools && npm run build`), and a configured
/// provider API key (the profile's `api_key` or the matching
/// `ANTHROPIC_API_KEY` / `OPENAI_API_KEY` env var) — CI doesn't have
/// a paid key (and shouldn't), so this stays `#[ignore]`'d. Run
/// locally with:
///
/// ```bash
/// cargo test -p forge-api --test openai_tests \
///     -- --ignored test_openai_chat_completions_stateful_end_to_end
/// ```
///
/// against a real provider.
#[tokio::test]
#[ignore = "requires the `pi` agent binary + a configured provider API key; run with --ignored"]
async fn test_openai_chat_completions_stateful_end_to_end() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    let profile_id = create_profile(&app, &api_key, "stateful-e2e").await;
    let session_id = create_session(&app, &api_key, &profile_id).await;

    let resp = app
        .post("/v1/chat/completions")
        .header("Authorization", &format!("Bearer {}", api_key))
        .json(&json!({
            "model": format!("forge:{}", session_id),
            "messages": [{"role": "user", "content": "Say hello in one word."}]
        }))
        .send()
        .await
        .unwrap();

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");
    // Stateful mode echoes the `forge:<id>` form back, not a profile
    // name.
    assert_eq!(body["model"], format!("forge:{}", session_id));
    assert_eq!(body["choices"][0]["message"]["role"], "assistant");
    assert!(
        body["choices"][0]["message"]["content"].is_string(),
        "content should be a string"
    );
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert!(body["usage"]["total_tokens"].is_i64());
}

// ============================================
// GET /v1/models/catalog
// ============================================

#[tokio::test]
async fn test_model_catalog_requires_auth() {
    let (app, _db_url) = create_test_app().await;
    let resp = app.get("/v1/models/catalog").send().await.unwrap();
    assert_eq!(resp.status(), 401, "no auth → 401");
}

#[tokio::test]
async fn test_model_catalog_lists_providers_and_strips_secrets() {
    let (app, _db_url) = create_test_app().await;
    // Write a sample models.json to the per-test path (no env-var
    // race — each TestApp gets its own path under its tempdir).
    std::fs::write(
        &app.models_path,
        r#"{
          "providers": {
            "proxy": {
              "baseUrl": "http://secret:8080/v1",
              "apiKey": "shh",
              "models": [
                { "id": "llamacpp/qwen3.6-27b", "name": "qwen3.6-27b" },
                { "id": "llamacpp/glm-4.7-flash" }
              ]
            },
            "proxy-anthropic": {
              "apiKey": "also-secret",
              "models": [
                { "id": "minimax-anthropic/MiniMax-M3", "name": "MiniMax-M3" }
              ]
            }
          }
        }"#,
    )
    .unwrap();
    let api_key = register_and_login(&app).await;

    let resp = app
        .get("/v1/models/catalog")
        .header("Authorization", &format!("Bearer {}", api_key))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    let providers = body["providers"].as_object().unwrap();
    assert!(providers.contains_key("proxy"));
    assert!(providers.contains_key("proxy-anthropic"));
    // proxy has 2 models.
    let proxy_models = providers["proxy"]["models"].as_array().unwrap();
    assert_eq!(proxy_models.len(), 2);
    assert_eq!(proxy_models[0]["id"], "llamacpp/qwen3.6-27b");
    assert_eq!(proxy_models[0]["name"], "qwen3.6-27b");
    // name falls back to id when absent.
    assert_eq!(proxy_models[1]["name"], "llamacpp/glm-4.7-flash");
    // Secrets are never serialized.
    let raw = body.to_string();
    assert!(!raw.contains("shh"));
    assert!(!raw.contains("also-secret"));
    assert!(!raw.contains("baseUrl"));
    assert!(!raw.contains("apiKey"));
}

#[tokio::test]
async fn test_model_catalog_missing_file_returns_empty() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    // The per-test models_path does not exist by default → empty
    // catalog, not an error.
    assert!(
        !app.models_path.exists(),
        "models_path should not exist by default"
    );

    let resp = app
        .get("/v1/models/catalog")
        .header("Authorization", &format!("Bearer {}", api_key))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body["providers"].as_object().unwrap().is_empty(),
        "missing file → empty providers, got: {}",
        body
    );
}

// ============================================
// POST /router/message (message router)
// ============================================

#[tokio::test]
async fn test_router_requires_auth() {
    let (app, _db_url) = create_test_app().await;
    let resp = app
        .post("/router/message")
        .json(&json!({"content": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401, "no auth → 401");
}

#[tokio::test]
async fn test_router_no_router_profile_returns_404() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    // No "message-router" profile exists yet.
    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(
        body["error"].as_str().unwrap().contains("message-router"),
        "error should mention the router profile name: {}",
        body
    );
}

#[tokio::test]
async fn test_router_empty_content_returns_400() {
    let (app, _db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    // Create the router profile (with a non-existent base URL so
    // we don't actually make an LLM call — we just want to test
    // the validation before the LLM call).
    app.post("/profiles")
        .header("X-API-Key", &api_key)
        .json(&json!({
            "name": "message-router",
            "provider": "proxy",
            "model": "test-router-model",
            "working_dir": "/tmp/router-test",
            "base_url": "http://localhost:1/v1",
            "api_key": "test",
        }))
        .send()
        .await
        .unwrap();
    // Empty content → 400 (before any LLM call).
    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "  "}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

// ============================================
// POST /router/message — laya fast lane
// (fake /v1/systemone server)
// ============================================

/// Spawn an in-process fake layad (`POST /v1/systemone`) that answers
/// every request with `response_json` and closes the connection.
/// Returns its base URL. Deliberately dumb: the router's laya client
/// only ever needs 200 + JSON `answers`.
fn spawn_fake_laya(response_json: &'static str) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind fake laya port");
    let addr = listener.local_addr().expect("fake laya addr");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0u8; 65536];
            let _ = stream.read(&mut buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_json.len(),
                response_json
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    format!("http://{addr}")
}

fn laya_config(url: String) -> forge_api::laya::LayaConfig {
    forge_api::laya::LayaConfig {
        url,
        api_key: String::new(),
        timeout_ms: 5000,
        auto_prob: 0.9,
    }
}

/// Seed the two profiles the router needs: the `message-router`
/// classifier profile plus one target project profile.
async fn seed_router_profiles(app: &test_helpers::TestApp, api_key: &str) {
    for (name, desc) in [
        ("message-router", Some("router classifier profile")),
        ("lab", Some("Proxmox gitops lab: CTs, PBS, nodes, daemons")),
    ] {
        let resp = app
            .post("/profiles")
            .header("X-API-Key", api_key)
            .json(&json!({
                "name": name,
                "provider": "proxy",
                "model": "test-model",
                "working_dir": format!("/tmp/router-laya-test-{name}"),
                "base_url": "http://localhost:1/v1",
                "api_key": "test",
                "description": desc,
            }))
            .send()
            .await
            .unwrap();
        assert!(
            resp.status() < 300,
            "seed profile {name}: {}",
            resp.status()
        );
    }
}

#[tokio::test]
async fn test_router_laya_committed_pick_dispatches_instead_of_falling_through() {
    // Fake layad answers the `project` choice question with p0 — the
    // only non-router profile ("lab") — confidently. The lane must
    // ACT: create a session on "lab" and attempt dispatch. With the
    // test harness disabled that attempt 503s *after* the lane
    // committed — the discriminator against fall-through is precise:
    // any non-accepted laya answer instead reaches the LLM lane and
    // 502s (its base_url is dead), as the sibling tests assert.
    let laya_url = spawn_fake_laya(
        r#"{"model":"laya-test","answers":{"project":{"type":"choice","choice":"p0","confidence":0.97}},"usage":{}}"#,
    );
    let (app, _db) = test_helpers::TestApp::with_laya_config(laya_config(laya_url)).await;
    let api_key = register_and_login(&app).await;
    seed_router_profiles(&app, &api_key).await;

    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "add a pbs retention note to the storage cfg"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        503,
        "committed pick must reach dispatch (harness-off 503), not the LLM lane"
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    let err = body["error"].as_str().unwrap_or("").to_lowercase();
    assert!(
        err.contains("harness"),
        "503 must come from the harness dispatch, not earlier: {body}"
    );
}

#[tokio::test]
async fn test_router_decision_confirm_tenancy_and_404() {
    // The confirm door is exercised against rows seeded directly in
    // SQL (dispatch success needs a harness; the confirm surface
    // does not).
    let (app, db_url) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .unwrap();
    let owner_id: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM users ORDER BY created_at LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    let did: uuid::Uuid = sqlx::query_scalar(
        "INSERT INTO routing_decisions (user_id, content, lane, reason) VALUES ($1, $2, 'laya_session', 'seeded') RETURNING id",
    )
    .bind(owner_id)
    .bind("which session continues this?")
    .fetch_one(&pool)
    .await
    .unwrap();

    // Owner confirms → 200, row flips.
    let resp = app
        .post(&format!("/router/decision/{did}/confirm"))
        .header("X-API-Key", &api_key)
        .json(&json!({"correct": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let confirmed: Option<bool> =
        sqlx::query_scalar("SELECT confirmed FROM routing_decisions WHERE id = $1")
            .bind(did)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(confirmed, Some(true));

    // Unknown id → 404.
    let resp = app
        .post(&format!(
            "/router/decision/{}/confirm",
            uuid::Uuid::new_v4()
        ))
        .header("X-API-Key", &api_key)
        .json(&json!({"correct": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    // A foreign user may not confirm → 403.
    let resp = app
        .post("/auth/register")
        .json(&json!({"email": "other@example.com", "name": "Other", "password": "password123"}))
        .send()
        .await
        .unwrap();
    assert!(resp.status() < 300);
    let resp = app
        .post("/auth/login")
        .json(&json!({"email": "other@example.com", "password": "password123"}))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    let other_key = body["api_key"].as_str().unwrap().to_string();
    let resp = app
        .post(&format!("/router/decision/{did}/confirm"))
        .header("X-API-Key", &other_key)
        .json(&json!({"correct": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403, "foreign user must not confirm");
}

#[tokio::test]
async fn test_router_laya_abstain_falls_through() {
    // laya abstains on the project question → the fast lane must NOT
    // act; routing falls through to the (broken-on-purpose) LLM
    // classifier, i.e. a 502 from the routing LLM call, never a
    // laya_profile lane.
    let laya_url = spawn_fake_laya(
        r#"{"model":"laya-test","answers":{"project":{"type":"choice","choice":"other","confidence":0.4,"abstain":true}},"usage":{}}"#,
    );
    let (app, _db) = test_helpers::TestApp::with_laya_config(laya_config(laya_url)).await;
    let api_key = register_and_login(&app).await;
    seed_router_profiles(&app, &api_key).await;

    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "something completely unmoored from any project"}))
        .send()
        .await
        .unwrap();
    // 502 = fell through to the LLM lane (whose base_url is dead).
    assert_eq!(
        resp.status(),
        502,
        "abstention must fall through to the LLM lane"
    );
}

#[tokio::test]
async fn test_router_laya_low_confidence_not_accepted() {
    // p0 with confidence below auto_prob (0.9): not a committed
    // answer — same fall-through as abstention.
    let laya_url = spawn_fake_laya(
        r#"{"model":"laya-test","answers":{"project":{"type":"choice","choice":"p0","confidence":0.55}},"usage":{}}"#,
    );
    let (app, _db) = test_helpers::TestApp::with_laya_config(laya_config(laya_url)).await;
    let api_key = register_and_login(&app).await;
    seed_router_profiles(&app, &api_key).await;

    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "marginal routing evidence here"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502, "low-confidence pick must fall through");
}

#[tokio::test]
async fn test_router_laya_down_degrades_to_llm_lane() {
    // Connection-refused URL: the whole fast lane must be invisible.
    let (app, _db) =
        test_helpers::TestApp::with_laya_config(laya_config("http://127.0.0.1:9".to_string()))
            .await;
    let api_key = register_and_login(&app).await;
    seed_router_profiles(&app, &api_key).await;

    let resp = app
        .post("/router/message")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "does the build still pass"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 502, "laya down must not break routing");
}

// ============================================
// POST /router/ask (quick chat — ask-class, no session)
// ============================================

/// Spawn an in-process fake OpenAI-compatible provider answering
/// every `POST {base}/chat/completions` with `content` as the message
/// content. Returns its `/v1` base URL.
fn spawn_fake_provider(content: &'static str) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind fake provider");
    let addr = listener.local_addr().expect("fake provider addr");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0u8; 65536];
            let _ = stream.read(&mut buf);
            let body = format!(
                "{{\"choices\":[{{\"message\":{{\"role\":\"assistant\",\"content\":{}}}}}]}}",
                serde_json::to_string(content).unwrap()
            );
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });
    format!("http://{addr}/v1")
}

/// Seed profiles for `/router/ask`: the classifier profile (dead
/// base_url unless supplied) + one "lab" project profile whose
/// base_url points at the fake answer provider.
async fn seed_ask_profiles(app: &test_helpers::TestApp, api_key: &str, router_base: &str, lab_base: &str) {
    for (name, base) in [("message-router", router_base), ("lab", lab_base)] {
        let resp = app
            .post("/profiles")
            .header("X-API-Key", api_key)
            .json(&json!({
                "name": name,
                "provider": "proxy",
                "model": "test-model",
                "working_dir": format!("/tmp/ask-test-{name}"),
                "base_url": base,
                "api_key": "test",
                "description": if name == "lab" { Some("Proxmox gitops lab: CTs, PBS, layad") } else { None::<&str> },
            }))
            .send()
            .await
            .unwrap();
        assert!(resp.status() < 300, "seed {name}: {}", resp.status());
    }
}

#[tokio::test]
async fn test_ask_requires_auth() {
    let (app, _db) = create_test_app().await;
    let resp = app
        .post("/router/ask")
        .json(&json!({"content": "hi"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn test_ask_empty_content_400() {
    let (app, _db) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    let resp = app
        .post("/router/ask")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "   "}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn test_ask_laya_pick_answers_inline_and_labels_decision() {
    // laya commits "lab" (p0); the answer completion is served by the
    // fake provider wired as lab's base_url. No session may exist
    // afterwards, and the routing_decisions row (session NULL) must
    // be confirmable — that's the 👍/👎 fit-corpus loop.
    let laya_url = spawn_fake_laya(
        r#"{"model":"laya-test","answers":{"project":{"type":"choice","choice":"p0","confidence":0.97}},"usage":{}}"#,
    );
    let provider = spawn_fake_provider("layad listens on 8321.");
    let (app, _db) = test_helpers::TestApp::with_laya_config(laya_config(laya_url)).await;
    let api_key = register_and_login(&app).await;
    seed_ask_profiles(&app, &api_key, "http://localhost:1/v1", &provider).await;

    let resp = app
        .post("/router/ask")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "what port does layad listen on?"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "ask must answer inline");
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["answer"], "layad listens on 8321.");
    assert_eq!(body["profile_name"], "lab");
    assert_eq!(body["lane"], "laya_profile");
    let decision_id = body["decision_id"].as_str().expect("decision_id present");

    // 👎 — the decision is judgeable (session-less ask decision).
    let c = app
        .post(&format!("/router/decision/{decision_id}/confirm"))
        .header("X-API-Key", &api_key)
        .json(&json!({"correct": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(c.status(), 200, "ask decision must be confirmable");
}

#[tokio::test]
async fn test_ask_falls_back_to_router_model_unscoped() {
    // No laya (abstain by absence); the classifier shares the router
    // profile's provider, whose canned non-JSON answer cannot parse
    // as a routing decision → ask_default, answered unscoped.
    let provider = spawn_fake_provider("42");
    let (app, _db) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    seed_ask_profiles(&app, &api_key, &provider, "http://localhost:1/v1").await;

    let resp = app
        .post("/router/ask")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "random trivia question"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["answer"], "42");
    assert_eq!(body["lane"], "ask_default");
    assert_eq!(body["profile_name"], "message-router");
}

#[tokio::test]
async fn test_ask_no_project_profiles_404() {
    let (app, _db) = create_test_app().await;
    let api_key = register_and_login(&app).await;
    seed_ask_profiles(&app, &api_key, "http://localhost:1/v1", "http://localhost:1/v1").await;
    // delete the only project profile ("lab")
    let profiles: serde_json::Value = app
        .get("/profiles")
        .header("X-API-Key", &api_key)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = profiles
        .as_array()
        .or_else(|| profiles.get("profiles").and_then(|v| v.as_array()))
        .expect("profiles list shape");
    let lab = arr.iter().find(|p| p["name"] == "lab").expect("lab seeded");
    let id = lab["id"].as_str().unwrap().to_string();
    let d = app
        .delete(&format!("/profiles/{id}"))
        .header("X-API-Key", &api_key)
        .send()
        .await
        .unwrap();
    assert!((200..300).contains(&d.status()), "delete lab: {}", d.status());

    let resp = app
        .post("/router/ask")
        .header("X-API-Key", &api_key)
        .json(&json!({"content": "anything"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404, "no accessible project profile → 404");
}
