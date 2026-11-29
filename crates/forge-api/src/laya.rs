//! Laya System-One client for the semantic message router.
//!
//! [Laya](https://huggingface.co/convaiinnovations/laya) is an open
//! (Apache-2.0) non-autoregressive System-1 *decision* model: it takes a
//! state (text) plus typed questions and answers them in a single
//! forward pass with calibrated probabilities, an `abstain` flag, and a
//! conformal `prediction_set`. It never generates text — so unlike the
//! LLM-classification fallback there is nothing to parse and nothing to
//! hallucinate.
//!
//! The server speaks the TypeSafe Jev `/v1/systemone` wire protocol
//! (identical to the protocol vLLM Semantic Router's SystemOne signals
//! speak), so the same `laya serve` endpoint can serve forge directly
//! today and sit behind a vllm-sr deployment later without a client
//! change. See `docs/ROUTING.md` in the lab repo for the rollout plan.
//!
//! ## Config (env, read once at startup like `EmbeddingConfig`)
//!
//! - `FORGE_LAYA_URL` (default: empty — laya lane DISABLED) — base URL
//!   of the `laya serve` endpoint (e.g. `http://10.10.199.146:8321`).
//! - `FORGE_LAYA_API_KEY` (default: empty — no bearer sent) — must
//!   match the server's `LAYA_API_KEY` when set.
//! - `FORGE_LAYA_TIMEOUT_MS` (default 2500) — per-call HTTP timeout.
//!   Decisions are ~33 ms of inference; anything slower than a few
//!   seconds means the server is unhealthy and the router should fall
//!   back to the existing lanes, not stall the voice loop.
//! - `FORGE_LAYA_AUTO_PROB` (default 0.90) — minimum confidence for the
//!   fast lane to act without review. The router only acts on answers
//!   that are `accepted()` (see [`Answer::accepted`]).
//!
//! Like embeddings, the lane degrades gracefully: with the URL unset,
//! laya errors, or a laya abstention, routing falls through to the
//! existing reranker + LLM-classification path unchanged.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Config resolved from env at startup; stored in `AppState`.
#[derive(Debug, Clone)]
pub struct LayaConfig {
    pub url: String,
    pub api_key: String,
    pub timeout_ms: u64,
    pub auto_prob: f64,
}

impl Default for LayaConfig {
    fn default() -> Self {
        Self {
            url: std::env::var("FORGE_LAYA_URL").unwrap_or_default(),
            api_key: std::env::var("FORGE_LAYA_API_KEY").unwrap_or_default(),
            timeout_ms: std::env::var("FORGE_LAYA_TIMEOUT_MS")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(2500),
            auto_prob: std::env::var("FORGE_LAYA_AUTO_PROB")
                .ok()
                .and_then(|s| s.parse().ok())
                .filter(|p: &f64| (0.0..=1.0).contains(p))
                .unwrap_or(0.90),
        }
    }
}

/// Fast-lane disabled when no URL is configured.
pub fn enabled(config: &LayaConfig) -> bool {
    !config.url.trim().is_empty()
}

// ============================================
// /v1/systemone wire types
// ============================================

/// A typed question. Types (mirroring the SystemOne schema):
/// `noul` (P(yes) for `instructions`), `choice` (exactly one of
/// `choices`), `score`, `set`. The router uses `noul` and `choice`.
#[derive(Debug, Clone, Serialize)]
pub struct Question {
    #[serde(rename = "type")]
    pub qtype: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub choices: Option<Vec<Choice>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Choice {
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl Question {
    pub fn noul(instructions: impl Into<String>) -> Self {
        Self {
            qtype: "noul".to_string(),
            instructions: Some(instructions.into()),
            choices: None,
        }
    }

    pub fn choice(
        instructions: impl Into<String>,
        choices: impl IntoIterator<Item = (String, Option<String>)>,
    ) -> Self {
        Self {
            qtype: "choice".to_string(),
            instructions: Some(instructions.into()),
            choices: Some(
                choices
                    .into_iter()
                    .map(|(key, description)| Choice { key, description })
                    .collect(),
            ),
        }
    }
}

/// One answer. Deserialized defensively: the strict Jev projection
/// carries `{type, choice|noul|score, confidence, probabilities}` and
/// laya's extended payload adds `answer_confidence`, an `action` head,
/// `abstain`, `route`, `prediction_set`, and a root `routing` report.
/// Older/newer servers may carry any subset — everything is optional
/// and absence means "not accepted" (fall back), never "act".
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Answer {
    #[serde(rename = "type", default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub choice: Option<String>,
    #[serde(default)]
    pub noul: Option<bool>,
    #[serde(default)]
    pub confidence: Option<f64>,
    #[serde(default)]
    pub answer_confidence: Option<f64>,
    #[serde(default)]
    pub probabilities: Option<HashMap<String, f64>>,
    #[serde(default)]
    pub abstain: Option<bool>,
    /// laya's `route` head: "auto" | "review" (when absent we infer
    /// from abstain + confidence + prediction_set).
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub prediction_set: Option<Vec<String>>,
    /// Free-form extras (action head, legend, …) — ignored, kept via
    /// skip to avoid strict-mode breakage on unknown fields.
    #[serde(default, skip_serializing)]
    pub extra: HashMap<String, Value>,
}

impl Answer {
    /// Best available calibrated probability for this answer.
    pub fn prob(&self) -> f64 {
        if let Some(p) = self.answer_confidence {
            return p;
        }
        if let Some(c) = self.confidence {
            return c;
        }
        match (self.kind.as_deref(), &self.probabilities) {
            (Some("choice"), Some(probs)) => {
                match self.choice.as_deref().and_then(|k| probs.get(k)) {
                    Some(p) => *p,
                    None => probs.values().cloned().fold(0.0f64, f64::max),
                }
            }
            (Some("noul"), Some(probs)) => probs.get("yes").copied().unwrap_or(0.0),
            _ => 0.0,
        }
    }

    /// True when the answer is a committed YES (noul) — laya answered
    /// affirmatively.
    pub fn yes(&self) -> bool {
        self.noul.unwrap_or(false)
    }

    /// The fast-lane gate: laya's own guidance is "gate on `route`,
    /// never on a confidence number" — with the route head present we
    /// require `auto`; when absent we approximate (no abstain, single
    /// prediction-set member) AND require prob >= `min_prob`.
    pub fn accepted(&self, min_prob: f64) -> bool {
        if self.abstain.unwrap_or(false) {
            return false;
        }
        match self.route.as_deref() {
            Some("auto") => {}
            Some("review") => return false,
            _ => {
                // No route head: approximate it. A prediction_set with
                // more than one member means the input is ambiguous —
                // that is a review, not an auto.
                if let Some(set) = &self.prediction_set {
                    if set.len() > 1 {
                        return false;
                    }
                }
            }
        }
        self.prob() >= min_prob
    }
}

#[derive(Debug, Deserialize)]
struct SystemOneResponse {
    #[serde(default)]
    answers: HashMap<String, Answer>,
}

/// POST /v1/systemone — one request, all questions answered in one
/// forward pass. Returns the answers map keyed by question id.
pub async fn decide(
    config: &LayaConfig,
    state: &str,
    questions: &HashMap<String, Question>,
) -> Result<HashMap<String, Answer>, String> {
    let url = format!("{}/v1/systemone", config.url.trim_end_matches('/'));
    let body = serde_json::json!({ "state": state, "questions": questions });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_millis(config.timeout_ms))
        .build()
        .map_err(|e| format!("laya http client: {e}"))?;
    let mut req = client.post(&url).json(&body);
    if !config.api_key.is_empty() {
        req = req.bearer_auth(&config.api_key);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("laya request failed: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(format!(
            "laya returned {status}: {}",
            crate::api::routing::truncate_report(&body, 300)
        ));
    }
    let parsed: SystemOneResponse = resp
        .json()
        .await
        .map_err(|e| format!("laya response parse failed: {e}"))?;
    Ok(parsed.answers)
}

// ============================================
// High-level router decisions
// ============================================

/// Ask laya which (if any) of the candidate sessions the message
/// continues. One batched `/v1/systemone` call: one `noul` question
/// per candidate. Returns the best ACCEPTED (session, prob) or `None`
/// (no commit / laya down / abstained) — `None` always means "fall
/// back to the next lane", never an error.
pub async fn session_match(
    config: &LayaConfig,
    message: &str,
    candidates: &[(Uuid, String)],
) -> Option<(Uuid, f64)> {
    if candidates.is_empty() {
        return None;
    }
    let mut questions = HashMap::new();
    let mut key_to_session = HashMap::new();
    for (i, (sid, summary)) in candidates.iter().enumerate() {
        let key = format!("s{i}");
        questions.insert(
            key.clone(),
            Question::noul(format!(
                "Earlier conversation: \"{}\" Does the USER MESSAGE below continue or follow up on that same conversation?",
                summary.chars().take(300).collect::<String>()
            )),
        );
        key_to_session.insert(key, *sid);
    }
    let answers = decide(config, message, &questions).await.ok()?;
    let mut best: Option<(Uuid, f64)> = None;
    for (key, answer) in answers {
        if !answer.accepted(config.auto_prob) || !answer.yes() {
            continue;
        }
        let Some(sid) = key_to_session.get(&key) else {
            continue;
        };
        let prob = answer.prob();
        if best.map(|(_, p)| prob > p).unwrap_or(true) {
            best = Some((*sid, prob));
        }
    }
    best
}

/// Ask laya which project/profile (if any) a NEW-topic message
/// belongs to. A `choice` question over the profile keys plus an
/// explicit `other` option (SystemOne guidance: prefer one choice
/// with `other` over several noul questions). `other`, abstention, or
/// a low-confidence answer all return `None` → fall back to LLM
/// classification.
pub async fn profile_pick(
    config: &LayaConfig,
    message: &str,
    profiles: &[(String, String, Option<String>)], // (key, name, description)
) -> Option<(String, f64)> {
    if profiles.is_empty() {
        return None;
    }
    let mut choices: Vec<(String, Option<String>)> = profiles
        .iter()
        .map(|(key, name, desc)| {
            let description = match desc {
                Some(d) if !d.trim().is_empty() => Some(format!("{name}: {d}")),
                _ => Some(name.clone()),
            };
            (key.clone(), description)
        })
        .collect();
    choices.push((
        OTHER_KEY.to_string(),
        Some("None of the above — this is a genuinely new kind of request".to_string()),
    ));
    let mut questions = HashMap::new();
    questions.insert(
        "project".to_string(),
        Question::choice(
            "Which project should handle the USER MESSAGE below?",
            choices,
        ),
    );
    let answers = decide(config, message, &questions).await.ok()?;
    let answer = answers.get("project")?;
    if !answer.accepted(config.auto_prob) {
        return None;
    }
    let pick = answer.choice.as_deref()?;
    if pick == OTHER_KEY {
        return None;
    }
    Some((pick.to_string(), answer.prob()))
}

/// The reserved choice key meaning "no profile fits".
pub const OTHER_KEY: &str = "other";

// ============================================
// Routing-decision cache (layer 1 of the semantic-cache plan)
// ============================================

/// In-memory cache of routing decisions: voice traffic repeats
/// relentlessly, and a repeat routing costs zero model calls when the
/// cache hits. Cache keys MUST include a fingerprint of the routable
/// session set (a new/deleted session changes the right answer), and
/// only decisions from committed lanes are stored.
#[derive(Debug, Clone)]
pub struct CachedDecision {
    pub session_id: Uuid,
    pub profile_id: Uuid,
    pub lane: &'static str,
    pub confidence: f64,
    pub reason: String,
}

#[derive(Debug, Clone)]
struct CacheEntry {
    at: Instant,
    decision: CachedDecision,
}

pub struct DecisionCache {
    entries: HashMap<String, CacheEntry>,
    ttl: Duration,
    cap: usize,
}

impl DecisionCache {
    pub fn new(ttl: Duration, cap: usize) -> Self {
        Self {
            entries: HashMap::new(),
            ttl,
            cap,
        }
    }

    pub fn get(&mut self, key: &str) -> Option<CachedDecision> {
        match self.entries.get(key) {
            Some(entry) if entry.at.elapsed() < self.ttl => Some(entry.decision.clone()),
            Some(_) => {
                self.entries.remove(key);
                None
            }
            None => None,
        }
    }

    pub fn insert(&mut self, key: String, decision: CachedDecision) {
        // Bound the map: on overflow drop the oldest entry (routing
        // traffic is heavily reused, so true LRU pressure is rare).
        if self.entries.len() >= self.cap && !self.entries.contains_key(&key) {
            if let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.at)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest_key);
            }
        }
        self.entries.insert(
            key,
            CacheEntry {
                at: Instant::now(),
                decision,
            },
        );
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// Normalize an utterance for cache keying: lowercase, collapse
/// whitespace, strip punctuation (STT adds commas and question marks
/// to the same underlying utterance on repeat passes).
pub fn normalize_for_cache(text: &str) -> String {
    text.to_lowercase()
        .chars()
        .filter(|c| !c.is_ascii_punctuation())
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Fold the routable-session fingerprint into a cache key.
pub fn cache_key(content: &str, session_fingerprint: &str) -> String {
    let normalized = normalize_for_cache(content);
    let mut key = String::with_capacity(normalized.len() + session_fingerprint.len() + 1);
    key.push_str(&normalized);
    key.push('\u{1}');
    key.push_str(session_fingerprint);
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(json: Value) -> Answer {
        serde_json::from_value(json).expect("answer deserializes")
    }

    #[test]
    fn noul_answer_prob_and_yes() {
        let a = answer(serde_json::json!({"type":"noul","noul":true,"confidence":0.97}));
        assert!(a.yes());
        assert!((a.prob() - 0.97).abs() < 1e-9);
        assert!(a.accepted(0.9));
        assert!(!a.accepted(0.99));
    }

    #[test]
    fn noul_no_abstains() {
        let a = answer(serde_json::json!({"type":"noul","noul":false,"confidence":0.98}));
        assert!(!a.yes());
    }

    #[test]
    fn choice_answer_prob_from_probabilities() {
        let a = answer(serde_json::json!({
            "type":"choice","choice":"p2",
            "probabilities":{"p0":0.05,"p1":0.05,"p2":0.85,"other":0.05}
        }));
        assert!((a.prob() - 0.85).abs() < 1e-9);
        assert!(a.accepted(0.8));
        assert!(!a.accepted(0.9));
    }

    #[test]
    fn answer_confidence_wins_over_confidence() {
        let a = answer(serde_json::json!({
            "type":"noul","noul":true,"confidence":0.5,"answer_confidence":0.95
        }));
        assert!((a.prob() - 0.95).abs() < 1e-9);
    }

    #[test]
    fn route_review_is_never_accepted() {
        let a = answer(serde_json::json!({
            "type":"noul","noul":true,"confidence":0.99,"route":"review"
        }));
        assert!(!a.accepted(0.5));
    }

    #[test]
    fn route_auto_accepted() {
        let a = answer(serde_json::json!({
            "type":"noul","noul":true,"confidence":0.95,"route":"auto"
        }));
        assert!(a.accepted(0.9));
    }

    #[test]
    fn ambiguous_prediction_set_is_review() {
        // No route head, two prediction-set members = ambiguous.
        let a = answer(serde_json::json!({
            "type":"choice","choice":"p1","confidence":0.99,
            "prediction_set":["p0","p1"]
        }));
        assert!(!a.accepted(0.9));
    }

    #[test]
    fn abstain_is_never_accepted() {
        let a = answer(serde_json::json!({
            "type":"noul","noul":true,"confidence":0.99,"abstain":true
        }));
        assert!(!a.accepted(0.5));
    }

    #[test]
    fn unknown_fields_tolerated() {
        let a = answer(serde_json::json!({
            "type":"noul","noul":true,"confidence":0.9,
            "action":{"head":"auto"},"routing":{"anything":true},"brand_new":1
        }));
        assert!(a.accepted(0.8));
    }

    #[test]
    fn normalize_folds_stt_noise() {
        assert_eq!(
            normalize_for_cache("  Fix   the Relay, BUG! "),
            "fix the relay bug"
        );
        assert_eq!(
            normalize_for_cache("Fix the relay bug"),
            "fix the relay bug"
        );
    }

    #[test]
    fn cache_key_folds_content_and_tracks_fingerprint() {
        let k1 = cache_key("Fix the RELAY bug.", "12:2026-01-01T00:00:00Z");
        let k2 = cache_key(" fix the relay bug ", "12:2026-01-01T00:00:00Z");
        let k3 = cache_key("fix the relay bug", "13:2026-01-01T00:00:00Z");
        assert_eq!(k1, k2);
        assert_ne!(k1, k3);
    }

    #[test]
    fn decision_cache_hit_miss_and_capacity() {
        let mut cache = DecisionCache::new(Duration::from_secs(60), 2);
        let d = CachedDecision {
            session_id: Uuid::new_v4(),
            profile_id: Uuid::new_v4(),
            lane: "laya",
            confidence: 0.95,
            reason: "test".to_string(),
        };
        cache.insert("a".into(), d.clone());
        assert!(cache.get("a").is_some());
        assert!(cache.get("b").is_none());
        cache.insert("b".into(), d.clone());
        cache.insert("c".into(), d.clone());
        assert_eq!(cache.len(), 2); // cap honored
    }

    #[test]
    fn decision_cache_ttl_expiry() {
        let mut cache = DecisionCache::new(Duration::from_millis(5), 8);
        let d = CachedDecision {
            session_id: Uuid::new_v4(),
            profile_id: Uuid::new_v4(),
            lane: "cache",
            confidence: 0.9,
            reason: "test".to_string(),
        };
        cache.insert("a".into(), d);
        assert!(cache.get("a").is_some());
        std::thread::sleep(Duration::from_millis(15));
        assert!(cache.get("a").is_none());
    }

    #[test]
    fn question_serde_shape() {
        let q = Question::choice("pick", [("p0".to_string(), Some("lab".to_string()))]);
        let json = serde_json::to_value(&q).unwrap();
        assert_eq!(json["type"], "choice");
        assert_eq!(json["choices"][0]["key"], "p0");
        assert_eq!(json["choices"][0]["description"], "lab");
        let n = Question::noul("does it?");
        let json = serde_json::to_value(&n).unwrap();
        assert_eq!(json["type"], "noul");
        assert!(json.get("choices").is_none());
    }

    #[test]
    fn enabled_requires_url() {
        let mut cfg = LayaConfig {
            url: String::new(),
            api_key: String::new(),
            timeout_ms: 2500,
            auto_prob: 0.9,
        };
        assert!(!enabled(&cfg));
        cfg.url = "http://example".into();
        assert!(enabled(&cfg));
    }
}
