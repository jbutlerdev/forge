-- 036: routing decisions (voice/router observability + laya fit corpus)
--
-- Every POST /router/message records WHERE it sent the message and
-- which lane decided it (cache | laya_session | laya_profile |
-- semantic | llm). Two consumers:
--
--   1. Ops/observability — "why did my voice message land there?"
--      (the TTS receipt quotes the same reason).
--   2. The laya fit corpus — POST /router/decision/:id/confirm marks
--      a decision right/wrong; `layad/fit.py` exports (state, answer)
--      records from confirmed rows to `agent.fit`/calibrate the laya
--      decision head on lab traffic. Confirmed-correct rows are the
--      labeled data the continuous-learning loop feeds on.

CREATE TABLE IF NOT EXISTS routing_decisions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- The authenticated caller (tenancy: confirms are owner-or-admin).
    user_id     UUID,
    -- The routed utterance (kept verbatim — this is the fit corpus).
    content     TEXT NOT NULL,
    -- Which lane committed the decision: cache | laya_session |
    -- laya_profile | semantic | llm.
    lane        TEXT NOT NULL,
    session_id  UUID,
    profile_id  UUID,
    -- The deciding lane's confidence (NULL for lanes without one).
    confidence  DOUBLE PRECISION,
    -- Human-readable why (the router's `reason`).
    reason      TEXT,
    -- NULL = unjudged; set by POST /router/decision/:id/confirm.
    confirmed   BOOLEAN
);

CREATE INDEX IF NOT EXISTS idx_routing_decisions_created
    ON routing_decisions (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_routing_decisions_confirmed
    ON routing_decisions (confirmed) WHERE confirmed IS NOT NULL;
