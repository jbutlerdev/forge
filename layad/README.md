# layad — the lab's System-One decision endpoint

`layad` is **not a codebase; it is a deployment shape**. It runs
[`laya`](https://huggingface.co/convaiinnovations/laya) — an open
(Apache-2.0) non-autoregressive System-1 *decision* model — as a
long-lived HTTP service using laya's own built-in server
(`laya/serve.py`), which speaks the **TypeSafe Jev `/v1/systemone`
wire protocol**: the same protocol vLLM Semantic Router's SystemOne
signals speak. One endpoint, two consumers:

```
                         ┌─────────────────────────────┐
  forge /router/message ─┤                             │
  (routing.rs fast lane) │  layad = `python -m         │
                         │   laya.serve`               │
  vllm-sr recipes ───────┤   POST /v1/systemone        │
  (remote System One     │   POST /v1/systemone/batch  │
   deployment, later)    │   GET  /health              │
                         └─────────────────────────────┘
```

Why this replaces part of the embedding chain: forge's router used to
answer "does this message continue session X?" and "which project is
this?" with (a) a Qwen3 reranker driven as an LLM judge over
`/v1/chat/completions` and (b) an LLM asked to emit JSON — uncalibrated
thresholds, generation latency, parse failures. laya answers the same
questions in **one forward pass (~33 ms) with calibrated
probabilities**, an `abstain` flag, and a conformal `prediction_set`;
it never generates text, so there is nothing to parse and nothing to
hallucinate. Forge gates on laya's `route` head (`auto` only) plus a
minimum probability (`FORGE_LAYA_AUTO_PROB`), and **falls back to the
old lanes on any abstention or error** — layad being down is a
no-op, never an outage.

Embedding *retrieval* (Qwen3-Embedding top-K recall) stays: laya is a
decision model, not a retriever. See `docs/ROUTING.md` in the lab repo
for the full lane map and rollout gates.

## Deploy (live: pve-alc CT 212, 10.10.199.161)

**Deployed 2026-11-29** as hand-managed Proxmox CT 212 on the **pve-alc**
node (Apple Silicon → Debian 13 **arm64**, `10.10.199.161:8321`). The
full creation record + field findings (arm64 torch CUDA trap → cpu-index,
6 GB memory floor for the load peak, alias-vs-Hub-id) are in the lab
repo's **`ct/layad/README.md`**; `ct/layad/provision-debian.sh` is the
day-to-day installer (it converges this package's unit + env layout).
The manual recipe below remains the from-scratch reference for any other
host.

```bash
# on the host
python3 -m venv /opt/layad/venv
/opt/layad/venv/bin/pip install "laya[serve]"   # pulls torch + transformers
# first model download (weights are Apache-2.0, from the Hub):
/opt/layad/venv/bin/python -c "from laya import Agent; Agent('convaiinnovations/laya')"

# secrets are host-local (like every other lab daemon):
sudo tee /etc/layad/layad.env >/dev/null <<'ENV'
LAYA_PORT=8321
LAYA_API_KEY=<openssl rand -hex 24>
# NOTE the vocabulary: LAYA_DEFAULT_MODEL takes the server's registered
# ALIAS (`laya`, `multilingual`, `typed-decisions`), NOT the Hub repo id
# — `Agent()` in Python takes `convaiinnovations/laya`, the server
# crash-loops on it.
LAYA_DEFAULT_MODEL=laya
LAYA_AUTO_TASK=0
LAYA_LOG_LEVEL=info
ENV
sudo chmod 600 /etc/layad/layad.env

sudo cp layad.service /etc/systemd/system/layad.service
sudo systemctl daemon-reload && sudo systemctl enable --now layad
curl -s http://<host>:8321/health
```

`layad.service` runs it as
`ExecStart=/opt/layad/venv/bin/python -m laya.serve` with
`EnvironmentFile=/etc/layad/layad.env`. Pick a port that does not
collide on the host (`:8080` is llama-server, `:8200` is visalgo-svc;
`8321` is free).

## Point forge at it

On the forge host (`/etc/forge/forge.env`, then restart `forge-api`
via a normal deploy — never a bare second instance):

```
FORGE_LAYA_URL=http://<layad-host>:8321
FORGE_LAYA_API_KEY=<same as LAYA_API_KEY>
FORGE_LAYA_AUTO_PROB=0.90        # fast-lane commit threshold
FORGE_LAYA_TIMEOUT_MS=2500       # beyond this, fall back, don't stall voice
```

Unset `FORGE_LAYA_URL` = the fast lane is invisible (pre-laya behavior,
byte-for-byte). Rollout order and the metrics that gate each step are
in the lab repo's `docs/ROUTING.md`.

## Smoke test

```bash
LAYAD_URL=http://<host>:8321 LAYAD_KEY=<key> ./smoke_test.py
```

Checks `/health`, a `noul` question, a `choice` question (with an
`other` option), the `auto_prob` gate on an ambiguous input, and
bearer-key rejection. Exits non-zero on any miss — safe to cron.

## The fit corpus (continuous learning, the open way)

The rollout's compounding asset: every `POST /router/message` records
a `routing_decisions` row (lane, confidence, reason); every TTS
routing receipt you correct by voice, plus every
`POST /router/decision/:id/confirm {correct}`, labels it. `fit_export.py`
pulls the labeled rows from forge's Postgres into the JSONL that
laya's calibration tooling consumes:

```bash
FORGE_DB_URL=postgres://... python3 fit_export.py --out labeled.jsonl
# then, on the layad box:
/opt/layad/venv/bin/python -c "
from laya import Agent
from laya.calibrate import records_from_labeled
a = Agent('convaiinnovations/laya')
recs = records_from_labeled('labeled.jsonl')   # see laya.calibrate docstring
print(a.fit_temperatures(recs, compute_ece=True))
"
```

~300 confirmed answers is where the published numbers start to move
(34 s on 8 CPU threads; no GPU required). Re-ship the calibrated
agent by restarting layad with the fitted checkpoint/temperature file.
(Commercial "continuous learning" from Embedding Space is **not**
part of this loop — this uses only the Apache-2.0 package.)

## vllm-sr attachment (later phase)

Because the wire protocol is SystemOne, a vLLM Semantic Router
deployment binds this same endpoint as a remote System One deployment
(`global.model_catalog.deployments` → a systemone entry pointing at
layad) instead of the hosted Jev API, keeping decisions on-prem.
Validate the exact attach-config against
`vllm-sr.ai/docs/system-one/deploy/deployments/` at spike time; the
lab-side starter recipe lives in the lab repo at
`services/vllm-sr/config.yaml`.

## Files

| file | what |
|---|---|
| `layad.service` | systemd unit (`python -m laya.serve`, EnvironmentFile) |
| `layad.env.example` | env template (`LAYA_PORT`, `LAYA_API_KEY`, models) |
| `smoke_test.py` | stdlib-only endpoint test (health, noul, choice, auth) |
| `fit_export.py` | forge `routing_decisions` → labeled JSONL for `agent.fit_temperatures` |
