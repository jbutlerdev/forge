#!/usr/bin/env python3
"""smoke_test.py — endpoint health for layad (stdlib only).

Exercises exactly what forge's router fast lane (and, later, vllm-sr)
relies on: /health, a `noul` question, a `choice` question with an
`other` option, and the bearer-key gate. Exits non-zero on any
failure, so it is cronable and usable from CI/deploy scripts.

Usage:
    LAYAD_URL=http://10.10.199.146:8321 LAYAD_KEY=<key> ./smoke_test.py
"""
import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("LAYAD_URL", "http://127.0.0.1:8321").rstrip("/")
KEY = os.environ.get("LAYAD_KEY", "")
TIMEOUT = float(os.environ.get("LAYAD_TIMEOUT", "15"))


def post(path: str, body: dict, key: str | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        URL + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    bearer = key if key is not None else KEY
    if bearer:
        req.add_header("Authorization", "Bearer " + bearer)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw}


def get(path: str) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(URL + path, timeout=TIMEOUT) as resp:
            body = resp.read().decode()
            try:
                return resp.status, json.loads(body)
            except json.JSONDecodeError:
                return resp.status, {"raw": body}
    except urllib.error.HTTPError as e:
        return e.code, {"raw": e.read().decode(errors="replace")}


failures: list[str] = []


def check(name: str, ok: bool, detail: str = ""):
    print(f"{'ok  ' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail and not ok else ""))
    if not ok:
        failures.append(name)


# 1. liveness
st, body = get("/health")
check("GET /health", st == 200, f"{st} {body}")

# 2. noul — the session-continuation question shape forge's fast lane A uses.
#    Live 0.5.7 answers `noul` as the calibrated P(true) FLOAT, not a bool.
st, body = post(
    "/v1/systemone",
    {
        "state": "and does the prune keep the last weekly snapshot?",
        "questions": {
            "continues": {
                "type": "noul",
                "instructions": "Earlier conversation: \"PBS retention: prune keeps 14 dailies, 4 weeklies, 6 monthlies.\" Does the USER MESSAGE below continue or follow up on that same conversation?",
            }
        },
    },
)
ans = (body.get("answers") or {}).get("continues") or {}
check(
    "POST /v1/systemone noul",
    st == 200
    and ans.get("type") == "noul"
    and isinstance(ans.get("noul"), (int, float))
    and 0.0 <= float(ans.get("noul", -1)) <= 1.0,
    f"{st} {body}",
)

# 3. choice — the project-picker shape fast lane B uses. The wire form
#    is `criteria` (label -> description dict); `other` must be an
#    explicit option.
st, body = post(
    "/v1/systemone",
    {
        "state": "bump the vzdump schedule to 01:00 and re-check the quiet window",
        "questions": {
            "project": {
                "type": "choice",
                "instructions": "Which project should handle the USER MESSAGE below?",
                "criteria": {
                    "p0": "lab: Proxmox gitops, CTs, PBS, nodes, daemons",
                    "p1": "forge: durable coding-agent platform, Rust axum API",
                    "other": "None of the above",
                },
            }
        },
    },
)
ans = (body.get("answers") or {}).get("project") or {}
check(
    "POST /v1/systemone choice",
    st == 200 and ans.get("type") == "choice" and ans.get("choice") in ("p0", "p1", "other"),
    f"{st} {body}",
)
# Calibration should be visible in one form or another (strict servers
# may only carry probabilities).
has_prob = (
    isinstance(ans.get("confidence"), (int, float))
    or isinstance(ans.get("answer_confidence"), (int, float))
    or isinstance(ans.get("probabilities"), dict)
)
check("choice answer carries a calibrated probability", has_prob, f"{body}")

# 4. auth gate: a wrong key must not be served (when a key is set).
if KEY:
    st, _ = post("/v1/systemone", {"state": "x", "questions": {"q": {"type": "noul", "instructions": "is this a test?"}}}, key="definitely-wrong")
    check("wrong bearer key rejected", st in (401, 403), f"got {st}")

if failures:
    print(f"\n{len(failures)} check(s) FAILED: {failures}")
    sys.exit(1)
print("\nall layad smoke checks passed")
