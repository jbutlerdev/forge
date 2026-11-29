#!/usr/bin/env python3
"""fit_export.py — forge's confirmed routing decisions → laya fit corpus.

The rollout's compounding asset. Every `POST /router/message` lands a
`routing_decisions` row (migration 036); every
`POST /router/decision/:id/confirm {correct}` labels it. This script
exports the LABELED rows to the JSONL that laya's calibration tooling
consumes (`laya.calibrate.records_from_labeled` →
`Agent.fit_temperatures`), i.e. the open-source half of the
continuous-learning loop:

    FORGE_DB_URL=postgres://forge:***@10.10.199.29/forge \
        python3 fit_export.py --out labeled.jsonl [--limit 5000]

Each output line (one per labeled decision):

    {"state": "<utterance>",
     "answers": {"project": {"choice": "p3"}}        # confirmed-correct
     "meta": {"lane": "...", "confidence": 0.93, "created_at": "..."}}

For `laya_session` lanes the export pairs the utterance with the
routed session's stored summary (session_embeddings) as the noul
question context, matching what the router asked at decide time.

Read-only against Postgres; run it anywhere with a read grant. After
exporting, fit + restart layad per README ("The fit corpus").
"""
import argparse
import json
import os
import sys

try:
    import psycopg2  # type: ignore
    import psycopg2.extras
except ImportError:  # pragma: no cover
    sys.exit("fit_export.py needs psycopg2: pip install psycopg2-binary")

ROW_SQL = """
SELECT d.id, d.content, d.lane, d.confidence, d.created_at,
       d.session_id, p.name AS profile_name,
       (SELECT s.summary FROM session_embeddings s WHERE s.session_id = d.session_id) AS session_summary
  FROM routing_decisions d
  LEFT JOIN profiles p ON p.id = d.profile_id
 WHERE d.confirmed IS NOT NULL
 ORDER BY d.created_at DESC
 LIMIT %s
"""

ROW_SQL_UNJUDGED = ROW_SQL.replace("d.confirmed IS NOT NULL", "TRUE")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="labeled.jsonl", help="output JSONL path")
    ap.add_argument("--limit", type=int, default=5000)
    ap.add_argument(
        "--include-unjudged",
        action="store_true",
        help="also export unjudged rows with label=null (useful for the review queue, not for fitting)",
    )
    args = ap.parse_args()

    dsn = os.environ.get("FORGE_DB_URL")
    if not dsn:
        sys.exit("set FORGE_DB_URL=postgres://... (read-only grant is enough)")

    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(ROW_SQL_UNJUDGED if args.include_unjudged else ROW_SQL, (args.limit,))
            rows = cur.fetchall()
    finally:
        conn.close()

    written = 0
    with open(args.out, "w", encoding="utf-8") as out:
        for r in rows:
            record = {
                "state": r["content"],
                "answers": {},
                "meta": {
                    "id": str(r["id"]),
                    "lane": r["lane"],
                    "confidence": r["confidence"],
                    "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                    "confirmed": r["confirmed"],
                },
            }
            if r["lane"] in ("laya_profile", "llm", "cache") and r["profile_name"]:
                record["answers"]["project"] = {"choice": r["profile_name"]}
            elif r["lane"] == "laya_session" and r["session_summary"]:
                # Match the question the router actually asked.
                record["answers"]["s0"] = {
                    "type": "noul",
                    "context": r["session_summary"],
                    "noul": bool(r["confirmed"]),
                }
            if not record["answers"]:
                continue
            out.write(json.dumps(record, ensure_ascii=False) + "\n")
            written += 1

    print(f"wrote {written} labeled record(s) → {args.out}")
    if written < 300:
        print(
            "note: published laya gains start around ~300 confirmed answers per template; "
            "keep collecting receipts/confirmations before re-fitting."
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
