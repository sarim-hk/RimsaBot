"""Operator-only round-trip check for the restream stats capture.

Writes one synthetic relay, reads it back, then deletes it. Run from the repo
root with the project venv:

    python -m scripts.stats_check

Nothing in the bot exposes this, and no secrets are printed.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from utils.stats import StatsStore  # noqa: E402


def main() -> int:
    cfg = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))
    store = StatsStore.from_config(cfg)
    if store is None:
        print("stats are disabled: STATS_DB_HOST, STATS_DB_USER and STATS_DB_NAME are required")
        return 1

    tracker = store.begin_relay(
        guild_id=1,
        source_channel_id=2,
        dest_channel_id=3,
        target_user_id=999_000_000_000_000_001,
        started_by=4,
    )
    tracker.stream_join([101, 102])
    tracker.call_join([101, 102, 103])
    time.sleep(0.2)
    tracker.heartbeat()
    tracker.stream_leave(101)
    tracker.call_leave(103)
    tracker.end("stats check")
    store.close(10.0)

    conn = pymysql.connect(
        host=str(cfg["STATS_DB_HOST"]),
        port=int(cfg.get("STATS_DB_PORT") or 3306),
        user=str(cfg["STATS_DB_USER"]),
        password=str(cfg.get("STATS_DB_PASSWORD") or ""),
        database=str(cfg["STATS_DB_NAME"]),
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=5,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, target_user_id, started_at_ms, ended_at_ms, end_reason "
                "FROM relays WHERE id = %s",
                (tracker.relay_id,),
            )
            relay = cur.fetchone()
            cur.execute(
                "SELECT user_id, kind, joined_at_ms, left_at_ms "
                "FROM viewer_sessions WHERE relay_id = %s ORDER BY id",
                (tracker.relay_id,),
            )
            viewers = cur.fetchall()
            cur.execute("DELETE FROM viewer_sessions WHERE relay_id = %s", (tracker.relay_id,))
            cur.execute("DELETE FROM relays WHERE id = %s", (tracker.relay_id,))
    finally:
        conn.close()

    print("relay:", relay)
    print("viewers:")
    for row in viewers:
        print(" ", row)

    # 2 stream joins + 3 call joins = 5 interval rows.
    ok = relay is not None and len(viewers) == 5
    print("OK" if ok else "UNEXPECTED ROWS")
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
