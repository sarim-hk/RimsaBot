"""Viewer statistics capture for restreams (storage only).

Nothing here is exposed through Discord. Viewer intervals are written to
MariaDB by a daemon writer thread, so a slow or unreachable database can never
block or fail the relay itself: every call only enqueues work.

Two kinds of presence are recorded per relay:

    'stream'  opened the sender's Go Live (stream voice socket op11/op13)
    'call'    connected to the destination channel's voice call (channel
              voice socket op11/op13)
"""
from __future__ import annotations

import logging
import queue
import threading
import time
import uuid
from typing import Any, Iterable

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Schema

RELAY_TABLE = """
CREATE TABLE IF NOT EXISTS relays (
  id                 CHAR(36) NOT NULL PRIMARY KEY,
  guild_id           BIGINT UNSIGNED NOT NULL,
  source_channel_id  BIGINT UNSIGNED NOT NULL,
  dest_channel_id    BIGINT UNSIGNED NOT NULL,
  target_user_id     BIGINT UNSIGNED NOT NULL,
  started_by         BIGINT UNSIGNED NOT NULL,
  started_at_ms      BIGINT NOT NULL,
  ended_at_ms        BIGINT NULL,
  last_seen_ms       BIGINT NOT NULL,
  end_reason         VARCHAR(255) NULL,
  KEY idx_relays_started (started_at_ms),
  KEY idx_relays_target  (target_user_id, started_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

VIEWER_TABLE = """
CREATE TABLE IF NOT EXISTS viewer_sessions (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  relay_id      CHAR(36) NOT NULL,
  user_id       BIGINT UNSIGNED NOT NULL,
  kind          VARCHAR(8) NOT NULL,
  joined_at_ms  BIGINT NOT NULL,
  left_at_ms    BIGINT NULL,
  last_seen_ms  BIGINT NOT NULL,
  KEY idx_vs_relay (relay_id, kind),
  KEY idx_vs_user  (user_id, joined_at_ms),
  KEY idx_vs_open  (left_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

INSERT_RELAY = """
INSERT INTO relays
  (id, guild_id, source_channel_id, dest_channel_id, target_user_id,
   started_by, started_at_ms, ended_at_ms, last_seen_ms, end_reason)
VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, %s, NULL)
"""

INSERT_VIEWER = """
INSERT INTO viewer_sessions
  (relay_id, user_id, kind, joined_at_ms, left_at_ms, last_seen_ms)
VALUES (%s, %s, %s, %s, NULL, %s)
"""

UPDATE_VIEWER_LEAVE = """
UPDATE viewer_sessions SET left_at_ms = %s, last_seen_ms = %s
WHERE relay_id = %s AND user_id = %s AND kind = %s AND left_at_ms IS NULL
"""

UPDATE_RELAY_HEARTBEAT = "UPDATE relays SET last_seen_ms = %s WHERE id = %s"

UPDATE_VIEWERS_HEARTBEAT = """
UPDATE viewer_sessions SET last_seen_ms = %s
WHERE relay_id = %s AND left_at_ms IS NULL
"""

UPDATE_RELAY_END = """
UPDATE relays SET ended_at_ms = %s, last_seen_ms = %s, end_reason = %s
WHERE id = %s AND ended_at_ms IS NULL
"""

UPDATE_VIEWERS_END = """
UPDATE viewer_sessions SET left_at_ms = %s, last_seen_ms = %s
WHERE relay_id = %s AND left_at_ms IS NULL
"""

DELETE_RELAY = "DELETE FROM relays WHERE id = %s"
DELETE_VIEWERS = "DELETE FROM viewer_sessions WHERE relay_id = %s"

# A previous process may have been killed mid-relay. Close its rows at the
# last heartbeat rather than pretending they ran until now. Only run once per
# process: re-running on a reconnect would close the *current* relay.
RECOVER_VIEWERS = "UPDATE viewer_sessions SET left_at_ms = last_seen_ms WHERE left_at_ms IS NULL"
RECOVER_RELAYS = """
UPDATE relays SET ended_at_ms = last_seen_ms, end_reason = 'bot_restart'
WHERE ended_at_ms IS NULL
"""

# Client-side disconnect codes that a reconnect can fix. Everything else is a
# bad statement and is dropped rather than retried forever.
CONNECTION_ERROR_CODES = {2002, 2003, 2005, 2006, 2013, 2026, 2055}

QUEUE_MAX = 10_000
WARN_INTERVAL = 30.0


def _now_ms() -> int:
    return int(time.time() * 1000)


def _user_id(raw: Any) -> int | None:
    try:
        uid = int(raw)
    except (TypeError, ValueError):
        return None
    return uid if uid > 0 else None


def _fmt_duration(ms: int) -> str:
    seconds = max(0, int(ms) // 1000)
    if seconds >= 3600:
        return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"
    if seconds >= 60:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds}s"


class StatsStore:
    """A MariaDB writer that never blocks its caller."""

    def __init__(self, *, host: str, port: int, user: str, password: str, database: str) -> None:
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._database = database

        self._queue: queue.Queue[tuple[str, tuple]] = queue.Queue(maxsize=QUEUE_MAX)
        self._stopping = threading.Event()
        self._dropped = 0
        self._last_warn = 0.0
        self._recovered = False
        self._logged_connect = False
        self._thread = threading.Thread(
            target=self._run, name="stats-writer", daemon=True
        )
        self._thread.start()

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> "StatsStore | None":
        host = str(cfg.get("STATS_DB_HOST") or "").strip()
        user = str(cfg.get("STATS_DB_USER") or "").strip()
        name = str(cfg.get("STATS_DB_NAME") or "").strip()
        if not (host and user and name):
            log.info("stats: MariaDB is not configured; viewer stats are disabled")
            return None
        try:
            port = int(cfg.get("STATS_DB_PORT") or 3306)
        except (TypeError, ValueError):
            port = 3306
        return cls(
            host=host,
            port=port,
            user=user,
            password=str(cfg.get("STATS_DB_PASSWORD") or ""),
            database=name,
        )

    # -- public API -------------------------------------------------------

    def begin_relay(
        self,
        *,
        guild_id: int,
        source_channel_id: int,
        dest_channel_id: int,
        target_user_id: int,
        started_by: int,
    ) -> "RelayStats":
        return RelayStats(
            self,
            guild_id=guild_id,
            source_channel_id=source_channel_id,
            dest_channel_id=dest_channel_id,
            target_user_id=target_user_id,
            started_by=started_by,
        )

    def close(self, timeout: float = 5.0) -> None:
        """Drain what can be drained, then stop the writer (best effort)."""
        if not self._thread.is_alive():
            return
        self._stopping.set()
        self._thread.join(timeout)
        if self._thread.is_alive():
            log.warning("stats: writer still busy at shutdown; exiting")
        if self._dropped:
            log.warning("stats: %d write(s) were dropped", self._dropped)

    # -- queueing ---------------------------------------------------------

    def _submit(self, sql: str, params: tuple) -> None:
        try:
            self._queue.put_nowait((sql, params))
        except queue.Full:
            self._dropped += 1
            if self._dropped == 1 or self._dropped % 100 == 0:
                log.warning("stats: write queue full; %d operation(s) dropped", self._dropped)

    # -- writer thread ----------------------------------------------------

    def _connect(self):
        import pymysql

        return pymysql.connect(
            host=self._host,
            port=self._port,
            user=self._user,
            password=self._password,
            database=self._database,
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=5,
            read_timeout=10,
            write_timeout=10,
        )

    def _run(self) -> None:
        try:
            import pymysql
        except ImportError:
            log.error("stats: PyMySQL is not installed; viewer stats are disabled")
            return

        conn = None
        item: tuple[str, tuple] | None = None
        backoff = 1.0

        while True:
            if item is None:
                try:
                    item = self._queue.get(timeout=0.5)
                except queue.Empty:
                    if self._stopping.is_set():
                        break
                    continue

            if conn is None:
                try:
                    conn = self._connect()
                    self._bootstrap(conn)
                    backoff = 1.0
                except Exception as exc:
                    conn = None
                    self._warn("connect", exc)
                    if self._stopping.is_set():
                        break
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 30.0)
                    continue

            sql, params = item
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, params)
                backoff = 1.0
                item = None
            except Exception as exc:
                code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else None
                retryable = (
                    isinstance(exc, pymysql.err.InterfaceError)
                    or code in CONNECTION_ERROR_CODES
                )
                self._close_conn(conn)
                conn = None
                if not retryable:
                    log.error("stats: MariaDB rejected a write and it was dropped: %s", exc)
                    item = None
                    continue
                self._warn("write", exc)
                if self._stopping.is_set():
                    break
                time.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

        self._close_conn(conn)

    def _bootstrap(self, conn) -> None:
        with conn.cursor() as cur:
            cur.execute(RELAY_TABLE)
            cur.execute(VIEWER_TABLE)
            if not self._recovered:
                cur.execute(RECOVER_VIEWERS)
                viewers = cur.rowcount
                cur.execute(RECOVER_RELAYS)
                relays = cur.rowcount
                self._recovered = True
                if viewers or relays:
                    log.info(
                        "stats: closed %d stale viewer row(s) and %d relay(s) from a previous run",
                        viewers, relays,
                    )
        if not self._logged_connect:
            self._logged_connect = True
            log.info("stats: connected to MariaDB %s:%s/%s", self._host, self._port, self._database)

    def _warn(self, what: str, exc: Exception) -> None:
        now = time.monotonic()
        if now - self._last_warn >= WARN_INTERVAL:
            self._last_warn = now
            log.warning(
                "stats: MariaDB %s failed (%s); retrying in the background, relay unaffected",
                what, type(exc).__name__,
            )

    @staticmethod
    def _close_conn(conn) -> None:
        if conn is None:
            return
        try:
            conn.close()
        except Exception:
            pass


class RelayStats:
    """In-memory view of one relay; every mutation is queued for the writer."""

    def __init__(
        self,
        store: StatsStore,
        *,
        guild_id: int,
        source_channel_id: int,
        dest_channel_id: int,
        target_user_id: int,
        started_by: int,
    ) -> None:
        self.store = store
        self.relay_id = str(uuid.uuid4())
        self.target_user_id = int(target_user_id)
        self.started_ms = _now_ms()
        self.closed = False
        self._open: dict[str, dict[int, int]] = {"stream": {}, "call": {}}
        self._seen = {"stream": set(), "call": set()}
        self._total_ms = {"stream": 0, "call": 0}

        store._submit(
            INSERT_RELAY,
            (
                self.relay_id,
                int(guild_id),
                int(source_channel_id),
                int(dest_channel_id),
                int(target_user_id),
                int(started_by),
                self.started_ms,
                self.started_ms,
            ),
        )

    # -- presence ---------------------------------------------------------

    def stream_join(self, user_ids: Iterable[Any]) -> None:
        self._join("stream", user_ids)

    def stream_leave(self, user_id: Any) -> None:
        self._leave("stream", user_id)

    def call_join(self, user_ids: Iterable[Any]) -> None:
        self._join("call", user_ids)

    def call_leave(self, user_id: Any) -> None:
        self._leave("call", user_id)

    def _join(self, kind: str, user_ids: Iterable[Any]) -> None:
        if self.closed:
            return
        now = _now_ms()
        for raw in user_ids or ():
            uid = _user_id(raw)
            if uid is None or uid in self._open[kind]:
                continue
            self._open[kind][uid] = now
            self._seen[kind].add(uid)
            self.store._submit(INSERT_VIEWER, (self.relay_id, uid, kind, now, now))

    def _leave(self, kind: str, raw: Any) -> None:
        if self.closed:
            return
        uid = _user_id(raw)
        if uid is None:
            return
        joined = self._open[kind].pop(uid, None)
        if joined is None:
            return
        now = _now_ms()
        self._total_ms[kind] += max(0, now - joined)
        self.store._submit(UPDATE_VIEWER_LEAVE, (now, now, self.relay_id, uid, kind))

    # -- lifecycle --------------------------------------------------------

    def heartbeat(self) -> None:
        if self.closed:
            return
        now = _now_ms()
        self.store._submit(UPDATE_RELAY_HEARTBEAT, (now, self.relay_id))
        self.store._submit(UPDATE_VIEWERS_HEARTBEAT, (now, self.relay_id))

    def end(self, reason: str) -> None:
        if self.closed:
            return
        self.closed = True
        now = _now_ms()
        for kind in ("stream", "call"):
            for joined in self._open[kind].values():
                self._total_ms[kind] += max(0, now - joined)
            self._open[kind].clear()

        self.store._submit(UPDATE_RELAY_END, (now, now, (reason or "ended")[:255], self.relay_id))
        self.store._submit(UPDATE_VIEWERS_END, (now, now, self.relay_id))
        log.info(
            "stats: relay %s target %s ended (%s): stream %d viewer(s)/%s, call %d member(s)/%s",
            self.relay_id,
            self.target_user_id,
            (reason or "ended")[:120],
            len(self._seen["stream"]),
            _fmt_duration(self._total_ms["stream"]),
            len(self._seen["call"]),
            _fmt_duration(self._total_ms["call"]),
        )

    def abandon(self, reason: str = "start failed") -> None:
        """Discard a relay that never became usable (e.g. the sender failed)."""
        if self.closed:
            return
        self.closed = True
        self.store._submit(DELETE_VIEWERS, (self.relay_id,))
        self.store._submit(DELETE_RELAY, (self.relay_id,))
        log.info("stats: discarded relay %s (%s)", self.relay_id, reason)
