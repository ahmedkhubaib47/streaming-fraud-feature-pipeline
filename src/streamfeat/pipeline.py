"""Streaming fraud-feature pipeline with exactly-once sink semantics.

Design (runnable locally, no broker required):
- Append-only event log with idempotency keys; replays and duplicate
  deliveries are deduplicated by primary key, giving exactly-once effect
  at the sink even though delivery is at-least-once.
- Event-time processing with a watermark: events arriving later than the
  allowed lateness are routed to a dead-letter queue with a reason code,
  never silently dropped or double-counted.
- Schema evolution: v1 and v2 payment events are normalized through a
  versioned contract; contract violations go to the DLQ.
- Point-in-time-correct velocity features (counts/sums over trailing
  1h/24h windows, amount z-score vs trailing history) computed only from
  events with event_time <= current event_time.
- Backfill/replay: rebuilding features from the raw log reproduces the
  streaming result exactly (verified in tests), which is the property
  that makes incident recovery and model retraining safe.

Storage is SQLite (stdlib) so the whole system runs anywhere; the SQL
contracts (primary-key dedup, transactional batch commit, watermark table)
map directly onto Kafka + a transactional lakehouse sink in production.
"""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass, field

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_events(
  event_id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL,
  event_time REAL NOT NULL,
  amount REAL NOT NULL,
  schema_version INTEGER NOT NULL,
  payload TEXT NOT NULL,
  ingested_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS features(
  event_id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL,
  event_time REAL NOT NULL,
  cnt_1h INTEGER NOT NULL, sum_1h REAL NOT NULL,
  cnt_24h INTEGER NOT NULL, sum_24h REAL NOT NULL,
  amount_z REAL NOT NULL);
CREATE TABLE IF NOT EXISTS dlq(
  event_id TEXT, reason TEXT, payload TEXT, received_at REAL);
CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY, value REAL);
CREATE INDEX IF NOT EXISTS idx_raw_acct_time ON raw_events(account_id, event_time);
"""


@dataclass
class Pipeline:
    db_path: str = ":memory:"
    allowed_lateness_s: float = 900.0     # 15 minutes
    conn: sqlite3.Connection = field(init=False)
    stats: dict = field(default_factory=lambda: dict(
        received=0, accepted=0, duplicates=0, late=0, contract_violations=0))

    def __post_init__(self):
        self.conn = sqlite3.connect(self.db_path)
        self.conn.executescript(SCHEMA)
        self.conn.execute(
            "INSERT OR IGNORE INTO state VALUES('watermark', 0)")

    # ---- contract / schema evolution -------------------------------------
    @staticmethod
    def normalise(ev: dict) -> dict:
        v = ev.get("schema_version", 1)
        if v == 1:
            out = dict(event_id=ev["id"], account_id=ev["acct"],
                       event_time=float(ev["ts"]), amount=float(ev["amt"]),
                       schema_version=1)
        elif v == 2:
            out = dict(event_id=ev["event_id"], account_id=ev["account_id"],
                       event_time=float(ev["event_time"]),
                       amount=float(ev["amount"]["value"]),
                       schema_version=2)
        else:
            raise ValueError(f"unknown schema_version {v}")
        if out["amount"] < 0 or not out["account_id"] or not out["event_id"]:
            raise ValueError("contract violation: negative amount or empty key")
        return out

    @property
    def watermark(self) -> float:
        return self.conn.execute(
            "SELECT value FROM state WHERE key='watermark'").fetchone()[0]

    def _dlq(self, ev, reason):
        self.conn.execute("INSERT INTO dlq VALUES(?,?,?,?)",
                          (str(ev.get("event_id", ev.get("id", "?"))), reason,
                           json.dumps(ev, default=str), time.time()))

    # ---- ingest: at-least-once in, exactly-once effect -------------------
    def ingest_batch(self, events: list[dict]) -> dict:
        """One transaction per micro-batch: either the whole batch lands
        (raw + features + watermark) or none of it does."""
        before = dict(self.stats)
        with self.conn:  # atomic commit / rollback
            for ev in events:
                self.stats["received"] += 1
                try:
                    n = self.normalise(ev)
                except (KeyError, TypeError, ValueError) as e:
                    self.stats["contract_violations"] += 1
                    self._dlq(ev, f"contract: {e}")
                    continue
                if self.conn.execute(
                        "SELECT 1 FROM raw_events WHERE event_id=?",
                        (n["event_id"],)).fetchone():
                    self.stats["duplicates"] += 1
                    continue
                if n["event_time"] < self.watermark - self.allowed_lateness_s:
                    self.stats["late"] += 1
                    self._dlq(ev, "late beyond allowed lateness")
                    continue
                cur = self.conn.execute(
                    "INSERT OR IGNORE INTO raw_events VALUES(?,?,?,?,?,?,?)",
                    (n["event_id"], n["account_id"], n["event_time"],
                     n["amount"], n["schema_version"],
                     json.dumps(ev, default=str), time.time()))
                if cur.rowcount == 0:
                    self.stats["duplicates"] += 1
                    continue
                self.stats["accepted"] += 1
                self._features(n)
                # Late-but-allowed arrivals change trailing windows of
                # already-emitted features: refresh the affected range so
                # streaming state equals a from-scratch replay.
                for (eid, et, amt) in self.conn.execute(
                        "SELECT event_id, event_time, amount FROM raw_events "
                        "WHERE account_id=? AND event_time>? AND event_time<=?",
                        (n["account_id"], n["event_time"],
                         n["event_time"] + 86400)):
                    self._features(dict(event_id=eid,
                                        account_id=n["account_id"],
                                        event_time=et, amount=amt))
                if n["event_time"] > self.watermark:
                    self.conn.execute(
                        "UPDATE state SET value=? WHERE key='watermark'",
                        (n["event_time"],))
        return {k: self.stats[k] - before[k] for k in self.stats}

    def _features(self, n: dict):
        t, acct = n["event_time"], n["account_id"]
        q = ("SELECT COUNT(*), COALESCE(SUM(amount),0) FROM raw_events "
             "WHERE account_id=? AND event_time>? AND event_time<=?")
        cnt1, sum1 = self.conn.execute(q, (acct, t - 3600, t)).fetchone()
        cnt24, sum24 = self.conn.execute(q, (acct, t - 86400, t)).fetchone()
        hist = [r[0] for r in self.conn.execute(
            "SELECT amount FROM raw_events WHERE account_id=? "
            "AND event_time<? ORDER BY event_time DESC LIMIT 200",
            (acct, t))]
        if len(hist) >= 5:
            mu = sum(hist) / len(hist)
            sd = (sum((x - mu) ** 2 for x in hist) / len(hist)) ** 0.5 or 1.0
            z = (n["amount"] - mu) / sd
        else:
            z = 0.0
        self.conn.execute("INSERT OR REPLACE INTO features VALUES(?,?,?,?,?,?,?,?)",
                          (n["event_id"], acct, t, cnt1, sum1, cnt24, sum24, z))

    # ---- replay / backfill ------------------------------------------------
    def replay(self) -> "Pipeline":
        """Rebuild from the raw log in event-time order into a fresh sink."""
        rows = self.conn.execute(
            "SELECT payload FROM raw_events ORDER BY event_time, event_id")
        fresh = Pipeline(allowed_lateness_s=float("inf"))
        fresh.ingest_batch([json.loads(r[0]) for r in rows])
        return fresh

    def feature_rows(self):
        return self.conn.execute(
            "SELECT * FROM features ORDER BY event_time, event_id").fetchall()

    def dlq_rows(self):
        return self.conn.execute("SELECT event_id, reason FROM dlq").fetchall()
