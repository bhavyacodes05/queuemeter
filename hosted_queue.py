"""Bounded, request-scoped instance of the local queue engine."""

from contextlib import contextmanager
from math import isfinite
import sqlite3
from time import time

from queue_meter import Queue, SCHEMA, apply_action

MAX_JOBS = 80
MAX_EVENTS = 700
MAX_BODY = 256 * 1024

JOBS = ("id", "state", "created", "available", "attempts", "max_attempts", "fail_for",
        "lease_until", "lease_token", "note")
EVENTS = ("seq", "job_id", "event", "detail", "at")


class SnapshotQueue(Queue):
    """Open a fresh SQLite memory database per request. Never restore raw SQLite bytes."""

    def __init__(self, snapshot, clock=time):
        self.clock = clock
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        try:
            self.db.executescript(SCHEMA)
            if snapshot is not None:
                self._restore(snapshot)
        except BaseException:
            self.db.close()
            raise

    @contextmanager
    def _write(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _restore(self, state):
        # The unconfigured demo is client-owned. Validate bounded structured data,
        # never execute scripts or interpret user bytes as a SQLite database.
        if not isinstance(state, dict) or type(state.get("version")) is not int or state["version"] != 1:
            raise ValueError("Invalid browser state. Reset the demo.")
        jobs, events, offset = state.get("jobs"), state.get("events"), state.get("offset")

        def id_ok(value):
            return type(value) is int and 1 <= value <= 1_000_000_000

        def small_int(value, low, high):
            return type(value) is int and low <= value <= high

        def timestamp(value):
            return type(value) in (int, float) and 0 <= value <= 100_000_000_000 and isfinite(value)

        def text(value, limit):
            return isinstance(value, str) and len(value) <= limit and not any(
                0xD800 <= ord(char) <= 0xDFFF for char in value
            )

        if (not isinstance(jobs, list) or len(jobs) > MAX_JOBS
                or not isinstance(events, list) or len(events) > MAX_EVENTS
                or not small_int(offset, 0, 1_000_000_000)):
            raise ValueError("Browser state exceeds the hosted demo limits. Reset the demo.")
        for row in jobs:
            if not isinstance(row, list) or len(row) != len(JOBS):
                raise ValueError("Invalid browser job. Reset the demo.")
            i, name, created, available, attempts, budget, failures, until, token, note = row
            if not (id_ok(i) and name in ("queued", "running", "done", "dead")
                    and timestamp(created) and timestamp(available) and small_int(attempts, 0, 6)
                    and small_int(budget, 1, 6) and small_int(failures, 0, 6) and text(note, 180)
                    and (name == "running" and timestamp(until) and text(token, 36)
                         or name != "running" and until is None and token is None)):
                raise ValueError("Invalid browser job. Reset the demo.")
        for row in events:
            if not isinstance(row, list) or len(row) != len(EVENTS):
                raise ValueError("Invalid browser event. Reset the demo.")
            seq, job, name, detail, at = row
            if not (id_ok(seq) and (job is None or id_ok(job))
                    and name in ("queued", "burst", "claim", "expiry", "stale", "done", "dead", "retry", "redrive", "clock")
                    and text(detail, 180) and timestamp(at)):
                raise ValueError("Invalid browser event. Reset the demo.")
        try:
            with self._write() as db:
                db.executemany(
                    "INSERT INTO jobs(" + ",".join(JOBS) + ") VALUES (?,?,?,?,?,?,?,?,?,?)", jobs
                )
                db.executemany("INSERT INTO events(" + ",".join(EVENTS) + ") VALUES (?,?,?,?,?)", events)
                db.execute("UPDATE settings SET value=? WHERE name='clock_offset'", (offset,))
        except sqlite3.IntegrityError as exc:
            raise ValueError("Invalid browser state. Reset the demo.") from exc

    def export(self):
        return {
            "version": 1,
            "offset": self.db.execute("SELECT value FROM settings WHERE name='clock_offset'").fetchone()[0],
            "jobs": [list(r) for r in self.db.execute("SELECT " + ",".join(JOBS) + " FROM jobs ORDER BY id")],
            "events": [list(r) for r in self.db.execute("SELECT " + ",".join(EVENTS) + " FROM events ORDER BY seq")],
        }


def invoke(snapshot, path, body, inspect, filter_by, clock=time):
    # In browser mode Reset must still work if the user's copy is stale or corrupt.
    q = SnapshotQueue(None if path == "/api/reset" else snapshot, clock=clock)
    try:
        if path == "/api/enqueue":
            count = body.get("count")
            existing = q.db.execute("SELECT count(*) FROM jobs").fetchone()[0]
            if type(count) is int and count + existing > MAX_JOBS:
                raise ValueError(f"This hosted demo caps each session at {MAX_JOBS} jobs. Reset to start another run.")
        processed = apply_action(q, path, body)
        view = q.snapshot(inspect=inspect, filter_by=filter_by)
        next_state = q.export()
        if len(next_state["events"]) > MAX_EVENTS:
            raise ValueError("This hosted demo has reached its event limit. Reset to start another run.")
        if next_state["offset"] > 1_000_000_000 or any(
            rows and rows[-1][0] > 1_000_000_000 for rows in (next_state["jobs"], next_state["events"])
        ):
            raise ValueError("This hosted demo has reached its state limit. Reset to start another run.")
        return {**view, "processed": processed}, next_state
    finally:
        q.db.close()
