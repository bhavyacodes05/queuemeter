"""QueueMeter: transactional, durable job queue for a single-host demo."""

import argparse
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
from time import time
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

VISIBILITY = 15
STATIC = Path(__file__).resolve().parent / "static"

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
  name TEXT PRIMARY KEY, value INTEGER NOT NULL
);
INSERT OR IGNORE INTO settings VALUES ('clock_offset', 0);
CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  state TEXT NOT NULL CHECK (state IN ('queued','running','done','dead')),
  created REAL NOT NULL,
  available REAL NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 6),
  fail_for INTEGER NOT NULL,
  lease_until REAL,
  lease_token TEXT,
  note TEXT NOT NULL DEFAULT 'Waiting for worker'
);
CREATE INDEX IF NOT EXISTS pending_jobs ON jobs(state, available, id);
CREATE TABLE IF NOT EXISTS events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id INTEGER REFERENCES jobs(id),
  event TEXT NOT NULL,
  detail TEXT NOT NULL,
  at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS job_event_history ON events(job_id, seq);
"""


class Queue:
    def __init__(self, path, clock=time):
        self.path = str(path)
        self.clock = clock
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def _connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _now(self, db):
        offset, = db.execute("SELECT value FROM settings WHERE name='clock_offset'").fetchone()
        return self.clock() + offset

    @staticmethod
    def _event(db, now, job, name, detail):
        db.execute("INSERT INTO events(job_id, event, detail, at) VALUES (?,?,?,?)", (job, name, detail, now))

    def enqueue(self, count, fail_every, fail_for, max_attempts):
        if any(type(v) is not int for v in (count, fail_every, fail_for, max_attempts)):
            raise ValueError("Queue parameters must be integers.")
        if not (1 <= count <= 50 and 0 <= fail_every <= 50 and 0 <= fail_for <= 6 and 1 <= max_attempts <= 6):
            raise ValueError("Count 1–50; fail every 0–50; fail attempts 0–6; max attempts 1–6.")
        with self._write() as db:
            now = self._now(db)
            for i in range(1, count + 1):
                failures = fail_for if fail_every and i % fail_every == 0 else 0
                job_id = db.execute(
                    "INSERT INTO jobs(state, created, available, max_attempts, fail_for) VALUES ('queued',?,?,?,?)",
                    (now, now, max_attempts, failures),
                ).lastrowid
                self._event(db, now, job_id, "queued", f"Enqueued with {failures} simulated failures.")
            self._event(db, now, None, "burst", f"Queued {count} jobs.")

    def _expire(self, db, now):
        lost = db.execute("SELECT * FROM jobs WHERE state='running' AND lease_until <= ?", (now,)).fetchall()
        for job in lost:
            if job["attempts"] >= job["max_attempts"]:
                state, detail = "dead", "Lease expired; attempts exhausted."
            else:
                state, detail = "queued", "Lease expired; job made visible again."
            db.execute(
                "UPDATE jobs SET state=?, available=?, lease_until=NULL, lease_token=NULL, note=? WHERE id=?",
                (state, now, detail, job["id"]),
            )
            self._event(db, now, job["id"], "dead" if state == "dead" else "expiry", detail)

    def claim(self):
        with self._write() as db:
            now = self._now(db)
            self._expire(db, now)
            job = db.execute(
                "SELECT * FROM jobs WHERE state='queued' AND available<=? ORDER BY available,id LIMIT 1", (now,)
            ).fetchone()
            if not job:
                return None
            token = uuid4().hex
            db.execute(
                "UPDATE jobs SET state='running', attempts=attempts+1, lease_until=?, lease_token=?, note=? WHERE id=?",
                (now + VISIBILITY, token, f"Leased for {VISIBILITY}s", job["id"]),
            )
            self._event(db, now, job["id"], "claim", f"Worker claimed attempt {job['attempts'] + 1}.")
            return job["id"], token, job["attempts"] < job["fail_for"]

    def finish(self, job_id, token, *, fail):
        with self._write() as db:
            now = self._now(db)
            self._expire(db, now)
            job = db.execute(
                "SELECT * FROM jobs WHERE id=? AND state='running' AND lease_token=?", (job_id, token)
            ).fetchone()
            if not job:
                exists = db.execute("SELECT id FROM jobs WHERE id=?", (job_id,)).fetchone()
                if exists:
                    self._event(db, now, job_id, "stale", "Acknowledgment ignored: the worker no longer owns the lease.")
                return False
            if not fail:
                state, delay, event, detail = "done", 0, "done", "Worker acknowledged success."
            elif job["attempts"] >= job["max_attempts"]:
                state, delay, event, detail = "dead", 0, "dead", "Synthetic failure; attempts exhausted."
            else:
                delay = 2 ** job["attempts"]
                state, event, detail = "queued", "retry", f"Synthetic failure; retry in {delay}s."
            db.execute(
                "UPDATE jobs SET state=?, available=?, lease_until=NULL, lease_token=NULL, note=? WHERE id=?",
                (state, now + delay, detail, job_id),
            )
            self._event(db, now, job_id, event, detail)
            return True

    def redrive(self, job_id, repair):
        """Reopen only a quarantined job; keep its identity and audit trail."""
        if type(job_id) is not int or not 1 <= job_id <= 999_999_999_999_999_999 or type(repair) is not bool:
            raise ValueError("Provide a valid job ID and a boolean repair choice.")
        with self._write() as db:
            now = self._now(db)
            self._expire(db, now)
            note = "Synthetic failure cleared; redriven." if repair else "Redriven without changing failure behavior."
            changed = db.execute(
                """UPDATE jobs SET state='queued', available=?, attempts=0,
                   fail_for=CASE WHEN ? THEN 0 ELSE fail_for END,
                   lease_until=NULL, lease_token=NULL, note=?
                   WHERE id=? AND state='dead'""",
                (now, repair, note, job_id),
            ).rowcount
            if not changed:
                return False
            self._event(db, now, job_id, "redrive", note)
            return True

    def step(self, count, crash=False):
        processed = 0
        while processed < count:
            claim = self.claim()
            if not claim:
                break
            job_id, token, fail = claim
            if not crash:
                self.finish(job_id, token, fail=fail)
            processed += 1
        return processed

    def advance(self, seconds):
        with self._write() as db:
            db.execute("UPDATE settings SET value=value+? WHERE name='clock_offset'", (seconds,))
            now = self._now(db)
            self._event(db, now, None, "clock", f"Advanced simulation clock by {seconds}s.")
            self._expire(db, now)

    def reset(self):
        with self._write() as db:
            db.execute("DELETE FROM events")
            db.execute("DELETE FROM jobs")
            db.execute("UPDATE settings SET value=0 WHERE name='clock_offset'")

    def snapshot(self, *, inspect=None, filter_by='all'):
        with self._write() as db:
            now = self._now(db)
            self._expire(db, now)
            metrics = dict(db.execute("""
                SELECT
                  count(CASE WHEN state='queued' AND available<=:now THEN 1 END) AS ready,
                  count(CASE WHEN state='queued' AND available>:now THEN 1 END) AS delayed,
                  count(CASE WHEN state='running' THEN 1 END) AS leased,
                  count(CASE WHEN state='done' THEN 1 END) AS done,
                  count(CASE WHEN state='dead' THEN 1 END) AS dead,
                  coalesce(:now - min(CASE WHEN state='queued' AND available<=:now THEN created END),0)
                    AS oldest_ready_s
                FROM jobs
            """, {"now": now}).fetchone())
            metrics.update(dict(db.execute("""
                SELECT count(CASE WHEN event='retry' THEN 1 END) AS retries,
                       count(CASE WHEN event='redrive' THEN 1 END) AS redrives,
                       count(CASE WHEN event='stale' THEN 1 END) AS stale_acks
                FROM events
            """).fetchone()))
            metrics["recovered"] = db.execute("""
                SELECT count(*) FROM jobs WHERE state='done'
                AND EXISTS (SELECT 1 FROM events WHERE job_id=jobs.id AND event='redrive')
            """).fetchone()[0]
            jobs = [dict(row) for row in db.execute("""
                SELECT id, state, attempts, max_attempts, fail_for, note, created,
                       available, lease_until FROM jobs
                WHERE ?='all' OR state='dead'
                ORDER BY CASE state WHEN 'running' THEN 0 WHEN 'queued' THEN 1 WHEN 'dead' THEN 2 ELSE 3 END,
                         id DESC LIMIT 40
            """, (filter_by,))]
            events = [dict(row) for row in db.execute("SELECT * FROM events ORDER BY seq DESC LIMIT 16")]
            trace = None
            if inspect is not None:
                row = db.execute(
                    "SELECT id, state, attempts, max_attempts, note FROM jobs WHERE id=?", (inspect,)
                ).fetchone()
                if row:
                    # The last forty remain sorted oldest-first for a readable trace.
                    history = [dict(event) for event in db.execute("""
                        SELECT * FROM (SELECT * FROM events WHERE job_id=? ORDER BY seq DESC LIMIT 40)
                        ORDER BY seq
                    """, (inspect,))]
                    claims, redrives = db.execute("""
                        SELECT count(CASE WHEN event='claim' THEN 1 END),
                               count(CASE WHEN event='redrive' THEN 1 END) FROM events WHERE job_id=?
                    """, (inspect,)).fetchone()
                    trace = {"job": dict(row), "history": history, "claims": claims, "redrives": redrives}
            return {"now": now, "metrics": metrics, "jobs": jobs, "events": events, "trace": trace}


def make_handler(queue):
    class Handler(BaseHTTPRequestHandler):
        def _reply(self, code, content, mime="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", mime)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(content)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(content)

        def _json(self, code, payload):
            self._reply(code, json.dumps(payload).encode())

        def _view(self):
            query = parse_qs(urlsplit(self.path).query)
            inspect = query.get("inspect", [""])[0]
            iid = int(inspect) if inspect.isascii() and inspect.isdecimal() and len(inspect) <= 18 else None
            filter_by = "dead" if query.get("filter") == ["dead"] else "all"
            return queue.snapshot(inspect=iid, filter_by=filter_by)

        def do_GET(self):
            path = urlsplit(self.path).path
            assets = {
                "/": ("index.html", "text/html"),
                "/app.js": ("app.js", "text/javascript"),
                "/style.css": ("style.css", "text/css"),
            }
            if path == "/api/state":
                self._json(200, self._view())
            elif path in assets:
                name, mime = assets[path]
                self._reply(200, (STATIC / name).read_bytes(), f"{mime}; charset=utf-8")
            else:
                self._json(404, {"error": "Route not found."})

        def do_POST(self):
            path = urlsplit(self.path).path
            allowed = {"/api/enqueue", "/api/work", "/api/crash", "/api/advance", "/api/reset", "/api/redrive"}
            if path not in allowed:
                self._json(404, {"error": "Route not found."})
                return
            # This demo mutates local state. Require JSON to disallow cross-origin form posts.
            if self.headers.get_content_type() != "application/json":
                self._json(415, {"error": "Use application/json."})
                return
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 1 <= size <= 1024:
                    raise ValueError("Expected a small JSON request body.")
                body = json.loads(self.rfile.read(size))
                if not isinstance(body, dict):
                    raise ValueError("Expected a JSON object.")
                processed = None
                if path == "/api/enqueue":
                    queue.enqueue(*(body.get(k) for k in ("count", "fail_every", "fail_for", "max_attempts")))
                elif path == "/api/work":
                    n = body.get("count", 20)
                    if type(n) is not int or not 1 <= n <= 50:
                        raise ValueError("Processing count must be between 1 and 50.")
                    processed = queue.step(n)
                elif path == "/api/crash":
                    processed = queue.step(1, crash=True)
                elif path == "/api/advance":
                    seconds = body.get("seconds", 20)
                    if type(seconds) is not int or not 1 <= seconds <= 300:
                        raise ValueError("Clock step must be between 1 and 300 seconds.")
                    queue.advance(seconds)
                elif path == "/api/redrive":
                    if not queue.redrive(body.get("job_id"), body.get("repair")):
                        self._json(409, {"error": "Only jobs currently in the dead-letter queue can be replayed."})
                        return
                else:
                    queue.reset()
                self._json(200, {**self._view(), "processed": processed})
            except ValueError as exc:
                self._json(400, {"error": str(exc)})

        def log_message(self, fmt, *args):
            pass

    return Handler


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--port", type=int, default=8023)
    ap.add_argument("--db", default="queuemeter.db", help="SQLite file used by this local demo")
    args = ap.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(Queue(args.db))) as server:
        print(f"QueueMeter: http://127.0.0.1:{server.server_port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
