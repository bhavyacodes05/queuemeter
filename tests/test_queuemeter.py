from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from queue_meter import Queue


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "queue.db"
        self.queue = Queue(self.path, clock=lambda: 100.0)

    def test_concurrent_claims_are_unique(self):
        self.queue.enqueue(12, 0, 0, 3)
        with ThreadPoolExecutor(max_workers=12) as workers:
            results = list(workers.map(lambda _: self.queue.claim(), range(16)))
        claimed = [job[0] for job in results if job]
        self.assertEqual(len(claimed), 12)
        self.assertEqual(len(set(claimed)), 12)
        self.assertEqual(self.queue.snapshot()["metrics"]["leased"], 12)

    def test_stale_worker_cannot_acknowledge_new_lease(self):
        self.queue.enqueue(1, 0, 0, 3)
        job, stale, _ = self.queue.claim()
        self.queue.advance(15)
        same_job, current, _ = self.queue.claim()
        self.assertEqual(job, same_job)
        self.assertNotEqual(stale, current)
        self.assertFalse(self.queue.finish(job, stale, fail=False))
        self.assertTrue(self.queue.finish(job, current, fail=False))

    def test_retry_is_delayed_and_moves_to_dead_letter(self):
        self.queue.enqueue(2, 2, 3, 3)
        self.assertEqual(self.queue.step(50), 2)
        self.assertEqual(self.queue.snapshot()["metrics"]["delayed"], 1)
        self.queue.advance(1)
        self.assertEqual(self.queue.step(50), 0)
        self.queue.advance(1)
        self.assertEqual(self.queue.step(50), 1)
        self.queue.advance(3)
        self.assertEqual(self.queue.step(50), 0)
        self.queue.advance(1)
        self.assertEqual(self.queue.step(50), 1)
        metrics = self.queue.snapshot()["metrics"]
        self.assertEqual((metrics["done"], metrics["dead"]), (1, 1))

    def test_retry_can_recover(self):
        self.queue.enqueue(1, 1, 1, 2)
        self.assertEqual(self.queue.step(50), 1)
        self.queue.advance(2)
        self.assertEqual(self.queue.step(50), 1)
        self.assertEqual(self.queue.snapshot()["metrics"]["done"], 1)

    def test_restart_preserves_lease_and_attempts(self):
        self.queue.enqueue(1, 0, 0, 1)
        self.queue.step(1, crash=True)
        restarted = Queue(self.path, clock=lambda: 100.0)
        self.assertEqual(restarted.snapshot()["metrics"]["leased"], 1)
        restarted.advance(15)
        self.assertEqual(restarted.snapshot()["metrics"]["dead"], 1)

    def test_repair_and_redrive_keeps_job_identity_and_audit(self):
        self.queue.enqueue(1, 1, 1, 1)
        self.queue.step(1)
        dead, = self.queue.snapshot(filter_by="dead")["jobs"]
        self.assertTrue(self.queue.redrive(dead["id"], True))
        self.assertFalse(self.queue.redrive(dead["id"], True))
        self.assertEqual(self.queue.snapshot(filter_by="dead")["jobs"], [])
        self.queue.step(1)
        snapshot = self.queue.snapshot(inspect=dead["id"])
        self.assertEqual(snapshot["metrics"]["recovered"], 1)
        self.assertEqual(snapshot["metrics"]["redrives"], 1)
        self.assertEqual(snapshot["trace"]["claims"], 2)
        self.assertEqual(snapshot["trace"]["job"]["attempts"], 1)
        self.assertEqual([e["event"] for e in snapshot["trace"]["history"]],
                         ["queued", "claim", "dead", "redrive", "claim", "done"])

    def test_unchanged_redrive_can_fail_again(self):
        self.queue.enqueue(1, 1, 1, 1)
        self.queue.step(1)
        job, = self.queue.snapshot(filter_by="dead")["jobs"]
        self.assertTrue(self.queue.redrive(job["id"], False))
        self.queue.step(1)
        snapshot = self.queue.snapshot(inspect=job["id"])
        self.assertEqual(snapshot["trace"]["job"]["state"], "dead")
        self.assertEqual(snapshot["metrics"]["recovered"], 0)

    def test_only_one_concurrent_redrive_and_old_ack_is_fenced(self):
        self.queue.enqueue(1, 0, 0, 1)
        job, stale_token, _ = self.queue.claim()
        self.queue.advance(15)
        with ThreadPoolExecutor(max_workers=8) as workers:
            outcomes = list(workers.map(lambda _: self.queue.redrive(job, True), range(8)))
        self.assertEqual(sum(outcomes), 1)
        current_job, active_token, _ = self.queue.claim()
        self.assertEqual(current_job, job)
        self.assertFalse(self.queue.finish(job, stale_token, fail=False))
        self.assertTrue(self.queue.finish(job, active_token, fail=False))
        self.assertEqual(self.queue.snapshot()["metrics"]["stale_acks"], 1)

    def test_boolean_rejected_as_integer(self):
        with self.assertRaises(ValueError):
            self.queue.enqueue(True, 0, 0, 3)


class HTTPEntryPointTests(unittest.TestCase):
    def test_documented_service_serves_ui_and_processes_job(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(__file__).resolve().parents[1]
            process = subprocess.Popen(
                [sys.executable, str(root / "queue_meter.py"), "--port", "0", "--db", str(Path(tmp) / "jobs.db")],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                banner = process.stdout.readline()
                self.assertIn("http://127.0.0.1:", banner)
                base = banner.strip().split(" ", 1)[1]

                def post(route, payload, mime="application/json"):
                    request = Request(base + route, json.dumps(payload).encode(), {"Content-Type": mime})
                    with urlopen(request, timeout=5) as result:
                        return json.load(result)

                for path, marker in [("/", b"Watch the queue recover"), ("/app.js", b"stateView"), ("/style.css", b".cards")]:
                    with urlopen(base + path, timeout=5) as response:
                        self.assertIn(marker, response.read())

                result = post("/api/enqueue", {"count": 1, "fail_every": 0, "fail_for": 0, "max_attempts": 3})
                self.assertEqual(result["metrics"]["ready"], 1)
                self.assertEqual(post("/api/work", {"count": 1})["metrics"]["done"], 1)
                with self.assertRaises(HTTPError) as error:
                    post("/api/reset", {}, "text/plain")
                self.assertEqual(error.exception.code, 415)

                post("/api/enqueue", {"count": 1, "fail_every": 1, "fail_for": 1, "max_attempts": 1})
                result = post("/api/work?filter=dead", {"count": 1})
                dead, = result["jobs"]
                job = dead["id"]
                result = post(f"/api/redrive?inspect={job}&filter=dead", {"job_id": job, "repair": True})
                self.assertEqual(result["trace"]["redrives"], 1)
                self.assertEqual(result["jobs"], [])
                with self.assertRaises(HTTPError) as duplicate:
                    post("/api/redrive", {"job_id": job, "repair": True})
                self.assertEqual(duplicate.exception.code, 409)
            finally:
                process.terminate()
                try:
                    process.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.communicate()


if __name__ == "__main__":
    unittest.main()
