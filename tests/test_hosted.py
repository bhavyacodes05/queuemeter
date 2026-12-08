"""Vercel-shaped ASGI checks; optional test-only Postgres integration."""

from concurrent.futures import ThreadPoolExecutor
from os import environ
import unittest
from unittest.mock import patch

try:
    from fastapi.testclient import TestClient
except ImportError:
    TestClient = None

if TestClient is not None:
    from app import app, COOKIE
    from hosted_queue import MAX_BODY

BURST = {"count": 2, "fail_every": 2, "fail_for": 1, "max_attempts": 1}


@unittest.skipIf(TestClient is None, "install the hosted dev dependencies; SQLite CLI tests do not need FastAPI")
class HostedTest(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(environ, {"DATABASE_URL": "", "VERCEL": ""})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.client = TestClient(app)

    def test_assets_and_browser_demo_state_roundtrip(self):
        self.assertIn('data-runtime="browser"', self.client.get("/").text)
        self.assertIn("viewQuery", self.client.get("/app.js").text)
        self.assertEqual(self.client.get("/style.css").status_code, 200)
        initial = self.client.post("/api/state", json={}).json()
        launched = self.client.post("/api/enqueue", json={**BURST, "state": initial["state"]}).json()
        self.assertEqual(launched["metrics"]["ready"], 2)

        worked = self.client.post("/api/work?filter=dead", json={"state": launched["state"]}).json()
        self.assertEqual(worked["metrics"]["dead"], 1)
        dead, = worked["jobs"]
        job = dead["id"]
        replay = self.client.post(f"/api/redrive?inspect={job}", json={
            "state": worked["state"], "job_id": job, "repair": True,
        }).json()
        final = self.client.post(f"/api/work?inspect={job}", json={"state": replay["state"]}).json()
        self.assertEqual(final["metrics"]["recovered"], 1)
        self.assertEqual(final["trace"]["job"]["state"], "done")
        self.assertIn("redrive", [e["event"] for e in final["trace"]["history"]])
        # Client state is per lab; omitting it cannot observe another visitor's jobs.
        self.assertEqual(self.client.post("/api/state", json={}).json()["metrics"]["done"], 0)

    def test_malformed_and_oversized_client_state_fail_closed(self):
        invalid = {"version": 1, "offset": 0, "jobs": [[1]], "events": []}
        self.assertEqual(self.client.post("/api/state", json={"state": invalid}).status_code, 400)
        self.assertEqual(self.client.post("/api/reset", json={"state": invalid}).status_code, 200)
        too_big = self.client.post("/api/state", content=b"x" * (MAX_BODY + 1),
                                   headers={"Content-Type": "application/json"})
        self.assertEqual(too_big.status_code, 413)
        self.assertEqual(self.client.post("/api/state", data={"state": "no"}).status_code, 415)

    def test_expiry_and_token_fencing_survive_hosted_rehydration(self):
        from hosted_queue import SnapshotQueue
        first = SnapshotQueue(None, clock=lambda: 100.0)
        first.enqueue(1, 0, 0, 3)
        job, stale, _ = first.claim()
        exposed = first.export()
        first.db.close()

        next_request = SnapshotQueue(exposed, clock=lambda: 115.0)
        try:
            current_id, live, _ = next_request.claim()
            self.assertEqual(job, current_id)
            self.assertFalse(next_request.finish(job, stale, fail=False))
            self.assertTrue(next_request.finish(job, live, fail=False))
        finally:
            next_request.db.close()


@unittest.skipIf(TestClient is None or not environ.get("QUEUEMETER_TEST_DATABASE_URL"),
                 "requires QUEUEMETER_TEST_DATABASE_URL for a disposable Postgres instance")
class PostgresIntegrationTest(unittest.TestCase):
    def test_transactions_share_state_only_inside_the_session(self):
        uri = environ["QUEUEMETER_TEST_DATABASE_URL"]
        with patch.dict(environ, {"DATABASE_URL": uri, "VERCEL": ""}):
            with TestClient(app) as client:
                first = client.post("/api/enqueue", json=BURST)
                self.assertEqual(first.status_code, 200, first.text)
                self.assertNotIn("state", first.json())
                self.assertIn("httponly", first.headers["set-cookie"].lower())
                sid = client.cookies.get(COOKIE)
                self.assertTrue(sid)
                self.assertEqual(client.post("/api/work", json={}).json()["metrics"]["dead"], 1)
                state = client.post("/api/state?filter=dead", json={}).json()
                job = state["jobs"][0]["id"]

                def replay(_):
                    with TestClient(app) as peer:
                        peer.cookies.set(COOKIE, sid)
                        return peer.post("/api/redrive", json={"job_id": job, "repair": True}).status_code

                with ThreadPoolExecutor(max_workers=4) as pool:
                    results = sorted(pool.map(replay, range(4)))
                self.assertEqual(results, [200, 409, 409, 409])
                self.assertEqual(client.post("/api/work", json={}).json()["metrics"]["recovered"], 1)

            with TestClient(app) as second:
                self.assertEqual(second.post("/api/state", json={}).json()["metrics"]["done"], 0)
                self.assertNotEqual(second.cookies.get(COOKIE), sid)
                # Two first-party clients carrying the same session can retrieve the stored result.
                second.cookies.set(COOKIE, sid, domain="testserver.local", path="/")
                self.assertEqual(second.post("/api/state", json={}).json()["metrics"]["done"], 2)


if __name__ == "__main__":
    unittest.main()
