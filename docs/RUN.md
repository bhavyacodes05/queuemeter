# Running QueueMeter

Requires Python 3.10+. The app has no third-party runtime packages or external services.

## Windows (PowerShell)

```powershell
py -3 queue_meter.py
```

Open http://127.0.0.1:8023. On macOS/Linux use `python3 queue_meter.py`.

The service binds only to localhost. The default SQLite file is `queuemeter.db`; use `--db` to keep a separate demo database and `--port` to change the port. The project does not provision cloud infrastructure. **Reset demo** permanently clears only the jobs and events in the selected demo database.

## Reproduce the incident

1. Click **Enqueue burst** with defaults.
2. Click **Crash after claim**, then **Process ready jobs**. Expect 7 completed, 4 backoff and 1 leased.
3. Click **Advance clock +20s** and **Process ready jobs**. Expect 8 completed and 4 backoff.
4. Advance and process again. Expect 4 dead letters.
5. In Message ledger, choose **Dead letters only** and click a job ID. Inspect the event log. Leave **Clear the simulated failure before replay** checked, then click **Replay this dead letter**.
6. Click **Process ready jobs**. There should be 3 dead letters, 9 completed jobs, 1 manual replay and 1 recovered job. The selected job still has the same ID and shows its previous attempts and the successful run.

The clock button advances only the simulator. A second browser tab reads the same SQLite state when browsing the same server.

## Tests

```powershell
py -3 -m unittest discover -s tests -v
```

Optional actual browser smoke:

```powershell
py -3 -m pip install playwright
py -3 -m playwright install chromium
py -3 tests/browser_smoke.py
```

To use an existing Chromium installation, set `CHROMIUM_PATH` to the executable before running the smoke test. Tests use a temporary database and do not alter a demo in progress.

## Hosted entrypoint smoke test

Use a Python environment with the hosted dependencies:

```powershell
py -3 -m pip install -r requirements-dev.txt
py -3 -m uvicorn app:app --port 8023
```

The browser test can point at that Vercel-shaped entrypoint instead of the default CLI:

```powershell
$env:QUEUEMETER_HOSTED_SMOKE = '1'
py -3 tests/browser_smoke.py
```

The hosted API tests run with the regular suite when the hosted dev dependencies are installed. To also exercise session-row locking and persistence, point `QUEUEMETER_TEST_DATABASE_URL` at a **disposable local test Postgres instance**. The integration test creates the demo table if needed and writes synthetic test rows. Do not use a production URL for these tests.
