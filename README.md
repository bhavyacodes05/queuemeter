# QueueMeter

A tiny queue operations lab. Send a burst, change how many jobs fail, and watch what happens when a worker disappears without acknowledging a job.

## Run it

Requires Python 3.10+, no packages or accounts. In Windows PowerShell:

```powershell
py -3 queue_meter.py
```

Open http://127.0.0.1:8023. On macOS/Linux, use `python3 queue_meter.py`. The app binds only to localhost; `--port` and `--db` override the defaults.

### 90-second walkthrough

1. **Enqueue burst** with defaults: 12 jobs; every third job fails three times.
2. **Crash after claim**, then **Process ready jobs**. The first job remains leased, while the others either finish or wait for backoff.
3. **Advance clock +20s**, then process. The abandoned job is visible again and completes. Advance and process once more: the four stuck jobs exhaust their attempts and move to **Dead Letter**.
4. Reload the page or restart the server: the ledger persists in SQLite.

Change **Failed tries per selected job** to 1 on a fresh run to show recovery instead of the dead-letter path. **Reset demo** clears only this simulator's local queue and event history.

## How it works

```text
producer → ready → leased ── acknowledgment → completed
                     │
                     ├── failure → delayed retry → ready
                     ├── lease expiry → ready
                     └── exhausted attempts → dead letter
```

- Claim and state changes use SQLite write transactions. Concurrent claims can't get the same live lease. A new lease token fences off a worker that returns after its deadline.
- Failures are deterministic, not random. Retries wait 2, 4, 8… seconds as attempts rise. The clock button adds an offset to simulation time, so the demo doesn't require waiting.
- A job can run more than once after a crash. In a real integration, make downstream effects idempotent; a queue cannot make unrelated writes exactly once.

| Here | Closest AWS concept |
| --- | --- |
| Claim with a 15-second lease | SQS receive with a visibility timeout |
| Acknowledge with current lease token | SQS DeleteMessage with current receipt handle |
| Retry delay and exhausted jobs | Application backoff using visibility changes, and SQS redrive policy / DLQ |
| Ready, delayed and leased counts | Approximate SQS CloudWatch counts; this demo’s SQLite counts are exact snapshots |

This is a teaching simulator, not an AWS deployment. It doesn't reproduce SQS replica behavior, ordering, IAM, throughput, deduplication or billing. Worker actions are manually driven so the transitions are visible.

## Tests

```powershell
py -3 -m unittest discover -s tests -v
```

Optional real-browser test:

```powershell
py -3 -m pip install playwright
py -3 -m playwright install chromium
py -3 tests/browser_smoke.py
```

The backend suite covers concurrent claims, stale acknowledgment, delayed retry, dead-letter transitions, recovery, restart state, and the live HTTP entry point.
