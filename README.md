# QueueMeter

An interactive queue incident simulator. Put a small queue under load, crash a worker before it can acknowledge, and investigate a failing job from its first lease through recovery.

## The incident you'll demo

One burst starts with twelve jobs. Every third job is configured to fail three times. Crash a worker, then process the remaining jobs. The one it abandoned stays leased until its deadline, while the failing jobs back off and eventually enter the dead-letter queue.

Open a dead letter in the ledger. Its timeline shows each lease, retry and rejection. Replay it unchanged to see the failure return, or clear the simulated failure before replaying the same job ID. Once the worker succeeds, the **Recovered jobs** counter increments and the trace still shows what happened before the replay.

## How the pieces fit

```text
browser dashboard → local HTTP server → SQLite job ledger + event log

producer → ready → leased ── acknowledgment → complete
                     ├── failure → delayed retry → ready
                     ├── lease expiry → ready
                     └── exhausted budget → dead letter → operator replay → ready
```

- **Producer:** Controls burst size, failure frequency and attempt budget. The failures are deterministic, so the same incident is repeatable.
- **Worker:** Claims a job in a SQLite write transaction and issues a unique lease token. A stale acknowledgment cannot complete a newer lease.
- **Operator:** Inspects a single job or filters the ledger to dead letters. Replay changes only a quarantined job, keeps its event history, and starts a fresh retry budget.
- **Telemetry:** Queue mix shows current state; counters distinguish retry events, manual replays, actually recovered jobs and ignored stale acknowledgments.

## Design tradeoffs

- SQLite makes this durable and easy to inspect on a laptop. Its single-writer coordination is enough for the demo, but the snapshot, claim and recovery paths would need a different design at distributed scale.
- Delivery is **at least once**. Fencing protects acknowledgment, not effects performed elsewhere. Workers doing real work would need idempotency keys or a transactional outbox.
- Dead letters are intentionally not replayed automatically. Replaying before the cause is fixed can recreate a backlog. Real operators would also need scoped permission, batch limits and alerts.
- The simulator is local and synthetic. It is not an AWS deployment, a performance benchmark or a faithful reproduction of SQS internals.

| Concept | AWS analogue |
| --- | --- |
| Lease and stale-token fencing | SQS visibility timeout and the current receipt handle |
| Dead-letter quarantine | SQS redrive policy and a DLQ |
| Operator replay | SQS message move task; this demo keeps an application-level job ID |
| Queue telemetry | SQS CloudWatch approximate queue metrics; local counts are exact snapshots |

## Hosting model

The same interface runs from the local CLI or as a Vercel FastAPI deployment. The default hosted lab keeps a bounded simulation in the visitor's browser tab. Optional Postgres stores the lab under an isolated anonymous session, with row locking around a bounded request.

Neither hosted mode has a continuous worker. Worker actions simulate a bounded batch on demand. There is no need to set up credentials or a database for the default hosted demonstration.

[Setup, operating notes and tests](docs/RUN.md) · [Vercel deployment notes](docs/DEPLOY.md)
