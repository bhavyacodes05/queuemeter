# Deploying QueueMeter on Vercel

## Dashboard settings

1. Import the QueueMeter GitHub repository as a Vercel project.
2. Select **FastAPI** if detection does not select it automatically. Use the repository root as Root Directory. Keep the default build, install and output settings; the recognized ASGI entrypoint is `app.py`, and production dependencies are in `requirements.txt`.
3. Leave `DATABASE_URL` unset for the default browser-only lab. Deploy, visit the generated URL and try the incident in [the walkthrough](RUN.md#reproduce-the-incident).
4. Check the runtime badge: it should say **HOSTED LAB / THIS TAB** without a database, or **HOSTED LAB / POSTGRES** when configured.

See [Vercel’s FastAPI documentation](https://vercel.com/docs/frameworks/backend/fastapi). The local CLI does not use these deployment settings.

## Hosted modes

| | Tab lab (default) | Optional Postgres lab |
| --- | --- | --- |
| Setup | None | `DATABASE_URL` server-side environment variable |
| State | Bounded, structured browser session storage. Each request restores it into a fresh in-memory queue. | A bounded JSONB snapshot for each anonymous session, atomically updated under a row lock. |
| Refresh | Survives reloads while session storage is available. Separate tabs don't synchronize. | Survives cold starts. Tabs that share the same browser cookie share the session. |
| Scope | Educational demo only. A visitor can modify or replay their own copy; there is no global exactly-once guarantee. | A random HTTP-only cookie identifies a demo session, not an authenticated user. The same cookie works across function instances. |

Both modes run at most fifty work attempts per request, and no worker continues after a response. Polling only observes leases/backoff while the UI is open; polling does not consume jobs. Input is synthetic and scoped to this demo. Hosted sessions are capped at 80 jobs and 700 events; reset starts a fresh lab. This design does not use Vercel’s ephemeral filesystem for persistence.

## Optional managed storage

Configure `DATABASE_URL` with a TLS-enabled PostgreSQL connection string for a dedicated demo database or database role, then redeploy. Use the provider's pooled endpoint when available and choose a function region near the database. On the first request the app creates `queuemeter_demo_sessions` in the role's default schema; the role needs table creation and data access in that schema. No database is created or purchased by the app, and credentials must never be embedded in JavaScript or committed.

For a public demo, the tab lab avoids any database bill or shared retention. Postgres mode is still provisioning-sensitive: consider Vercel Deployment Protection, provider quotas, request limits, and a cleanup policy on `touched_at`. The cookie expires after one day, but expired database rows are not deleted automatically. Don't submit real customer data, and don't use the anonymous session for sensitive access or production jobs.
