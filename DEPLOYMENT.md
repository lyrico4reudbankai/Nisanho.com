# Nisanho Logistics - deployment notes (MariaDB / PyMySQL and PostgreSQL / Neon)

## Database backends

The app supports two database backends, selected by `DB_TYPE`:

- `mariadb` — MariaDB/MySQL via PyMySQL (default, local development)
- `postgresql` — PostgreSQL/Neon via psycopg[binary]

### MariaDB / PyMySQL

1. **Publicly accessible MariaDB server** — `127.0.0.1` only works on your local machine. When deployed, your app and database usually run on different hosts. Use a managed MariaDB/MySQL service (AWS RDS, Azure Database for MariaDB, DigitalOcean Managed DB, etc.) or self-host on a VPS with port 3306 open.

2. **Database user with remote access** — The MariaDB user must allow connections from your app server's IP address, not just `localhost`. Example:
   ```sql
   CREATE USER 'bankai'@'%' IDENTIFIED BY 'your_strong_password';
   GRANT ALL PRIVILEGES ON nisanho_db.* TO 'bankai'@'%';
   FLUSH PRIVILEGES;
   ```

3. **Database schema** — Run the table creation scripts (`database/chat_migration.sql`, `database/customer_migration.sql`, or equivalent) against your remote MariaDB database before first use.

4. **Create the admin user** — After deploying, run locally or on the host:
   ```bash
   DB_TYPE=mariadb DB_DRIVER=pymysql python app.py create-admin admin@example.com
   ```

### PostgreSQL / Neon

1. **Provision a PostgreSQL database** — For example, a Neon project (neon.tech) or any managed PostgreSQL service. You will get a `DATABASE_URL` connection string.

2. **Run the schema migration** — Apply `database/postgresql_migration.sql` against your PostgreSQL database before first use:
   ```bash
   psql "$DATABASE_URL" -f database/postgresql_migration.sql
   ```

3. **Create the admin user** — After deploying:
   ```bash
   DB_TYPE=postgresql python app.py create-admin admin@example.com
   ```

## Environment variables (set on your hosting platform, NOT in .env)

Copy `.env.example` to `.env` locally for development, but on your production host set these as platform environment variables:

| Variable | Example (MariaDB) | Example (PostgreSQL/Neon) | Notes |
|----------|-------------------|---------------------------|-------|
| `DB_TYPE` | `mariadb` | `postgresql` | Required — selects the database backend |
| `DB_DRIVER` | `pymysql` | — | Required for MariaDB; unused for PostgreSQL |
| `DB_HOST` | `your-mariadb-host.example.com` | — | Remote DB host, NOT 127.0.0.1 in production |
| `DB_PORT` | `3306` | — | |
| `DB_USER` | `bankai` | — | DB user with remote access |
| `DB_PASSWORD` | `your_strong_password` | — | Never commit this |
| `DB_NAME` | `nisanho_db` | — | |
| `DATABASE_URL` | — | `postgresql://user:pass@host/db?sslmode=require` | Required for PostgreSQL/Neon |
| `FLASK_SECRET_KEY` | `strong-random-secret` | `strong-random-secret` | Required for sessions |
| `FLASK_DEBUG` | `false` | `false` | |
| `FLASK_HOST` | `0.0.0.0` | `0.0.0.0` | |
| `PORT` | `5000` | `5000` | Host-provided port |
| `PUBLIC_BASE_URL` | `https://yourdomain.com` | `https://yourdomain.com` | Your public domain |
| `TRUST_PROXY` | `true` | `true` | Behind HTTPS reverse proxy |
| `PREFERRED_URL_SCHEME` | `https` | `https` | |
| `SESSION_COOKIE_SECURE` | `true` | `true` | HTTPS only |
| `SOCKETIO_CORS_ORIGINS` | `https://yourdomain.com` | `https://yourdomain.com` | Socket.IO CORS |
| `EMAIL_PROVIDER` | `resend` | `resend` | Email provider: `resend` or `smtp` |
| `RESEND_API_KEY` | — | — | Resend API key. Render blocks outbound SMTP, so `resend` is required in production. Secret. |
| `RESEND_FROM_EMAIL` | — | — | Verified sender address on the nisanho.com domain. Secret. |

## Start command

```bash
pip install -r requirements.txt
gunicorn --worker-class gthread --workers 1 --threads 4 --bind 0.0.0.0:$PORT app:app
```

### Socket.IO + Gunicorn note

Socket.IO requires sticky sessions when running multiple Gunicorn workers. With `--workers 1 --threads 4` (single worker, threaded), in-memory Socket.IO rooms work correctly. If you scale to multiple workers, you must either:
- Enable sticky sessions at your load balancer, or
- Add a Redis adapter: `pip install python-socketio[redis_server]` and configure the Socket.IO server with a Redis message queue.

## Render-specific notes

Render sets the `PORT` environment variable automatically. The app reads it via `os.getenv("PORT", "5000")`.

For Render with PostgreSQL/Neon:
1. Set `DB_TYPE=postgresql` in Render environment variables.
2. Set `DATABASE_URL` to your Neon connection string.
3. Run `database/postgresql_migration.sql` against Neon before first deploy (via Neon SQL editor or `psql`).
4. Use the start command above; Render will provide `$PORT`.
5. Set `FLASK_HOST=0.0.0.0`, `PREFERRED_URL_SCHEME=https`, `SESSION_COOKIE_SECURE=true`.

## Resend email delivery (production)

Render blocks outbound SMTP (e.g. `smtp.gmail.com` returns `[Errno 101] Network is unreachable`),
so email delivery must use Resend:

1. Verify your sending domain in Resend (e.g. `nisanho.com`) and note a verified sender address such as `no-reply@nisanho.com`.
2. Create a Resend API key.
3. In the Render dashboard, set (these are secrets — never commit them):
   - `EMAIL_PROVIDER=resend`
   - `RESEND_API_KEY=<your Resend API key>`
   - `RESEND_FROM_EMAIL=<your verified sender address>`
4. The app queues every email to `email_notifications` and sends via a background worker,
   so SMTP/Resend failures never block admin replies or web requests.
5. Delivery status is accurate: emails move from `pending` → `sent` only after Resend
   accepts them, and `failed` after max retries. The provider error is stored so admins
   can see why a retry is needed. `contact_message_replies.email_sent` reflects the actual
   sending result.
6. Retries use Resend idempotency keys, so retried sends cannot produce duplicate emails.
   Admin retries reuse the existing queue row for the reply instead of inserting a new one.
7. Use `/api/admin/email/worker-health` (admin-authenticated) to verify the worker is running
   and check `pending_count`/`failed_count`. It never exposes the API key.

## GitHub safety

- `.env` is in `.gitignore` — never commit it.
- `.env.example` is safe to commit — it contains placeholder values only.
- Before `git push`, run `git status` and confirm `.env` is not staged.

## Database backups and recovery (Neon PostgreSQL)

### Neon backup overview

Neon automatically manages backups for every project. Each Neon database stores
continuous WAL (Write-Ahead Log) backups, enabling point-in-time recovery (PITR)
within your plan's retention window. Backups are managed entirely by Neon — no
application-level backup job, cron script, or external storage is required.

Key points:
- Backups are incremental and continuous (not scheduled snapshots).
- Retention depends on your Neon plan tier (Free, Launch, Scale, etc.).
- No action is needed to enable backups; they are on by default.
- Backups do not affect application performance or database connection count.

### Point-in-time recovery (PITR)

PITR lets you restore a Neon database to any point within the retention window,
down to the second. This is useful for recovering from accidental data loss
(e.g., a dropped table, a bad DELETE, or a corrupted migration).

How PITR works:
1. Neon retains WAL logs for the retention period.
2. You specify a timestamp (or LSN) to restore to.
3. Neon creates a **new branch** from that point in time — the original
   database is untouched.
4. You can then point the application at the new branch, or copy data back.

Important: PITR creates a branch, it does not overwrite the production
database. You must explicitly switch the `DATABASE_URL` to the recovered
branch after verifying data integrity.

### Backup verification procedure

Verify that backups are available and readable **before** an emergency:

1. Open the Neon Console → your project → Branches.
2. Confirm the production branch exists and has a recent "Last activity" time.
3. (Optional) Create a test branch from the current production branch:
   ```bash
   # Via Neon CLI or Console: branch from current state
   neon branches create test-verify --from prod
   ```
4. Connect to the test branch and run `SELECT COUNT(*) FROM orders;` to
   confirm data is present.
5. Delete the test branch when done.

Do not run this against the production `DATABASE_URL` used by the application.

### Safe database restoration procedure

**Never execute a restore directly against the production database.** Follow
this safe procedure instead:

1. **Pause the application** (or put it in maintenance mode) to prevent writes
   during recovery.
2. In the Neon Console, create a new branch from the desired point-in-time:
   - Select the production branch → "Create branch" → choose timestamp/LSN.
   - Give it a name like `recovery-2026-12-19`.
3. Connect to the recovery branch (separate connection string from production).
4. Verify data integrity:
   ```sql
   SELECT COUNT(*) FROM customers;
   SELECT COUNT(*) FROM orders;
   SELECT COUNT(*) FROM chat_messages;
   SELECT COUNT(*) FROM customer_notifications;
   ```
5. Once verified, update the application's `DATABASE_URL` to point to the
   recovery branch (via Render environment variables).
6. Redeploy the application (or restart it) so it picks up the new connection.
7. Verify application connectivity: `curl https://nisanho.com/health/ready`
8. Keep the old production branch for at least 7 days as a fallback.

### Recovery steps after accidental data loss

If data was accidentally deleted or modified:

1. **Do not write any more data** to the production database — stop the app.
2. Note the approximate time of the incident.
3. In Neon Console, branch from production at a timestamp **before** the incident.
4. Verify the recovered branch contains the expected data (see verification
   procedure above).
5. Point `DATABASE_URL` at the recovery branch and redeploy.
6. Document the incident and the recovery timestamp for future reference.

### How to protect the current production database

- **Never run `DROP TABLE`, `TRUNCATE`, or unqualified `DELETE`** against
  production without a WHERE clause and a transaction you can roll back.
- **Always test migrations on a branch first** before applying to production.
- **Never execute migrations without explicit approval** (see Task 5 below).
- **Keep `DATABASE_URL` secret** — never log it, never commit it, never share it.
- **Use the Neon Console's read-only connection string** for ad-hoc queries
  when possible.
- **Monitor `/health/db`** — if database connectivity fails, the health
  endpoint returns 503 and an owner alert is sent (if `OWNER_ALERT_EMAIL` is
  configured).

### Verify application connectivity after recovery

After any database recovery or connection string change:

1. `curl https://nisanho.com/health` — should return `{"ok":true,"status":"live"}`.
2. `curl https://nisanho.com/health/ready` — should return `{"ok":true,"status":"ready"}` with `"database":{"ok":true}`.
3. `curl https://nisanho.com/health/full` — should return `"status":"healthy"`.
4. Open `https://nisanho.com/admin/health` (logged in as admin) to confirm the
   dashboard shows database OK.
5. Test a customer-facing page (e.g., `/customer`) and an admin page
   (`/admin/orders`) to confirm end-to-end connectivity.

### What is NOT covered

- Automated backup scheduling: Neon handles this automatically; no app-level
  cron job is needed and none should be added.
- MariaDB backups: if using MariaDB locally, configure backups at the hosting
  provider level (e.g., RDS automated backups).
- Application data export: no built-in CSV/SQL export tool exists; use direct
  SQL queries against a Neon branch if needed.

---

## Idempotency — limits and behavior

### How idempotency works

Order creation and other write operations use an `Idempotency-Key` header. The
server derives a key from `(operation_type, user_id, origin, destination)` and
checks an in-memory store (`_processed_requests`) before performing the write.
If the key was already processed, the previous result is returned instead of
repeating the operation. `mark_idempotency_result()` stores the result so
identical retries return the same response.

### Limits (read before deploying)

1. **In-memory only.** The idempotency store is a Python `dict` in the
   application process. It is **not** written to the database or any file.

2. **Does not survive restart.** When the Gunicorn worker or the whole app
   restarts (e.g., Render redeploy, spin-down, or crash), the store is empty.
   A request with the same idempotency key after a restart will be treated as
   new and may repeat the operation. This is by design — keys are meant to
   protect against retries within a single process lifetime, not across
   redeploys.

3. **Per-process (not shared across workers).** With `gunicorn --workers N`,
   each worker has its own memory space. A request hitting worker A will not be
   deduplicated against a request that hit worker B. For single-worker
   deployments (`--workers 1`) this is not a concern; for multi-worker
   deployments, duplicate operations are possible across workers.

4. **TTL-pruned after 5 minutes.** Entries are evicted after
   `_IDEMPOTENCY_TTL_SECONDS` (300s). A retry arriving more than 5 minutes
   after the original will be treated as new.

5. **No retry-side effect protection.** `db_retry` retries the wrapped function
   on transient errors (deadlocks, connection timeouts) but does not re-execute
   a function that already succeeded — it returns the first successful result.
   Email retries (`email_retry`) may resend an email if the first send
   succeeded but the response was lost before the client received it (SMTP is
   fire-and-forget, not transactional).

### Future work

- **PostgreSQL-backed idempotency.** For multi-worker or cross-restart
  durability, store processed idempotency keys + results in a database table
  with a TTL column. This would survive restarts and be shared across all
  workers. Not currently implemented; the in-memory store is sufficient for
  the single-worker Render starter deployment.

