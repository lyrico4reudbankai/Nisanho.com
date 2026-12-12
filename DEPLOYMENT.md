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

## GitHub safety

- `.env` is in `.gitignore` — never commit it.
- `.env.example` is safe to commit — it contains placeholder values only.
- Before `git push`, run `git status` and confirm `.env` is not staged.
