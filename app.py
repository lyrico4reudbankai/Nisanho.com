import atexit
import os
import re
import secrets
import sys
import sqlite3
import html
import json
import logging
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from functools import lru_cache, wraps
from getpass import getpass
from urllib.parse import urlsplit, urlencode

import pyodbc
import mysql.connector
import pymysql
import psycopg
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from flask_socketio import SocketIO, emit, join_room, leave_room, disconnect
from flask_mail import Mail, Message
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from itsdangerous import URLSafeTimedSerializer
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

from reliability import (
    generate_correlation_id,
    set_correlation_id,
    get_correlation_id,
    record_error,
    get_recent_errors,
    get_error_count_since,
    set_health,
    get_health_state,
    get_alert_state,
    should_send_alert,
    send_owner_alert,
    record_alert_sent,
    init_sentry,
    db_retry,
    email_retry,
    check_idempotency,
    mark_idempotency_result,
    make_idempotency_key,
    record_request_time,
    get_request_stats,
    get_slow_requests,
)

_RESPONSE_HEADER = "X-Correlation-ID"

# ---------------------------------------------------------------------------
# Logging configuration: ensure email worker lifecycle messages are flushed
# immediately so they appear in Render logs (stdout/stderr may be block
# buffered when not connected to a TTY).
# ---------------------------------------------------------------------------
_logging_configured = False


class _FlushingStreamHandler(logging.StreamHandler):
    """StreamHandler that flushes after every emit for production visibility.

    Never raises: a broken stream or flush failure is swallowed so a logging
    problem cannot terminate the email worker thread or a request.
    """

    def emit(self, record):
        try:
            super().emit(record)
        except Exception:
            try:
                self.handleError(record)
            except Exception:
                pass
        try:
            self.flush()
        except Exception:
            pass


def _ensure_logging_configured() -> None:
    """Ensure worker lifecycle messages flush immediately to stdout.

    Does NOT remove or replace existing root handlers. Preserves Gunicorn
    logging and compatibility with other logging integrations. Adds a
    flushing StreamHandler only if one is not already present, and sets
    the root level to INFO if it is currently unset (NOTSET).
    """
    global _logging_configured
    if _logging_configured:
        return
    root = logging.getLogger()
    # Add a flushing handler only if stdout is not already covered by an
    # existing StreamHandler, to avoid duplicate output.
    has_stdout_handler = any(
        isinstance(h, logging.StreamHandler) and getattr(h, "stream", None) is sys.stdout
        for h in root.handlers
    )
    if not has_stdout_handler:
        handler = _FlushingStreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
        root.addHandler(handler)
    if root.level == logging.NOTSET:
        root.setLevel(logging.INFO)
    # Ensure existing StreamHandlers flush after every emit by wrapping
    # their emit methods. The wrapper never raises, so a logging/flushing
    # failure cannot propagate to the caller (which would kill the worker).
    for h in root.handlers:
        if isinstance(h, logging.StreamHandler) and not isinstance(h, _FlushingStreamHandler):
            original_emit = h.emit
            def _flushing_emit(record, _orig=original_emit, _h=h):
                try:
                    _orig(record)
                except Exception:
                    try:
                        _h.handleError(record)
                    except Exception:
                        pass
                try:
                    _h.flush()
                except Exception:
                    pass
            h.emit = _flushing_emit
    _logging_configured = True


# Call once at import time so worker logs are visible from the first Gunicorn
# worker process.
_ensure_logging_configured()


# Cache for _translate_query results: DB type doesn't change at runtime,
# so translated query strings can be reused across calls. Bounded at 128 entries
# via functools.lru_cache to prevent unbounded memory growth in long-running
# processes. Thread-safe under CPython's GIL.

# Email system initialization: thread-safe, lazy, works under Gunicorn
# (app:app entry point never calls main()). Ensures the email_notifications
# table exists and the background worker thread is running exactly once per
# process. The worker is started lazily on first use and restarted if it dies.
_email_system_initialized = False
_email_system_lock = threading.Lock()
_email_worker_started = False
_email_worker_thread = None
_email_worker_stop = threading.Event()
_email_worker_wake = threading.Event()
_email_worker_last_restart_time: float | None = None
_EMAIL_WORKER_RESTART_COOLDOWN_SECONDS = 10.0

# Background watchdog for the email worker. Unlike the HTTP request watchdog
# (which only runs when a request arrives), this thread restarts a worker that
# died while the process was otherwise idle. It never touches the queue, only
# liveness, and uses exponential backoff (capped) so a repeatedly crashing
# worker cannot cause a tight restart loop. Recovery is never permanently
# paused: once the backoff cap is reached the supervisor keeps checking and
# retrying at the cap interval, and the backoff resets after the worker has
# stayed healthy for the healthy-window.
_email_supervisor_enabled = os.getenv("EMAIL_SUPERVISOR_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")
_email_supervisor_thread = None
_email_supervisor_stop = threading.Event()
_email_supervisor_start_lock = threading.Lock()
_email_supervisor_restart_count = 0          # cumulative successful restarts
_email_supervisor_consecutive_restarts = 0   # successful restarts since healthy
_email_supervisor_consecutive_attempts = 0   # attempts since healthy (drives backoff)
_email_supervisor_last_restart_at: float | None = None       # monotonic, last successful restart
_email_supervisor_last_restart_wall: datetime | None = None  # UTC, last successful restart
_email_supervisor_last_attempt_at: float | None = None       # monotonic, last attempt (success/failure)
_EMAIL_SUPERVISOR_INTERVAL_SECONDS = 5.0
_EMAIL_SUPERVISOR_BACKOFF_BASE_SECONDS = 30.0
_EMAIL_SUPERVISOR_BACKOFF_MAX_SECONDS = 600.0
_EMAIL_SUPERVISOR_HEALTHY_RESET_SECONDS = 60.0
_email_shutting_down = False


def ensure_email_system(start_supervisor: bool = True,
                        ignore_restart_cooldown: bool = False) -> None:
    """Create email_notifications table and ensure the background worker is running.

    Safe to call from any thread; initialization happens at most once.
    Works under Gunicorn (app:app entry point) where main() is never executed.

    If database initialization fails, the flag remains False so a later call
    retries. The worker thread is started only after table initialization
    succeeds, and is restarted if it has died.

    This function is called from send_email() on every enqueue, so the worker
    is guaranteed to be running whenever there is mail to send.
    start_supervisor=False is used by the supervisor itself so restarting the
    worker cannot accidentally spawn a second supervisor thread.
    ignore_restart_cooldown=True is used by the supervisor, which enforces its
    own exponential backoff; the request path keeps the 10s cooldown.
    """
    global _email_system_initialized, _email_worker_started, _email_worker_thread, _email_worker_last_restart_time
    if _email_shutting_down:
        # Shutting down (atexit / Gunicorn worker_exit): never start workers.
        return
    with _email_system_lock:
        if _email_shutting_down:
            # Re-check under the lock so a concurrent shutdown cannot be
            # missed between the check above and starting the worker.
            return
        # --- Database initialization (retried until it succeeds) ---
        if not _email_system_initialized:
            try:
                if is_using_postgresql():
                    _init_email_table_postgresql()
                elif is_using_mariadb() or is_using_mariadb_pymysql():
                    _init_email_table_mariadb()
                elif is_using_sqlite():
                    _init_email_table_sqlite()
                _email_system_initialized = True
                app.logger.info(
                    "Email system initialized (%s backend) provider=%s resend_configured=%s",
                    "postgresql" if is_using_postgresql() else
                    "mariadb" if is_using_mariadb() or is_using_mariadb_pymysql() else
                    "sqlite",
                    EMAIL_PROVIDER,
                    bool(RESEND_API_KEY) and bool(RESEND_FROM_EMAIL),
                )
            except Exception:
                app.logger.exception("Failed to initialize email_notifications table")
                _email_system_initialized = False
                # Do not start the worker if the table is not ready.
                return

        # --- Worker thread: ensure it is running ---
        if _email_worker_thread is None or not _email_worker_thread.is_alive():
            if _email_worker_started:
                app.logger.warning("Email worker thread died; restarting")
                # Restart cooldown: prevent endless restart loops if the worker
                # repeatedly crashes unexpectedly. Only applies to restarts
                # after a death (_email_worker_started is True), not the initial
                # start. The supervisor bypasses this via
                # ignore_restart_cooldown and enforces its own backoff.
                now = time.monotonic()
                if (not ignore_restart_cooldown
                        and _email_worker_last_restart_time is not None):
                    elapsed = now - _email_worker_last_restart_time
                    if elapsed < _EMAIL_WORKER_RESTART_COOLDOWN_SECONDS:
                        app.logger.warning(
                            "Email worker restart cooldown active: %.1fs remaining",
                            _EMAIL_WORKER_RESTART_COOLDOWN_SECONDS - elapsed,
                        )
                        return
            _email_worker_stop.clear()
            _email_worker_thread = threading.Thread(
                target=_email_worker_loop,
                daemon=True,
                name="nisanho-email-worker",
            )
            _email_worker_thread.start()
            _email_worker_started = True
            _email_worker_last_restart_time = time.monotonic()
            # Verify the thread actually started; log a warning if not.
            if _email_worker_thread.is_alive():
                app.logger.info("Email worker thread started")
            else:
                app.logger.warning("Email worker thread failed to start; is_alive() returned False")
        else:
            app.logger.debug("Email worker thread already running")

        # Keep the non-HTTP watchdog alive alongside the worker. This runs on
        # every ensure() (not just worker starts) so a supervisor that died
        # while the worker stayed alive is restarted too, while the
        # start-supervisor=False calls from the supervisor itself cannot
        # create a second one.
        if start_supervisor and not _email_shutting_down:
            _ensure_email_supervisor()


def _init_email_table_postgresql() -> None:
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS email_notifications (
                id SERIAL PRIMARY KEY,
                recipient TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL,
                html_body TEXT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                error_message TEXT NULL,
                related_type TEXT NULL,
                related_id INTEGER NULL,
                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                sent_at TIMESTAMP NULL,
                next_retry_at TIMESTAMP NULL
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at)")
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            _release_db_connection(conn)


def _init_email_table_mariadb() -> None:
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(_translate_query("""
            CREATE TABLE IF NOT EXISTS email_notifications (
                id INT AUTO_INCREMENT PRIMARY KEY,
                recipient VARCHAR(255) NOT NULL,
                subject VARCHAR(255) NOT NULL,
                body TEXT NOT NULL,
                html_body TEXT NULL,
                status VARCHAR(20) NOT NULL DEFAULT 'pending',
                retry_count INT NOT NULL DEFAULT 0,
                max_retries INT NOT NULL DEFAULT 3,
                error_message TEXT NULL,
                related_type VARCHAR(50) NULL,
                related_id INT NULL,
                created_at DATETIME NOT NULL DEFAULT NOW(),
                sent_at DATETIME NULL,
                next_retry_at DATETIME NULL
            )
        """))
        cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at)"))
        cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at)"))
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            _release_db_connection(conn)


def _init_email_table_sqlite() -> None:
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS email_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recipient TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL,
                html_body TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                error_message TEXT,
                related_type TEXT,
                related_id INTEGER,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                sent_at DATETIME,
                next_retry_at DATETIME
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at)")
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            _release_db_connection(conn)

load_dotenv()

BASE_DIR = os.path.abspath(os.path.dirname(__file__))
app = Flask(__name__, template_folder="templates", static_folder="static")


def _load_or_create_secret_key():
    """Return a stable secret key.

    A random per-process key silently invalidates every session on restart and,
    behind multiple workers, breaks sessions entirely. Prefer FLASK_SECRET_KEY;
    otherwise persist a generated key to a gitignored file so it survives
    restarts. Refuse to start in production if a key cannot be persisted,
    rather than falling back to an ephemeral random value.
    """
    env_key = os.getenv("FLASK_SECRET_KEY")
    if env_key:
        return env_key
    secret_file = os.path.join(BASE_DIR, ".flask_secret_key")
    try:
        if os.path.exists(secret_file):
            with open(secret_file, encoding="utf-8") as fh:
                stored = fh.read().strip()
            if stored:
                return stored
        generated = secrets.token_hex(32)
        fd = os.open(secret_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(generated)
        app.logger.warning("FLASK_SECRET_KEY not set; generated and persisted to %s", secret_file)
        return generated
    except OSError:
        if os.getenv("FLASK_ENV", "").lower() in {"production", "prod"} or os.getenv("RENDER"):
            raise RuntimeError(
                "FLASK_SECRET_KEY is not set and a persistent key could not be written. "
                "Set FLASK_SECRET_KEY in the environment instead of running with an ephemeral key."
            )
        fallback = secrets.token_hex(32)
        app.logger.error("FLASK_SECRET_KEY not set; using an ephemeral key. Sessions will not survive restarts.")
        return fallback


app.secret_key = _load_or_create_secret_key()
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.getenv("SESSION_COOKIE_SECURE", "false").lower() == "true",
    PERMANENT_SESSION_LIFETIME=timedelta(hours=8),
    SESSION_REFRESH_EACH_REQUEST=True,
    MAX_CONTENT_LENGTH=64 * 1024,
    PREFERRED_URL_SCHEME=os.getenv("PREFERRED_URL_SCHEME", "http"),
)

if os.getenv("TRUST_PROXY", "false").lower() == "true":
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_port=1, x_prefix=1)

_socketio_origins = os.getenv("SOCKETIO_CORS_ORIGINS", "*").strip()
socketio_cors_origins = "*" if _socketio_origins == "*" else [o.strip() for o in _socketio_origins.split(",") if o.strip()]
socketio = SocketIO(app, cors_allowed_origins=socketio_cors_origins, async_mode="threading", manage_session=False)

# Flask-Mail configuration
app.config.update(
    MAIL_SERVER=os.getenv("MAIL_SERVER", "smtp.gmail.com"),
    MAIL_PORT=int(os.getenv("MAIL_PORT", "587")),
    MAIL_USE_TLS=os.getenv("MAIL_USE_TLS", "true").lower() == "true",
    MAIL_USE_SSL=os.getenv("MAIL_USE_SSL", "false").lower() == "true",
    MAIL_USERNAME=os.getenv("MAIL_USERNAME"),
    MAIL_PASSWORD=os.getenv("MAIL_PASSWORD"),
    MAIL_DEFAULT_SENDER=os.getenv("MAIL_DEFAULT_SENDER"),
)
mail = Mail(app)

# Email provider configuration
# EMAIL_PROVIDER="resend" sends via Resend HTTPS API.
# EMAIL_PROVIDER="smtp" (default) sends via Flask-Mail/SMTP.
EMAIL_PROVIDER = os.getenv("EMAIL_PROVIDER", "smtp").lower()
RESEND_API_KEY = os.getenv("RESEND_API_KEY")
RESEND_FROM_EMAIL = os.getenv("RESEND_FROM_EMAIL")

# Flask-Limiter configuration
limiter = Limiter(
    app=app,
    key_func=get_remote_address,
    storage_uri=os.getenv("RATELIMIT_STORAGE_URL", "memory://"),
    default_limits=[os.getenv("RATELIMIT_DEFAULT", "200 per day")],
)

# Optional Sentry integration (only if SENTRY_DSN is set)
init_sentry()


# ---------------------------------------------------------------------------
# Reliability middleware: correlation IDs, request timing, error tracking
# ---------------------------------------------------------------------------

@app.before_request
def _reliability_before_request():
    # Generate or propagate correlation ID for request tracing.
    cid = request.headers.get("X-Correlation-ID") or generate_correlation_id()
    set_correlation_id(cid)
    g._reliability_start = time.monotonic()

    # Watchdog: ensure the background email worker is running. Fast-path
    # check avoids lock acquisition and DB init in the common case where
    # the system is already initialized and the worker thread is alive.
    try:
        if not _email_system_initialized:
            ensure_email_system()
        elif _email_worker_thread is None or not _email_worker_thread.is_alive():
            ensure_email_system()
    except Exception:
        app.logger.exception("Email worker watchdog check failed")


@app.after_request
def _reliability_after_request(response):
    # Echo correlation ID back to the client for client-side tracing.
    cid = get_correlation_id()
    if cid:
        response.headers[_RESPONSE_HEADER] = cid

    # Record request timing and detect slow/error responses.
    start = getattr(g, "_reliability_start", None)
    if start is not None:
        elapsed_ms = round((time.monotonic() - start) * 1000, 1)
        record_request_time(request.path, request.method, elapsed_ms, response.status_code)
        if response.status_code >= 500:
            record_error(
                correlation_id=cid or "",
                error_type="http_500",
                message=f"{request.method} {request.path} returned {response.status_code}",
                status_code=response.status_code,
                path=request.path,
            )
        elif elapsed_ms > 2000:
            app.logger.warning(
                "Slow request | cid=%s %s %s %sms",
                cid or "", request.method, request.path, elapsed_ms,
            )

    return response


# Password reset token serializer
password_reset_serializer = URLSafeTimedSerializer(app.secret_key)

ORDER_STATUSES = {"pending", "approved", "rejected"}
EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")
PHONE_RE = re.compile(r"^[0-9+\-()\s]{7,30}$")

# Detect if using SQLite (for development)
_USING_SQLITE = False

# Detect if using MariaDB with PyMySQL driver
_USING_MARIADB_PYMYSQL = False

# Detect if using PostgreSQL (Neon)
_USING_POSTGRESQL = False


def _set_using_sqlite(value: bool):
    global _USING_SQLITE
    _USING_SQLITE = value


def is_using_sqlite() -> bool:
    return _USING_SQLITE


def _set_using_mariadb_pymysql(value: bool):
    global _USING_MARIADB_PYMYSQL
    _USING_MARIADB_PYMYSQL = value


def is_using_mariadb_pymysql() -> bool:
    return _USING_MARIADB_PYMYSQL


def _set_using_postgresql(value: bool):
    global _USING_POSTGRESQL
    _USING_POSTGRESQL = value


def is_using_postgresql() -> bool:
    return _USING_POSTGRESQL


# Database type selector: "sqlserver", "mariadb", "postgresql", or "sqlite"
_DB_TYPE = os.getenv("DB_TYPE", "sqlserver").lower()

# Database driver selector for MariaDB: "mysql.connector" (default) or "pymysql"
_DB_DRIVER = os.getenv("DB_DRIVER", "mysql.connector").lower()

# Set database usage flags based on DB_TYPE
if _DB_TYPE == "postgresql":
    _set_using_postgresql(True)

# Initialize SQLite on import for development (only if not using MariaDB or PostgreSQL)
if _DB_TYPE not in ("mariadb", "postgresql") and not os.getenv("SQL_SERVER_CONNECTION_STRING"):
    try:
        import pyodbc
        # Check if ODBC driver is available
        pyodbc.connect("DRIVER={ODBC Driver 17 for SQL Server};SERVER=localhost;DATABASE=master;Trusted_Connection=yes;TrustServerCertificate=yes", timeout=1)
    except Exception:
        _set_using_sqlite(True)


def is_using_mariadb() -> bool:
    return _DB_TYPE == "mariadb"


def get_mariadb_connection():
    """Get a MariaDB/MySQL connection using mysql-connector-python."""
    host = os.getenv("DB_HOST", os.getenv("MARIADB_HOST", "127.0.0.1"))
    port = int(os.getenv("DB_PORT", os.getenv("MARIADB_PORT", "3306")))
    database = os.getenv("DB_NAME", os.getenv("MARIADB_DATABASE"))
    username = os.getenv("DB_USER", os.getenv("MARIADB_USERNAME"))
    password = os.getenv("DB_PASSWORD", os.getenv("MARIADB_PASSWORD"))

    if not database:
        raise RuntimeError("DB_NAME (or MARIADB_DATABASE) is not set")
    if not username:
        raise RuntimeError("DB_USER (or MARIADB_USERNAME) is not set")
    if not password:
        raise RuntimeError("DB_PASSWORD (or MARIADB_PASSWORD) is not set")

    return mysql.connector.connect(
        host=host,
        port=port,
        database=database,
        user=username,
        password=password,
        autocommit=False,
        connection_timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")),
    )


def get_mariadb_connection_pymysql():
    """Get a MariaDB/MySQL connection using PyMySQL."""
    host = os.getenv("DB_HOST", os.getenv("MARIADB_HOST", "127.0.0.1"))
    port = int(os.getenv("DB_PORT", os.getenv("MARIADB_PORT", "3306")))
    database = os.getenv("DB_NAME", os.getenv("MARIADB_DATABASE"))
    username = os.getenv("DB_USER", os.getenv("MARIADB_USERNAME"))
    password = os.getenv("DB_PASSWORD", os.getenv("MARIADB_PASSWORD"))

    if not database:
        raise RuntimeError("DB_NAME (or MARIADB_DATABASE) is not set")
    if not username:
        raise RuntimeError("DB_USER (or MARIADB_USERNAME) is not set")
    if not password:
        raise RuntimeError("DB_PASSWORD (or MARIADB_PASSWORD) is not set")

    return pymysql.connect(
        host=host,
        port=port,
        database=database,
        user=username,
        password=password,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False,
        connect_timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")),
    )


def get_postgresql_connection():
    """Get a PostgreSQL/Neon connection using DATABASE_URL environment variable."""
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL is not set. Please configure it in your .env file.")
    return psycopg.connect(database_url, autocommit=False, connect_timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")))


# --- Per-thread connection pool ------------------------------------------------------
# Every helper used to open+close a fresh connection per query. Against Neon
# (TLS handshake + network RTT to a remote region) that dominated request
# latency. Connections are pooled per thread (small pool: nested helpers get
# their own connection so transactions can never corrupt each other).
# Releasing a connection rolls back any open transaction (mirroring
# close-without-commit) and returns it to the pool.
_db_local = threading.local()
_DB_IDLE_PING_SECONDS = 30
_DB_POOL_MAX_IDLE = 4
_DB_POOL_MAX_TOTAL = 8


def _db_conn_usable(conn) -> bool:
    try:
        if getattr(conn, "closed", False):
            return False
        is_connected = getattr(conn, "is_connected", None)
        if callable(is_connected) and not is_connected():
            return False
        open_attr = getattr(conn, "open", None)
        if isinstance(open_attr, bool) and not open_attr:
            return False
    except Exception:
        return False
    return True


def _db_pool_state():
    state = getattr(_db_local, "pool", None)
    if state is None:
        state = {"idle": [], "in_use": {}, "last_used": {}, "stack": [], "total": 0}
        _db_local.pool = state
    return state


def _close_conn(conn):
    try:
        conn.close()
    except Exception:
        pass


def _get_pooled_connection(factory):
    state = _db_pool_state()
    idle, in_use, last_used, stack = state["idle"], state["in_use"], state["last_used"], state["stack"]

    # Prune stack entries that are no longer checked out (defensive against
    # any release path that could not remove them) so idle reuse is correct.
    stack[:] = [c for c in stack if id(c) in in_use]

    if stack:
        # Nested helper call inside a transaction scope: use a dedicated
        # connection so the outer transaction is never corrupted.
        conn = factory()
        stack.append(conn)
        in_use[id(conn)] = conn
        state["total"] += 1
        return conn

    while idle:
        conn = idle.pop()
        if not _db_conn_usable(conn):
            _close_conn(conn)
            continue
        if time.monotonic() - last_used.get(id(conn), 0) > _DB_IDLE_PING_SECONDS:
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1")
                cur.close()
            except Exception:
                _close_conn(conn)
                continue
        in_use[id(conn)] = conn
        last_used[id(conn)] = time.monotonic()
        stack.append(conn)
        return conn

    if state["total"] >= _DB_POOL_MAX_TOTAL:
        # All pooled connections checked out by this thread: open a new one.
        conn = factory()
        stack.append(conn)
        in_use[id(conn)] = conn
        state["total"] += 1
        return conn

    conn = factory()
    stack.append(conn)
    in_use[id(conn)] = conn
    state["total"] += 1
    return conn


def _release_db_connection(conn):
    if conn is None:
        return
    state = _db_pool_state()
    idle, in_use, last_used, stack = state["idle"], state["in_use"], state["last_used"], state["stack"]

    # Remove the connection from the stack wherever it is (top or inner)
    # so the stack matches actual checkouts.
    if conn in stack:
        stack.remove(conn)
    if id(conn) not in in_use:
        # Not checked out by this thread (double release / foreign conn):
        # close to avoid leaking or corrupting the pool.
        _close_conn(conn)
        return

    del in_use[id(conn)]
    state["total"] = max(0, state["total"] - 1)
    try:
        conn.rollback()
    except Exception:
        _close_conn(conn)
        return
    last_used[id(conn)] = time.monotonic()
    if len(idle) < _DB_POOL_MAX_IDLE:
        idle.append(conn)
    else:
        _close_conn(conn)


def _reset_db_pool():
    """Close all pooled connections for the current thread (test/debug helper)."""
    state = _db_pool_state()
    for conn in state["idle"]:
        _close_conn(conn)
    for conn in state["in_use"].values():
        _close_conn(conn)
    state["idle"].clear()
    state["in_use"].clear()
    state["last_used"].clear()
    state["stack"].clear()
    state["total"] = 0


def get_db_connection():
    """Get a database connection based on DB_TYPE environment variable."""
    global _DB_TYPE

    # If explicit DB_TYPE is set, use it
    if _DB_TYPE == "mariadb":
        try:
            if _DB_DRIVER == "pymysql":
                _set_using_mariadb_pymysql(True)
                return _get_pooled_connection(get_mariadb_connection_pymysql)
            else:
                return _get_pooled_connection(get_mariadb_connection)
        except Exception as e:
            app.logger.error(f"MariaDB connection failed: {e}")
            raise
    elif _DB_TYPE == "postgresql":
        _set_using_postgresql(True)
        return _get_pooled_connection(get_postgresql_connection)
    elif _DB_TYPE == "sqlite":
        _set_using_sqlite(True)
        sqlite_path = os.getenv("SQLITE_DB_PATH", os.path.join(BASE_DIR, "nisanho_dev.db"))
        conn = sqlite3.connect(sqlite_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    # Default: SQL Server (existing logic)
    conn_str = os.getenv("SQL_SERVER_CONNECTION_STRING")
    if conn_str:
        try:
            import pyodbc
            return pyodbc.connect(conn_str, autocommit=False, timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")))
        except Exception:
            pass

    driver = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server").strip("{}")
    server = os.getenv("SQL_SERVER", r"localhost\SQLEXPRESS")
    database = os.getenv("SQL_DATABASE", "NisanhoAdmin")
    username = os.getenv("SQL_USERNAME")
    password = os.getenv("SQL_PASSWORD")
    parts = [
        f"DRIVER={odbc_value(driver)}",
        f"SERVER={odbc_value(server)}",
        f"DATABASE={odbc_value(database)}",
        "TrustServerCertificate=yes",
    ]
    if username is not None or password is not None:
        if not username or not password:
            raise RuntimeError("Set both SQL_USERNAME and SQL_PASSWORD for SQL Server authentication.")
        parts.extend([f"UID={odbc_value(username)}", f"PWD={odbc_value(password)}"])
    else:
        parts.append("Trusted_Connection=yes")
    try:
            import pyodbc
            return pyodbc.connect(
                ";".join(parts),
                autocommit=False,
                timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")),
            )
    except Exception:
        # Fallback to SQLite for development
        sqlite_path = os.getenv("SQLITE_DB_PATH", os.path.join(BASE_DIR, "nisanho_dev.db"))
        conn = sqlite3.connect(sqlite_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        _set_using_sqlite(True)
        return conn


def rows_to_dicts(cursor):
    if not cursor.description:
        return []
    cols = [c[0] for c in cursor.description]
    result = []
    for row in cursor.fetchall():
        if isinstance(row, dict):
            result.append(row)
        else:
            result.append(dict(zip(cols, row)))
    return result


def init_sqlite_db():
    """Initialize SQLite database with required tables for development."""
    sqlite_path = os.getenv("SQLITE_DB_PATH", os.path.join(BASE_DIR, "nisanho_dev.db"))
    conn = sqlite3.connect(sqlite_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.cursor()
        # Customers table
        cur.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                full_name TEXT NOT NULL,
                company_name TEXT,
                email TEXT NOT NULL UNIQUE,
                phone TEXT,
                password_hash TEXT,
                is_active INTEGER NOT NULL DEFAULT 1,
                auth_version INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Orders table
        cur.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tracking_number TEXT,
                customer_id INTEGER,
                full_name TEXT NOT NULL,
                company_name TEXT,
                email TEXT NOT NULL,
                phone TEXT,
                service_required TEXT,
                shipping_method TEXT,
                origin TEXT,
                destination TEXT,
                cargo_type TEXT,
                weight TEXT,
                message TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                submission_date DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                approved_at DATETIME,
                approved_by TEXT,
                rejected_at DATETIME,
                rejected_by TEXT,
                rejection_reason TEXT,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (customer_id) REFERENCES customers(id)
            )
        """)
        # Admin users table
        cur.execute("""
            CREATE TABLE IF NOT EXISTS admin_users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                full_name TEXT,
                is_active INTEGER NOT NULL DEFAULT 1,
                auth_version INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Admin audit log
        cur.execute("""
            CREATE TABLE IF NOT EXISTS admin_audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                admin_email TEXT NOT NULL,
                action TEXT NOT NULL,
                order_id INTEGER,
                details TEXT,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Contact messages
        cur.execute("""
            CREATE TABLE IF NOT EXISTS contact_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                full_name TEXT NOT NULL,
                email TEXT NOT NULL,
                subject TEXT,
                message TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # SQLite does not support ADD COLUMN IF NOT EXISTS; check manually.
        _cols = [r[1] for r in cur.execute("PRAGMA table_info(contact_messages)").fetchall()]
        if "is_read" not in _cols:
            cur.execute("ALTER TABLE contact_messages ADD COLUMN is_read INTEGER NOT NULL DEFAULT 0")
        # Conversations
        cur.execute("""
            CREATE TABLE IF NOT EXISTS conversations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                last_message_at DATETIME,
                FOREIGN KEY (customer_id) REFERENCES customers(id),
                UNIQUE(customer_id)
            )
        """)
        # Chat messages
        cur.execute("""
            CREATE TABLE IF NOT EXISTS chat_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                conversation_id INTEGER NOT NULL,
                sender_role TEXT NOT NULL,
                sender_id INTEGER,
                sender_name TEXT,
                body TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                read_at DATETIME,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (conversation_id) REFERENCES conversations(id)
            )
        """)
        # Contact inquiry notifications (separate from customer chat notifications)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS contact_inquiry_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                contact_message_id INTEGER NOT NULL,
                admin_id INTEGER NOT NULL,
                notification_content TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                read_at DATETIME,
                FOREIGN KEY (contact_message_id) REFERENCES contact_messages(id)
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_admin_unread ON contact_inquiry_notifications(admin_id, is_read)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_created ON contact_inquiry_notifications(created_at)")
        # Contact message replies: admin replies to public contact inquiries.
        # Separate from customer chat (admin_notifications/chat_messages).
        cur.execute("""
            CREATE TABLE IF NOT EXISTS contact_message_replies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                contact_message_id INTEGER NOT NULL,
                admin_id INTEGER NOT NULL,
                reply_content TEXT NOT NULL,
                email_sent INTEGER NOT NULL DEFAULT 0,
                email_error TEXT,
                email_sent_at DATETIME,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (contact_message_id) REFERENCES contact_messages(id),
                FOREIGN KEY (admin_id) REFERENCES admin_users(id)
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_contact ON contact_message_replies(contact_message_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_admin ON contact_message_replies(admin_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_created ON contact_message_replies(created_at)")
        # Admin notifications
        cur.execute("""
            CREATE TABLE IF NOT EXISTS admin_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                admin_id INTEGER NOT NULL,
                customer_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                notification_type TEXT NOT NULL DEFAULT 'new_message',
                notification_content TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                read_at DATETIME,
                FOREIGN KEY (admin_id) REFERENCES admin_users(id),
                FOREIGN KEY (customer_id) REFERENCES customers(id),
                FOREIGN KEY (message_id) REFERENCES chat_messages(id)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_admin_notifications_admin_unread ON admin_notifications(admin_id, is_read)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_admin_notifications_created ON admin_notifications(created_at)
        """)
        # Customer notifications table: persists notifications (order status
        # changes, new admin replies) so they survive logout/login and page
        # refreshes, not just live Socket.IO events.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS customer_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                notification_type TEXT NOT NULL DEFAULT 'new_message',
                notification_content TEXT NOT NULL,
                is_read INTEGER NOT NULL DEFAULT 0,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                read_at DATETIME,
                FOREIGN KEY (customer_id) REFERENCES customers(id)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_customer_notifications_customer_unread ON customer_notifications(customer_id, is_read)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_customer_notifications_created ON customer_notifications(created_at)
        """)
        # Email notification queue: durable queue for outbound emails so that
        # SMTP failures never block chat messaging and failed emails can be
        # retried without duplicating messages.
        cur.execute("""
            CREATE TABLE IF NOT EXISTS email_notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recipient TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL,
                html_body TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                error_message TEXT,
                related_type TEXT,
                related_id INTEGER,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                sent_at DATETIME,
                next_retry_at DATETIME
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at)
        """)
        # Additional indexes for query performance (mirror PostgreSQL migration):
        cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_status ON orders(status)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_email ON orders(email)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_customer_id ON orders(customer_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_customers_email ON customers(email)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_chat_messages_conversation_id ON chat_messages(conversation_id, id)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_chat_messages_unread ON chat_messages(conversation_id, is_read, sender_role)")
        cur.execute("CREATE INDEX IF NOT EXISTS IX_conversations_customer_id ON conversations(customer_id)")
        conn.commit()
    finally:
        _release_db_connection(conn)


def init_admin_notifications_table():
    """Create admin_notifications table if not exists (MariaDB/SQLite compatible)."""
    if is_using_mariadb() or is_using_mariadb_pymysql():
        conn = None
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            # Ensure contact_messages has is_read column for MariaDB
            cur.execute(_translate_query("ALTER TABLE contact_messages ADD COLUMN IF NOT EXISTS is_read TINYINT(1) NOT NULL DEFAULT 0"))
            # Contact inquiry notifications (separate from customer chat notifications)
            cur.execute(_translate_query("""
                CREATE TABLE IF NOT EXISTS contact_inquiry_notifications (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    contact_message_id INT NOT NULL,
                    admin_id INT NOT NULL,
                    notification_content TEXT NOT NULL,
                    is_read TINYINT(1) NOT NULL DEFAULT 0,
                    created_at DATETIME NOT NULL DEFAULT NOW(),
                    read_at DATETIME NULL,
                    FOREIGN KEY (contact_message_id) REFERENCES contact_messages(id)
                )
            """))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_admin_unread ON contact_inquiry_notifications(admin_id, is_read)"))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_created ON contact_inquiry_notifications(created_at)"))
            # Contact message replies: admin replies to public contact inquiries.
            # Separate from customer chat (admin_notifications/chat_messages).
            cur.execute(_translate_query("""
                CREATE TABLE IF NOT EXISTS contact_message_replies (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    contact_message_id INT NOT NULL,
                    admin_id INT NOT NULL,
                    reply_content TEXT NOT NULL,
                    email_sent TINYINT(1) NOT NULL DEFAULT 0,
                    email_error TEXT NULL,
                    email_sent_at DATETIME NULL,
                    created_at DATETIME NOT NULL DEFAULT NOW(),
                    FOREIGN KEY (contact_message_id) REFERENCES contact_messages(id),
                    FOREIGN KEY (admin_id) REFERENCES admin_users(id)
                )
            """))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_contact ON contact_message_replies(contact_message_id)"))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_admin ON contact_message_replies(admin_id)"))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_created ON contact_message_replies(created_at)"))
            cur.execute(_translate_query("""
                CREATE TABLE IF NOT EXISTS admin_notifications (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    admin_id INT NOT NULL,
                    customer_id INT NOT NULL,
                    message_id INT NOT NULL,
                    notification_type VARCHAR(50) NOT NULL DEFAULT 'new_message',
                    notification_content TEXT NOT NULL,
                    is_read TINYINT(1) NOT NULL DEFAULT 0,
                    created_at DATETIME NOT NULL DEFAULT NOW(),
                    read_at DATETIME NULL,
                    FOREIGN KEY (admin_id) REFERENCES admin_users(id),
                    FOREIGN KEY (customer_id) REFERENCES customers(id),
                    FOREIGN KEY (message_id) REFERENCES chat_messages(id)
                )
            """))
            cur.execute(_translate_query("""
                CREATE INDEX IF NOT EXISTS IX_admin_notifications_admin_unread ON admin_notifications(admin_id, is_read)
            """))
            cur.execute(_translate_query("""
                CREATE INDEX IF NOT EXISTS IX_admin_notifications_created ON admin_notifications(created_at)
            """))
            # Email notification queue: durable queue for outbound emails
            cur.execute(_translate_query("""
                CREATE TABLE IF NOT EXISTS email_notifications (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    recipient VARCHAR(255) NOT NULL,
                    subject VARCHAR(255) NOT NULL,
                    body TEXT NOT NULL,
                    html_body TEXT NULL,
                    status VARCHAR(20) NOT NULL DEFAULT 'pending',
                    retry_count INT NOT NULL DEFAULT 0,
                    max_retries INT NOT NULL DEFAULT 3,
                    error_message TEXT NULL,
                    related_type VARCHAR(50) NULL,
                    related_id INT NULL,
                    created_at DATETIME NOT NULL DEFAULT NOW(),
                    sent_at DATETIME NULL,
                    next_retry_at DATETIME NULL
                )
            """))
            cur.execute(_translate_query("""
                CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at)
            """))
            cur.execute(_translate_query("""
                CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at)
            """))
            conn.commit()
        except Exception:
            if conn:
                conn.rollback()
            app.logger.exception("Failed to init admin_notifications table")
        finally:
            if conn:
                _release_db_connection(conn)
    elif is_using_sqlite():
        # Already handled in init_sqlite_db()
        pass
    elif is_using_postgresql():
        conn = None
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            cur.execute("""
                CREATE TABLE IF NOT EXISTS customers (
                    id SERIAL PRIMARY KEY,
                    full_name TEXT NOT NULL,
                    company_name TEXT,
                    email TEXT NOT NULL UNIQUE,
                    phone TEXT,
                    password_hash TEXT,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    auth_version INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS orders (
                    id SERIAL PRIMARY KEY,
                    tracking_number TEXT,
                    customer_id INTEGER REFERENCES customers(id),
                    full_name TEXT NOT NULL,
                    company_name TEXT,
                    email TEXT NOT NULL,
                    phone TEXT,
                    service_required TEXT,
                    shipping_method TEXT,
                    origin TEXT,
                    destination TEXT,
                    cargo_type TEXT,
                    weight TEXT,
                    message TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    submission_date TIMESTAMP NOT NULL DEFAULT NOW(),
                    approved_at TIMESTAMP NULL,
                    approved_by TEXT NULL,
                    rejected_at TIMESTAMP NULL,
                    rejected_by TEXT NULL,
                    rejection_reason TEXT NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS admin_users (
                    id SERIAL PRIMARY KEY,
                    email TEXT NOT NULL UNIQUE,
                    password_hash TEXT NOT NULL,
                    full_name TEXT,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    auth_version INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS admin_audit_log (
                    id SERIAL PRIMARY KEY,
                    admin_email TEXT NOT NULL,
                    action TEXT NOT NULL,
                    order_id INTEGER NULL,
                    details TEXT NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS contact_messages (
                    id SERIAL PRIMARY KEY,
                    full_name TEXT NOT NULL,
                    email TEXT NOT NULL,
                    subject TEXT NULL,
                    message TEXT NOT NULL,
                    is_read BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute(_translate_query("ALTER TABLE contact_messages ADD COLUMN IF NOT EXISTS is_read BOOLEAN NOT NULL DEFAULT FALSE"))
            cur.execute("""
                CREATE TABLE IF NOT EXISTS conversations (
                    id SERIAL PRIMARY KEY,
                    customer_id INTEGER NOT NULL REFERENCES customers(id),
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    last_message_at TIMESTAMP NULL,
                    UNIQUE(customer_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id SERIAL PRIMARY KEY,
                    conversation_id INTEGER NOT NULL REFERENCES conversations(id),
                    sender_role TEXT NOT NULL,
                    sender_id INTEGER NULL,
                    sender_name TEXT NULL,
                    body TEXT NOT NULL,
                    is_read BOOLEAN NOT NULL DEFAULT FALSE,
                    read_at TIMESTAMP NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS admin_notifications (
                    id SERIAL PRIMARY KEY,
                    admin_id INTEGER NOT NULL REFERENCES admin_users(id),
                    customer_id INTEGER NOT NULL REFERENCES customers(id),
                    message_id INTEGER NOT NULL REFERENCES chat_messages(id),
                    notification_type TEXT NOT NULL DEFAULT 'new_message',
                    notification_content TEXT NOT NULL,
                    is_read BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    read_at TIMESTAMP NULL
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS contact_inquiry_notifications (
                    id SERIAL PRIMARY KEY,
                    contact_message_id INTEGER NOT NULL REFERENCES contact_messages(id),
                    admin_id INTEGER NOT NULL REFERENCES admin_users(id),
                    notification_content TEXT NOT NULL,
                    is_read BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    read_at TIMESTAMP NULL
                )
            """)
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_admin_unread ON contact_inquiry_notifications(admin_id, is_read)"))
            cur.execute(_translate_query("CREATE INDEX IF NOT EXISTS IX_contact_inquiry_notifications_created ON contact_inquiry_notifications(created_at)"))
            # Contact message replies: admin replies to public contact inquiries.
            # Separate from customer chat (admin_notifications/chat_messages).
            cur.execute("""
                CREATE TABLE IF NOT EXISTS contact_message_replies (
                    id SERIAL PRIMARY KEY,
                    contact_message_id INTEGER NOT NULL REFERENCES contact_messages(id),
                    admin_id INTEGER NOT NULL REFERENCES admin_users(id),
                    reply_content TEXT NOT NULL,
                    email_sent BOOLEAN NOT NULL DEFAULT FALSE,
                    email_error TEXT NULL,
                    email_sent_at TIMESTAMP NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_contact ON contact_message_replies(contact_message_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_admin ON contact_message_replies(admin_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_contact_message_replies_created ON contact_message_replies(created_at)")
            # Email notification queue: durable queue for outbound emails
            cur.execute("""
                CREATE TABLE IF NOT EXISTS email_notifications (
                    id SERIAL PRIMARY KEY,
                    recipient TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    body TEXT NOT NULL,
                    html_body TEXT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    error_message TEXT NULL,
                    related_type TEXT NULL,
                    related_id INTEGER NULL,
                    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                    sent_at TIMESTAMP NULL,
                    next_retry_at TIMESTAMP NULL
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_status ON orders(status)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_email ON orders(email)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_orders_customer_id ON orders(customer_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_customers_email ON customers(email)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_chat_messages_conversation_created ON chat_messages(conversation_id, created_at)")
            cur.execute("CREATE INDEX IF NOT EXISTS IX_admin_notifications_admin_unread ON admin_notifications(admin_id, is_read)")
            conn.commit()
        except Exception:
            if conn:
                conn.rollback()
            app.logger.exception("Failed to init PostgreSQL tables")
        finally:
            if conn:
                _release_db_connection(conn)


def create_admin_notification(admin_id: int, customer_id: int, message_id: int, content: str, notif_type: str = "new_message"):
    """Create an admin notification record and return its id."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("""
                INSERT INTO admin_notifications (admin_id, customer_id, message_id, notification_type, notification_content, is_read, created_at)
                VALUES (%s, %s, %s, %s, %s, FALSE, NOW()) RETURNING id
            """, (admin_id, customer_id, message_id, notif_type, content))
            notif_id = cur.fetchone()[0]
        else:
            cur.execute(_translate_query("""
                INSERT INTO admin_notifications (admin_id, customer_id, message_id, notification_type, notification_content, is_read, created_at)
                VALUES (%s, %s, %s, %s, %s, FALSE, NOW())
            """), (admin_id, customer_id, message_id, notif_type, content))
            notif_id = cur.lastrowid
        conn.commit()
        return notif_id
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to create admin notification")
        return None
    finally:
        if conn:
            _release_db_connection(conn)


def create_contact_inquiry_notifications_bulk(admin_ids, contact_message_id: int, content: str):
    """Insert one contact inquiry notification per admin on a single connection."""
    if not admin_ids:
        return 0
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        params = [(contact_message_id, aid, content) for aid in admin_ids]
        if is_using_postgresql():
            cur.executemany(
                """
                INSERT INTO contact_inquiry_notifications (contact_message_id, admin_id, notification_content, created_at)
                VALUES (%s, %s, %s, NOW())
                """,
                params,
            )
        else:
            cur.executemany(
                _translate_query(
                    """
                    INSERT INTO contact_inquiry_notifications (contact_message_id, admin_id, notification_content, created_at)
                    VALUES (?, ?, ?, GETDATE())
                    """
                ),
                params,
            )
        conn.commit()
        return len(params)
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to create contact inquiry notifications (bulk)")
        return 0
    finally:
        if conn:
            _release_db_connection(conn)


def create_admin_notifications_bulk(admin_ids, customer_id: int, message_id: int, content: str, notif_type: str = "new_message"):
    """Insert one admin notification per admin on a single connection."""
    if not admin_ids:
        return 0
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        params = [(aid, customer_id, message_id, notif_type, content) for aid in admin_ids]
        if is_using_postgresql():
            cur.executemany(
                """
                INSERT INTO admin_notifications (admin_id, customer_id, message_id, notification_type, notification_content, is_read, created_at)
                VALUES (%s, %s, %s, %s, %s, FALSE, NOW())
                """,
                params,
            )
        else:
            cur.executemany(
                _translate_query(
                    """
                    INSERT INTO admin_notifications (admin_id, customer_id, message_id, notification_type, notification_content, is_read, created_at)
                    VALUES (?, ?, ?, ?, ?, 0, NOW())
                    """
                ),
                params,
            )
        conn.commit()
        return len(params)
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to create admin notifications (bulk)")
        return 0
    finally:
        if conn:
            _release_db_connection(conn)


def get_contact_inquiry_notifications(admin_id: int, limit: int = 100):
    """Get contact inquiry notifications for an admin, newest first."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("""
                SELECT n.id, n.contact_message_id, n.notification_content, n.is_read, n.created_at, n.read_at,
                       cm.full_name, cm.email, cm.subject
                FROM contact_inquiry_notifications n
                JOIN contact_messages cm ON cm.id = n.contact_message_id
                WHERE n.admin_id = %s
                ORDER BY n.created_at DESC, n.id DESC
                LIMIT %s
            """, (admin_id, limit))
        else:
            cur.execute(_translate_query("""
                SELECT n.id, n.contact_message_id, n.notification_content, n.is_read, n.created_at, n.read_at,
                       cm.full_name, cm.email, cm.subject
                FROM contact_inquiry_notifications n
                JOIN contact_messages cm ON cm.id = n.contact_message_id
                WHERE n.admin_id = ?
                ORDER BY n.created_at DESC, n.id DESC
                LIMIT ?
            """), (admin_id, limit))
        rows = cur.fetchall()
        return [{
            'id': r[0], 'contact_message_id': r[1], 'notification_content': r[2],
            'is_read': bool(r[3]),
            'created_at': r[4], 'read_at': r[5],
            'full_name': r[6], 'email': r[7], 'subject': r[8],
        } for r in rows]
    except Exception:
        app.logger.exception("Failed to load contact inquiry notifications")
        return []
    finally:
        if conn:
            _release_db_connection(conn)


def get_contact_inquiry_unread_count(admin_id: int) -> int:
    """Get unread contact inquiry notification count for an admin."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("SELECT COUNT(1) AS cnt FROM contact_inquiry_notifications WHERE admin_id = %s AND is_read = FALSE", (admin_id,))
        else:
            cur.execute(_translate_query("SELECT COUNT(1) AS cnt FROM contact_inquiry_notifications WHERE admin_id = ? AND is_read = 0"), (admin_id,))
        row = cur.fetchone()
        return int(row[0]) if row else 0
    except Exception:
        app.logger.exception("Failed to get contact inquiry unread count")
        return 0
    finally:
        if conn:
            _release_db_connection(conn)


def mark_contact_inquiry_notification_read(admin_id: int, notification_id: int) -> bool:
    """Mark a single contact inquiry notification as read."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("UPDATE contact_inquiry_notifications SET is_read = TRUE, read_at = NOW() WHERE id = %s AND admin_id = %s", (notification_id, admin_id))
        else:
            cur.execute(_translate_query("UPDATE contact_inquiry_notifications SET is_read = 1, read_at = GETDATE() WHERE id = ? AND admin_id = ?"), (notification_id, admin_id))
        conn.commit()
        return cur.rowcount > 0
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to mark contact inquiry notification as read")
        return False
    finally:
        if conn:
            _release_db_connection(conn)


def mark_all_contact_inquiries_read(admin_id: int) -> int:
    """Mark all contact inquiry notifications as read for an admin."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("UPDATE contact_inquiry_notifications SET is_read = TRUE, read_at = NOW() WHERE admin_id = %s AND is_read = FALSE", (admin_id,))
        else:
            cur.execute(_translate_query("UPDATE contact_inquiry_notifications SET is_read = 1, read_at = GETDATE() WHERE admin_id = ? AND is_read = 0"), (admin_id,))
        conn.commit()
        return cur.rowcount
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to mark all contact inquiries as read")
        return 0
    finally:
        if conn:
            _release_db_connection(conn)


def get_admin_notifications(admin_id: int, limit: int = 50):
    """Get notifications for an admin, newest first."""
    return fetch_all(_translate_query("""
        SELECT n.id, n.admin_id, n.customer_id, n.message_id, n.notification_type,
               n.notification_content, n.is_read, n.created_at, n.read_at,
               c.full_name AS customer_name, c.email AS customer_email
        FROM admin_notifications n
        JOIN dbo.customers c ON c.id = n.customer_id
        WHERE n.admin_id = ?
        ORDER BY n.created_at DESC, n.id DESC
        LIMIT ?
    """), (admin_id, limit))


def get_admin_notification_unread_count(admin_id: int) -> int:
    """Get unread notification count for an admin."""
    if is_using_postgresql():
        row = fetch_one("""
            SELECT COUNT(1) AS cnt FROM admin_notifications WHERE admin_id = %s AND is_read = FALSE
        """, (admin_id,))
    else:
        row = fetch_one(_translate_query("""
            SELECT COUNT(1) AS cnt FROM admin_notifications WHERE admin_id = ? AND is_read = 0
        """), (admin_id,))
    return int((row or {}).get("cnt") or 0)


def mark_admin_notification_read(admin_id: int, notification_id: int) -> bool:
    """Mark a single notification as read."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("""
                UPDATE admin_notifications SET is_read = TRUE, read_at = NOW() WHERE id = %s AND admin_id = %s AND is_read = FALSE
            """, (notification_id, admin_id))
        else:
            cur.execute(_translate_query("""
                UPDATE admin_notifications SET is_read = 1, read_at = GETDATE() WHERE id = ? AND admin_id = ? AND is_read = 0
            """), (notification_id, admin_id))
        conn.commit()
        return cur.rowcount > 0
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to mark notification %s as read", notification_id)
        return False
    finally:
        if conn:
            _release_db_connection(conn)


def mark_all_admin_notifications_read(admin_id: int) -> int:
    """Mark all notifications as read for an admin. Returns count of updated rows."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("""
                UPDATE admin_notifications SET is_read = TRUE, read_at = NOW() WHERE admin_id = %s AND is_read = FALSE
            """, (admin_id,))
        else:
            cur.execute(_translate_query("""
                UPDATE admin_notifications SET is_read = 1, read_at = GETDATE() WHERE admin_id = ? AND is_read = 0
            """), (admin_id,))
        conn.commit()
        return cur.rowcount
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to mark all notifications as read for admin %s", admin_id)
        return 0
    finally:
        if conn:
            _release_db_connection(conn)

@lru_cache(maxsize=128)
def _translate_query(query: str) -> str:
    """Translate SQL Server syntax to SQLite/MariaDB/PostgreSQL for development."""
    # Handle PostgreSQL (Neon)
    if is_using_postgresql():
        import re
        result = re.sub(r'\s+WITH\s*\([^)]*\)', '', query, flags=re.IGNORECASE)
        result = re.sub(r'ISNULL\s*\(([^,]+),\s*([^)]+)\)', r'COALESCE(\1, \2)', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s*\(\s*\?\s*\)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        top_match = re.search(r'SELECT\s+TOP\s+(\d+)\s+', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s+(\d+)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        if top_match and 'LIMIT' not in result.upper():
            limit_val = top_match.group(1)
            result = result.rstrip().rstrip(';') + f' LIMIT {limit_val}'
        result = result.replace("?", "%s")
        result = result.replace("dbo.", "")
        result = result.replace("GETDATE()", "NOW()")
        return result

    # Handle MariaDB (both mysql-connector-python and PyMySQL)
    if is_using_mariadb() or is_using_mariadb_pymysql():
        import re
        result = re.sub(r'\s+WITH\s*\([^)]*\)', '', query, flags=re.IGNORECASE)
        result = re.sub(r'ISNULL\s*\(([^,]+),\s*([^)]+)\)', r'COALESCE(\1, \2)', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s*\(\s*\?\s*\)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        top_match = re.search(r'SELECT\s+TOP\s+(\d+)\s+', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s+(\d+)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        if top_match and 'LIMIT' not in result.upper():
            limit_val = top_match.group(1)
            result = result.rstrip().rstrip(';') + f' LIMIT {limit_val}'
        result = result.replace("?", "%s")
        result = result.replace("dbo.", "")
        result = result.replace("GETDATE()", "NOW()")
        return result

    # Handle SQLite
    if is_using_sqlite():
        import re
        result = query.replace("dbo.", "")
        result = re.sub(r'ISNULL\s*\(([^,]+),\s*([^)]+)\)', r'COALESCE(\1, \2)', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s*\(\s*\?\s*\)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        top_match = re.search(r'SELECT\s+TOP\s+(\d+)\s+', result, flags=re.IGNORECASE)
        result = re.sub(r'SELECT\s+TOP\s+(\d+)\s+', r'SELECT ', result, flags=re.IGNORECASE)
        if top_match and 'LIMIT' not in result.upper():
            limit_val = top_match.group(1)
            result = result.rstrip().rstrip(';') + f' LIMIT {limit_val}'
        result = result.replace("GETDATE()", "CURRENT_TIMESTAMP")
        result = result.replace("NOW()", "CURRENT_TIMESTAMP")
        return result

    # SQL Server - no translation needed
    return query


# Initialize admin notifications schema under Gunicorn (app:app) where main()
# is never executed. Safe to call multiple times; uses IF NOT EXISTS / IF NOT
# EXISTS guards so it is repeatable and non-destructive.
# NOTE: must be AFTER _translate_query() definition — the MariaDB branch of
# init_admin_notifications_table() calls _translate_query(), and NameError
# would silently skip schema init if placed earlier in module load order.
try:
    init_admin_notifications_table()
except Exception:
    app.logger.exception("Admin notifications schema init skipped at import")
# Auth-version migration is defined later in this module; it is invoked at
# the bottom of the module (and retried lazily at runtime if needed).


def send_email(to: str, subject: str, body: str, html: str = None, related_type: str = None, related_id: int = None) -> tuple[bool, str | None]:
    """Queue an email for background delivery via the email_notifications table.

    Returns (True, None) on successful enqueue, (False, error) on DB failure.
    This function never blocks on SMTP: the actual send is performed by the
    background email worker thread. SMTP timeouts cannot block web requests
    or exhaust worker threads.

    related_type/related_id optionally link the queued email to another entity
    (e.g. ('contact_reply', reply_id)) so the worker can update delivery
    status on that entity after SMTP confirms.
    """
    # Ensure the email system is initialized (table + worker) before use.
    # This is required under Gunicorn (app:app) where main() is never called.
    ensure_email_system()
    try:
        conn = get_db_connection()
        # For SQLite, use autocommit mode to ensure data is persisted
        # immediately and survives connection close in background threads.
        if is_using_sqlite():
            conn.isolation_level = None
        try:
            cur = conn.cursor()
            if is_using_postgresql():
                cur.execute("""
                    INSERT INTO email_notifications
                        (recipient, subject, body, html_body, status, retry_count, max_retries,
                         created_at, next_retry_at, related_type, related_id)
                    VALUES (%s, %s, %s, %s, 'pending', 0, 3, NOW(), NOW(), %s, %s)
                    RETURNING id
                """, (to, subject, body, html, related_type, related_id))
                row = cur.fetchone()
                email_id = row[0] if row else None
            else:
                cur.execute(_translate_query("""
                    INSERT INTO email_notifications
                        (recipient, subject, body, html_body, status, retry_count, max_retries,
                         created_at, next_retry_at, related_type, related_id)
                    VALUES (?, ?, ?, ?, 'pending', 0, 3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?, ?)
                """), (to, subject, body, html, related_type, related_id))
                email_id = cur.lastrowid
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            _release_db_connection(conn)
        # Wake the background worker so delivery starts promptly (still in the
        # background thread, not this request thread).
        _email_worker_wake.set()
        return True, None
    except Exception as e:
        app.logger.exception(f"Failed to queue email for {to}")
        return False, str(e)


# ----------------------------------------------------------------------
# Background email worker: durable retry queue for outbound emails
# ----------------------------------------------------------------------


def _email_idempotency_key(rec) -> str:
    """Stable Resend idempotency key for a queue row.

    Contact replies key by the reply id so a retry of the same reply reuses
    the key and Resend returns the original result instead of sending twice.
    Other emails key by the queue row id so retries of the same row are deduped.
    """
    related_type = rec.get("related_type") if isinstance(rec, dict) else None
    related_id = rec.get("related_id") if isinstance(rec, dict) else None
    if related_type == "contact_reply" and related_id is not None:
        return f"contact-reply/{int(related_id)}"
    email_id = rec.get("id") if isinstance(rec, dict) else None
    if email_id is not None:
        return f"email/{int(email_id)}"
    return "email/unknown"


def _send_one_email_smtp_detailed(conn, row) -> tuple[bool, str]:
    """Send a single queued email via Flask-Mail/SMTP. Returns (ok, error)."""
    try:
        with app.app_context():
            default_sender = app.config.get('MAIL_DEFAULT_SENDER') or app.config.get('MAIL_USERNAME')
            msg = Message(subject=row["subject"], recipients=[row["recipient"]],
                          body=row["body"], html=row.get("html_body"),
                          sender=default_sender)
            mail.send(msg)
        return True, ""
    except Exception as exc:
        app.logger.warning(f"SMTP send failed to {row['recipient']}: {exc}")
        return False, f"SMTP send failed: {exc}"


def _send_one_email_smtp(conn, row) -> bool:
    return _send_one_email_smtp_detailed(conn, row)[0]


def _send_one_email_resend_detailed(conn, row) -> tuple[bool, str]:
    """Send a single queued email via the Resend HTTPS API.

    Returns (ok, error). Never logs the API key. Only marks success when
    Resend confirms acceptance with a 2xx HTTP response. Network errors,
    timeouts, and 4xx/5xx responses are treated as failures so the retry
    logic can kick in.

    An Idempotency-Key is sent with every request so retries (and crashes
    between send and DB update) cannot cause duplicate delivery in Resend.
    """
    if not RESEND_API_KEY:
        app.logger.warning("RESEND_API_KEY is not set; cannot send email via Resend")
        return False, "RESEND_API_KEY is not set"
    if not RESEND_FROM_EMAIL:
        app.logger.warning("RESEND_FROM_EMAIL is not set; cannot send email via Resend")
        return False, "RESEND_FROM_EMAIL is not set"

    payload = {
        "from": RESEND_FROM_EMAIL,
        "to": [row["recipient"]],
        "subject": row["subject"],
        "html": row.get("html_body") or row["body"],
        "text": row["body"],
    }

    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        "https://api.resend.com/emails",
        data=data,
        headers={
            "Authorization": f"Bearer {RESEND_API_KEY}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "Nisanho-Mailer/1.0",
            "Idempotency-Key": _email_idempotency_key(row),
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if 200 <= resp.status < 300:
                body = resp.read().decode("utf-8")
                try:
                    result = json.loads(body)
                    message_id = result.get("id")
                    if message_id:
                        app.logger.info(f"Resend accepted email to {row['recipient']} (message_id={message_id})")
                    else:
                        app.logger.info(f"Resend accepted email to {row['recipient']}")
                except (json.JSONDecodeError, ValueError):
                    app.logger.info(f"Resend accepted email to {row['recipient']}")
                return True, ""
            else:
                error_body = resp.read().decode("utf-8", errors="replace")
                app.logger.warning(f"Resend API returned HTTP {resp.status} for {row['recipient']}: {error_body[:500]}")
                return False, f"Resend API HTTP {resp.status}: {error_body[:500]}"
    except urllib.error.HTTPError as exc:
        error_body = exc.read().decode("utf-8", errors="replace")
        app.logger.warning(f"Resend API HTTP error {exc.code} for {row['recipient']}: {error_body[:500]}")
        return False, f"Resend API HTTP {exc.code}: {error_body[:500]}"
    except urllib.error.URLError as exc:
        app.logger.warning(f"Resend API network error for {row['recipient']}: {exc.reason}")
        return False, f"Resend API network error: {exc.reason}"
    except Exception as exc:
        app.logger.warning(f"Resend API error for {row['recipient']}: {exc}")
        return False, f"Resend API error: {exc}"


def _send_one_email_resend(conn, row) -> bool:
    """Compatibility wrapper returning only the success flag."""
    return _send_one_email_resend_detailed(conn, row)[0]


def _send_one_email(conn, row) -> tuple[bool, str]:
    """Send a single queued email via the configured provider. Returns (ok, error).

    EMAIL_PROVIDER="resend" routes through the Resend HTTPS API.
    EMAIL_PROVIDER="smtp" (default) routes through Flask-Mail/SMTP.
    """
    if EMAIL_PROVIDER == "resend":
        return _send_one_email_resend_detailed(conn, row)
    return _send_one_email_smtp_detailed(conn, row)


def _connection_is_usable(conn) -> bool:
    """Return True if the database connection can still run a trivial query."""
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetchall()
        cur.close()
        return True
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        return False


def _process_one_email(conn, cur, rec) -> None:
    """Send one queued email and persist its outcome.

    The caller owns the transaction and commits immediately after this returns
    successfully. Raises on database errors so the caller can roll back this
    row and continue with the next one. The provider outcome itself is never
    raised: it is returned to the caller and stored as a retry/failure.

    Delivery is at-least-once, not exactly-once: a retry reuses the row's
    stable Resend idempotency key, but if the provider accepts an email and
    the database commit then fails, a retry can still deliver it again.
    """
    success, error = _send_one_email(conn, rec)
    email_id = rec["id"]
    now_sql = "NOW()" if is_using_postgresql() else "CURRENT_TIMESTAMP"
    if success:
        if is_using_postgresql():
            cur.execute(
                "UPDATE email_notifications SET status = 'sent', sent_at = NOW(), error_message = NULL WHERE id = %s",
                (email_id,),
            )
        else:
            cur.execute(_translate_query(
                "UPDATE email_notifications SET status = 'sent', sent_at = CURRENT_TIMESTAMP, error_message = NULL WHERE id = ?"
            ), (email_id,))
        # If this queued email is linked to a contact reply, mark the
        # reply as delivered once the provider confirms (never before).
        if rec.get("related_type") == "contact_reply" and rec.get("related_id"):
            if is_using_postgresql():
                cur.execute(
                    "UPDATE contact_message_replies SET email_sent = TRUE, email_sent_at = NOW(), email_error = NULL WHERE id = %s",
                    (rec["related_id"],),
                )
            else:
                cur.execute(_translate_query(
                    "UPDATE contact_message_replies SET email_sent = 1, email_sent_at = CURRENT_TIMESTAMP, email_error = NULL WHERE id = ?"
                ), (rec["related_id"],))
    else:
        retry_count = int(rec.get("retry_count") or 0) + 1
        max_retries = int(rec.get("max_retries") or 3)
        # Never invent a delivery result: store the provider's actual
        # error so the admin sees what went wrong and can retry.
        error_text = (error or "Send attempt failed")
        if retry_count >= max_retries:
            final_error = f"Max retries ({max_retries}) exceeded: {error_text[:500]}"
            if is_using_postgresql():
                cur.execute(
                    "UPDATE email_notifications SET status = 'failed', error_message = %s, retry_count = %s WHERE id = %s",
                    (final_error, retry_count, email_id),
                )
            else:
                cur.execute(_translate_query(
                    "UPDATE email_notifications SET status = 'failed', error_message = ?, retry_count = ? WHERE id = ?"
                ), (final_error, retry_count, email_id))
            app.logger.warning(f"Email {email_id} failed after {max_retries} retries: {error_text[:500]}")
            # Persist the failure on the contact reply so the admin
            # sees "Email failed" with the error and can retry.
            if rec.get("related_type") == "contact_reply" and rec.get("related_id"):
                if is_using_postgresql():
                    cur.execute(
                        "UPDATE contact_message_replies SET email_error = %s WHERE id = %s",
                        (final_error, rec["related_id"]),
                    )
                else:
                    cur.execute(_translate_query(
                        "UPDATE contact_message_replies SET email_error = ? WHERE id = ?"
                    ), (final_error, rec["related_id"]))
        else:
            backoff = min(60, 2 ** retry_count)
            # MariaDB: inline SQL expression (bound datetime params
            # raise MariaDB error 1292).
            if is_using_mariadb() or is_using_mariadb_pymysql():
                retry_sql = f"DATE_ADD({now_sql}, INTERVAL {backoff} SECOND)"
                cur.execute(_translate_query(
                    "UPDATE email_notifications SET status = 'pending', retry_count = ?, error_message = ?, next_retry_at = " + retry_sql + " WHERE id = ?"
                ), (retry_count, error_text[:1000], email_id))
            # PostgreSQL: datetime() is not a PostgreSQL function, so
            # use a timezone-aware Python datetime parameter instead.
            elif is_using_postgresql():
                next_retry_at = datetime.now(timezone.utc) + timedelta(seconds=backoff)
                cur.execute(
                    "UPDATE email_notifications SET status = 'pending', retry_count = %s, error_message = %s, next_retry_at = %s WHERE id = %s",
                    (retry_count, error_text[:1000], next_retry_at, email_id),
                )
            # SQLite: inline datetime() modifier.
            else:
                retry_sql = f"datetime({now_sql}, '+{backoff} seconds')"
                cur.execute(_translate_query(
                    "UPDATE email_notifications SET status = 'pending', retry_count = ?, error_message = ?, next_retry_at = " + retry_sql + " WHERE id = ?"
                ), (retry_count, error_text[:1000], email_id))
            # Record the failure on the contact reply immediately so
            # the admin sees "Email failed" and can retry; it is
            # cleared to NULL when a later attempt succeeds.
            if rec.get("related_type") == "contact_reply" and rec.get("related_id"):
                if is_using_postgresql():
                    cur.execute(
                        "UPDATE contact_message_replies SET email_error = %s WHERE id = %s",
                        (error_text[:500], rec["related_id"]),
                    )
                else:
                    cur.execute(_translate_query(
                        "UPDATE contact_message_replies SET email_error = ? WHERE id = ?"
                    ), (error_text[:500], rec["related_id"]))


def _process_email_queue() -> None:
    """Process pending emails, committing each row independently.

    Each email is sent and its status update committed in its own transaction.
    A failure on one row therefore never rolls back emails already sent in the
    same batch, and the loop continues with the remaining rows. A fatal
    database failure (dead/unusable connection) stops the batch and lets the
    worker retry on the next wake/interval instead of looping on a broken
    connection. Ordinary Exception errors are logged and swallowed so the
    worker thread cannot die from a queue-processing error; fatal
    SystemExit/KeyboardInterrupt still propagate so the worker loop can
    terminate on a process-level control signal.

    Delivery is at-least-once, not exactly-once: the stable Resend
    idempotency key reduces duplicate delivery, but if the provider accepts
    an email and the database commit then fails, a retry can deliver it
    again. The queue prioritizes eventual delivery over suppressing a
    possible duplicate.
    """
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        now_sql = "NOW()" if is_using_postgresql() else "CURRENT_TIMESTAMP"
        if is_using_postgresql():
            cur.execute(f"""
                SELECT id, recipient, subject, body, html_body, retry_count, max_retries,
                       related_type, related_id
                FROM email_notifications
                WHERE status = 'pending' AND next_retry_at <= {now_sql}
                ORDER BY created_at ASC
                LIMIT 20
            """)
        else:
            cur.execute(_translate_query(f"""
                SELECT id, recipient, subject, body, html_body, retry_count, max_retries,
                       related_type, related_id
                FROM email_notifications
                WHERE status = 'pending' AND next_retry_at <= {now_sql}
                ORDER BY created_at ASC
                LIMIT 20
            """))
        rows = cur.fetchall()
        # Extract column names BEFORE the loop: executing UPDATEs inside
        # the loop sets cur.description to None, which would break column
        # name extraction on subsequent iterations.
        cols = [c[0] for c in cur.description]
        for row in rows:
            if _email_shutting_down:
                app.logger.info(
                    "Email worker stopping batch early due to shutdown signal")
                break
            # PyMySQL DictCursor returns dicts; zip() would iterate keys
            # and produce {col_name: col_name} -> int('retry_count') error.
            rec = row if isinstance(row, dict) else dict(zip(cols, row))
            try:
                _process_one_email(conn, cur, rec)
                conn.commit()
            except Exception:
                # Roll back just this email and keep going. The next row
                # has its own transaction, so earlier commits stay durable.
                try:
                    conn.rollback()
                except Exception:
                    pass
                app.logger.exception(
                    "Email worker failed processing email id=%s; rolling back and continuing",
                    rec.get("id"),
                )
                if not _connection_is_usable(conn):
                    app.logger.exception("Email worker database connection is unusable; stopping batch")
                    break
    except Exception:
        app.logger.exception("Email worker queue processing failed")
    finally:
        if conn is not None:
            _release_db_connection(conn)


def _email_supervisor_backoff_seconds() -> float:
    """Exponential backoff for the next supervisor restart attempt.

    Attempt 1 waits BASE seconds, then doubles per consecutive attempt up to
    MAX. Zero consecutive attempts means the next attempt is immediate. The
    counters reset after the worker has stayed healthy for the healthy window,
    so a stable worker recovers immediately after its next failure.
    """
    if _email_supervisor_consecutive_attempts <= 0:
        return 0.0
    exponent = min(_email_supervisor_consecutive_attempts - 1, 16)
    return min(_EMAIL_SUPERVISOR_BACKOFF_MAX_SECONDS,
               _EMAIL_SUPERVISOR_BACKOFF_BASE_SECONDS * (2 ** exponent))


def _email_supervisor_check() -> bool:
    """Restart the email worker if it has died, independent of HTTP traffic.

    This is the non-HTTP watchdog: it also runs when no request is arriving,
    so a worker that dies while the site is idle recovers within one interval.
    Returns True when a restart succeeded. Non-fatal exceptions are logged and
    swallowed so the supervisor thread lives; SystemExit/KeyboardInterrupt are
    re-raised (fatal process-level control exceptions).

    Restart policy:
    - the first attempt is immediate;
    - subsequent attempts use exponential backoff: 30s, 60s, 120s, 240s, 480s,
      then a 600s cap, and keep retrying at the cap. There is no permanent
      pause after any number of restarts;
    - consecutive counters reset after the worker has stayed alive for the
      healthy window (60s), restoring immediate recovery;
    - ensure_email_system() is the single lock-guarded starter, so only one
      worker thread can exist per process.
    """
    global _email_supervisor_restart_count, _email_supervisor_consecutive_restarts
    global _email_supervisor_consecutive_attempts, _email_supervisor_last_restart_at
    global _email_supervisor_last_restart_wall, _email_supervisor_last_attempt_at
    if (not _email_supervisor_enabled or _email_supervisor_stop.is_set()
            or _email_shutting_down):
        return False
    try:
        with _email_system_lock:
            thread = _email_worker_thread
            alive = thread is not None and thread.is_alive()
            initialized = _email_system_initialized
        now = time.monotonic()
        if alive and initialized:
            # Sustained healthy period: reset consecutive restarts/backoff.
            if (_email_worker_last_restart_time is not None
                    and now - _email_worker_last_restart_time
                    >= _EMAIL_SUPERVISOR_HEALTHY_RESET_SECONDS):
                if (_email_supervisor_consecutive_restarts
                        or _email_supervisor_consecutive_attempts):
                    app.logger.info(
                        "Email worker healthy for %.0fs; resetting supervisor backoff",
                        _EMAIL_SUPERVISOR_HEALTHY_RESET_SECONDS,
                    )
                _email_supervisor_consecutive_restarts = 0
                _email_supervisor_consecutive_attempts = 0
                _email_supervisor_last_attempt_at = None
            return False
        if not initialized:
            # Treat initialization/startup as an attempt so a persistent init
            # failure backs off instead of hammering the database.
            _email_supervisor_last_attempt_at = now
            _email_supervisor_consecutive_attempts += 1
            app.logger.warning(
                "Email supervisor attempting worker startup (attempt %d, next backoff %.0fs)",
                _email_supervisor_consecutive_attempts,
                _email_supervisor_backoff_seconds(),
            )
            ensure_email_system(start_supervisor=False, ignore_restart_cooldown=True)
            new_thread = _email_worker_thread
            if (new_thread is not None and new_thread.is_alive()
                    and new_thread is not thread):
                _email_supervisor_restart_count += 1
                _email_supervisor_consecutive_restarts += 1
                _email_supervisor_last_restart_at = now
                _email_supervisor_last_restart_wall = datetime.now(timezone.utc)
                return True
            return False
        # Dead worker: honor the exponential backoff (no cap-based pause).
        backoff = _email_supervisor_backoff_seconds()
        last_attempt = _email_supervisor_last_attempt_at
        if backoff > 0 and last_attempt is not None:
            elapsed = now - last_attempt
            if elapsed < backoff:
                app.logger.warning(
                    "Email supervisor restart deferred: %.1fs of %.1fs backoff remaining",
                    backoff - elapsed, backoff,
                )
                return False
        # Attempt a restart. The supervisor owns backoff, so bypass the
        # request-path cooldown; ensure() is still lock-guarded and idempotent.
        old_thread = thread
        _email_supervisor_last_attempt_at = now
        _email_supervisor_consecutive_attempts += 1
        ensure_email_system(start_supervisor=False, ignore_restart_cooldown=True)
        new_thread = _email_worker_thread
        if (new_thread is not None and new_thread is not old_thread
                and new_thread.is_alive()):
            _email_supervisor_restart_count += 1
            _email_supervisor_consecutive_restarts += 1
            _email_supervisor_last_restart_at = now
            _email_supervisor_last_restart_wall = datetime.now(timezone.utc)
            app.logger.warning(
                "Email supervisor restarted dead worker (successful restarts=%d, consecutive=%d, next backoff=%.0fs)",
                _email_supervisor_restart_count,
                _email_supervisor_consecutive_restarts,
                _email_supervisor_backoff_seconds(),
            )
            return True
        app.logger.warning(
            "Email supervisor restart attempt %d did not produce a live worker; backing off %.0fs",
            _email_supervisor_consecutive_attempts,
            _email_supervisor_backoff_seconds(),
        )
        return False
    except (SystemExit, KeyboardInterrupt):
        # Fatal process-level control exception: do not swallow it or convert
        # it into endless recovery. Re-raise after the state above is consistent.
        raise
    except BaseException:
        try:
            app.logger.exception("Email supervisor check failed; continuing")
        except Exception:
            pass
        return False


def _email_supervisor_loop() -> None:
    """Supervisor thread entry point: liveness checks every few seconds."""
    while True:
        if (not _email_supervisor_enabled or _email_supervisor_stop.is_set()
                or _email_shutting_down):
            try:
                app.logger.info("Email supervisor thread exiting")
            except Exception:
                pass
            return
        try:
            _email_supervisor_check()
        except (SystemExit, KeyboardInterrupt):
            # Fatal process-level control exception: do not swallow or loop.
            raise
        except BaseException:
            try:
                app.logger.exception(
                    "Email supervisor loop unexpected non-fatal error; continuing")
            except Exception:
                pass
        if _email_supervisor_stop.wait(_EMAIL_SUPERVISOR_INTERVAL_SECONDS):
            return


def _ensure_email_supervisor() -> None:
    """Start the supervisor thread exactly once (idempotent)."""
    global _email_supervisor_thread
    if not _email_supervisor_enabled or _email_shutting_down:
        return
    with _email_supervisor_start_lock:
        if not _email_supervisor_enabled or _email_shutting_down:
            return
        if _email_supervisor_thread is not None and _email_supervisor_thread.is_alive():
            return
        _email_supervisor_stop.clear()
        _email_supervisor_thread = threading.Thread(
            target=_email_supervisor_loop,
            daemon=True,
            name="nisanho-email-supervisor",
        )
        _email_supervisor_thread.start()
        app.logger.info("Email supervisor thread started")


def _stop_email_supervisor(timeout: float = 5.0) -> None:
    """Stop the supervisor thread and clear its state. Test/teardown helper."""
    global _email_supervisor_thread
    _email_supervisor_stop.set()
    with _email_supervisor_start_lock:
        thread = _email_supervisor_thread
    if thread is not None:
        thread.join(timeout=timeout)
        if not thread.is_alive():
            with _email_supervisor_start_lock:
                _email_supervisor_thread = None


def _begin_email_shutdown(timeout: float = 5.0) -> None:
    """Stop the email worker/supervisor and prevent restarts.

    Idempotent. Called from atexit and from Gunicorn's worker_exit hook so a
    graceful/shutdown termination does not leave threads restarting or
    processing after the application is going down. The shutdown flag makes
    ensure_email_system() a no-op, so in-flight requests cannot resurrect the
    worker during shutdown.
    """
    global _email_shutting_down
    with _email_system_lock:
        _email_shutting_down = True
        worker = _email_worker_thread
        with _email_supervisor_start_lock:
            _email_shutting_down = True
            supervisor = _email_supervisor_thread
    _email_supervisor_stop.set()
    _email_worker_stop.set()
    _email_worker_wake.set()
    if worker is not None:
        worker.join(timeout=timeout)
        if worker.is_alive():
            app.logger.warning(
                "Email worker did not stop within %.0fs during shutdown", timeout)
    if supervisor is not None:
        supervisor.join(timeout=min(timeout, 2.0))
        if supervisor.is_alive():
            app.logger.warning(
                "Email supervisor did not stop within %.0fs during shutdown",
                min(timeout, 2.0),
            )
    app.logger.info(
        "Email system shutdown complete (worker_alive=%s supervisor_alive=%s)",
        worker is not None and worker.is_alive(),
        supervisor is not None and supervisor.is_alive(),
    )


atexit.register(_begin_email_shutdown)


def _email_worker_loop() -> None:
    """Background worker loop: process pending emails every 10 seconds,
    or immediately when woken by send_email(). Sends happen in this
    background thread, never in the HTTP request thread.

    The entire loop body is wrapped in exception handling so ordinary errors
    (including at Event.wait() or logging calls) cannot kill the worker thread
    silently. Fatal process-level control exceptions (SystemExit,
    KeyboardInterrupt) are logged and re-raised rather than swallowed or
    converted into endless recovery. The loop exits when _email_worker_stop is
    set, shutdown has begun, or the process terminates.
    """
    iteration = 0
    startup_logged = False
    while True:
        # Check the stop/shutdown flags at the top of each iteration so
        # stop_email_worker() or application shutdown can terminate the loop
        # promptly. The log is guarded so a logging or flushing failure cannot
        # terminate this thread.
        if _email_worker_stop.is_set() or _email_shutting_down:
            try:
                app.logger.info("Email worker loop exiting after %d iterations", iteration)
            except Exception:
                pass
            return
        try:
            iteration += 1
            if not startup_logged:
                # Startup log moved inside the exception-protected section so
                # a logging/flush failure cannot kill the worker thread.
                try:
                    app.logger.info("Email worker loop entering main cycle")
                except Exception:
                    pass
                startup_logged = True
            app.logger.debug(
                "Email worker loop iteration %d; waiting up to 10s for wake signal",
                iteration,
            )
            # Wait up to 10s, or return immediately when send_email()
            # sets the wake flag.
            _email_worker_wake.wait(10.0)
            _email_worker_wake.clear()
            if _email_worker_stop.is_set():
                try:
                    app.logger.info("Email worker loop exiting after %d iterations", iteration)
                except Exception:
                    pass
                return
            try:
                _process_email_queue()
            except Exception:
                # Never let an unhandled exception kill the worker thread.
                # Guard the logging call too so a broken logger cannot raise.
                try:
                    app.logger.exception(
                        "Email worker queue processing failed at iteration %d; continuing",
                        iteration,
                    )
                except Exception:
                    pass
        except (SystemExit, KeyboardInterrupt):
            # Fatal process-level control exception: log diagnostics and
            # re-raise instead of swallowing it or looping forever.
            try:
                app.logger.exception(
                    "Email worker terminating on fatal exit/signal at iteration %d",
                    iteration,
                )
            except Exception:
                pass
            raise
        except BaseException:
            # Non-fatal BaseException (e.g. GeneratorExit) outside
            # _process_email_queue(): log diagnostics and continue. The
            # logging call is guarded so a broken logger cannot re-raise.
            try:
                app.logger.exception(
                    "Email worker loop unexpected non-fatal error at iteration %d; continuing",
                    iteration,
                )
            except Exception:
                pass

# Proactively ensure the email system (table + worker) is initialized at
# module import time under Gunicorn (app:app), where main() is never executed.
# Without this, the background worker thread is only created lazily on the
# first send_email() call, so a freshly restarted production process with no
# queued email would never start the worker and emails would stay pending.
# ensure_email_system() is idempotent: locks, initialized flag, and the
# is_alive() guard prevent duplicate DB init and duplicate worker threads.
try:
    ensure_email_system()
except Exception:
    app.logger.exception("Email worker initialization skipped at import")


def start_email_worker() -> None:
    """Start the background email worker thread (idempotent).

    Uses the same lock as ensure_email_system() so concurrent callers
    cannot create duplicate worker threads. Updates _email_worker_started
    whenever a new thread is created.
    """
    ensure_email_system()
    global _email_worker_thread, _email_worker_started, _email_worker_last_restart_time
    with _email_system_lock:
        if _email_worker_thread is None or not _email_worker_thread.is_alive():
            _email_worker_stop.clear()
            _email_worker_thread = threading.Thread(
                target=_email_worker_loop,
                daemon=True,
                name="nisanho-email-worker",
            )
            _email_worker_thread.start()
            _email_worker_started = True
            _email_worker_last_restart_time = time.monotonic()
            app.logger.info("Email worker thread started via start_email_worker()")
        else:
            app.logger.debug("Email worker thread already running via start_email_worker()")


def stop_email_worker() -> None:
    """Stop the background email worker thread and wait for full termination.

    Signals the worker to stop, wakes it so it can observe the stop flag,
    then joins. Only after confirming the thread has terminated are
    _email_worker_thread and _email_worker_started reset, so the health
    endpoint never reports stale state.
    """
    global _email_worker_thread, _email_worker_started, _email_worker_last_restart_time
    _email_worker_stop.set()
    _email_worker_wake.set()
    with _email_system_lock:
        thread = _email_worker_thread
    if thread is not None:
        thread.join(timeout=10.0)
        if thread.is_alive():
            app.logger.warning("Email worker thread did not terminate within 10s")
            # Thread still alive; do not reset _email_worker_thread or
            # _email_worker_started yet, but clear cooldown so a subsequent
            # restart attempt is not blocked by a stale timestamp.
            _email_worker_last_restart_time = None
            return
        # Thread terminated; now reset state so health is accurate.
        with _email_system_lock:
            _email_worker_thread = None
            _email_worker_started = False
        app.logger.info("Email worker thread stopped")
    # Always clear cooldown after a stop attempt so a subsequent restart
    # is not blocked by a stale cooldown timestamp.
    _email_worker_last_restart_time = None


def _update_contact_reply_email_status(reply_id, sent, error):
    sent_at = datetime.utcnow() if sent else None
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                "UPDATE contact_message_replies SET email_sent = %s, email_error = %s, email_sent_at = %s WHERE id = %s",
                (bool(sent), error, sent_at, reply_id),
            )
        else:
            cur.execute(
                _translate_query(
                    "UPDATE contact_message_replies SET email_sent = ?, email_error = ?, email_sent_at = ? WHERE id = ?"
                ),
                (int(sent), error, sent_at, reply_id),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        app.logger.exception(f"Failed to update reply email status for reply {reply_id}")
    finally:
        _release_db_connection(conn)


def _save_contact_reply(message_id, admin_id, reply_content):
    """Insert a contact_message_replies row (email pending); return its id."""
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                """
                INSERT INTO contact_message_replies
                (contact_message_id, admin_id, reply_content, email_sent, email_error, email_sent_at, created_at)
                VALUES (%s, %s, %s, FALSE, NULL, NULL, NOW())
                RETURNING id
                """,
                (message_id, admin_id, reply_content),
            )
            reply_id = cur.fetchone()[0]
        else:
            cur.execute(
                _translate_query(
                    """
                    INSERT INTO contact_message_replies
                    (contact_message_id, admin_id, reply_content, email_sent, email_error, email_sent_at, created_at)
                    VALUES (?, ?, ?, 0, NULL, NULL, GETDATE())
                    """
                ),
                (message_id, admin_id, reply_content),
            )
            reply_id = cur.lastrowid
        conn.commit()
        return reply_id
    except Exception:
        conn.rollback()
        raise
    finally:
        _release_db_connection(conn)


def _requeue_contact_reply_email(reply_id: int) -> tuple[str, int | None]:
    """Reset the existing queue row for a contact reply so it can be retried.

    Returns (action, email_id) where action is one of:
      requeued | pending | failed | sent | busy | missing | error

    Reusing the existing row prevents duplicate queued emails when an admin
    retries a reply whose original delivery attempt is still recoverable. If
    the row is already 'sent', retry is rejected without sending again.
    """
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                """
                SELECT id, status FROM email_notifications
                WHERE related_type = 'contact_reply' AND related_id = %s
                  AND status IN ('pending', 'failed')
                ORDER BY CASE WHEN status = 'pending' THEN 0 ELSE 1 END, id ASC
                LIMIT 1
                """,
                (reply_id,),
            )
            row = cur.fetchone()
            if row is None:
                cur.execute(
                    "SELECT id, status FROM email_notifications WHERE related_type = 'contact_reply' AND related_id = %s ORDER BY id DESC LIMIT 1",
                    (reply_id,),
                )
                row = cur.fetchone()
                if row is None:
                    return ("missing", None)
                email_id, status = row
                if status == "sent":
                    return ("sent", email_id)
                return ("busy", email_id)
            email_id, status = row
            if status == "pending":
                cur.execute(
                    "UPDATE email_notifications SET status = 'pending', retry_count = 0, error_message = NULL, next_retry_at = NOW() WHERE id = %s AND status = 'pending'",
                    (email_id,),
                )
            else:
                cur.execute(
                    "UPDATE email_notifications SET status = 'pending', retry_count = 0, error_message = NULL, next_retry_at = NOW() WHERE id = %s AND status = 'failed'",
                    (email_id,),
                )
            conn.commit()
            return ("requeued", email_id)
        # MariaDB / SQLite
        cur.execute(_translate_query(
            """
            SELECT id, status FROM email_notifications
            WHERE related_type = 'contact_reply' AND related_id = ?
              AND status IN ('pending', 'failed')
            ORDER BY CASE WHEN status = 'pending' THEN 0 ELSE 1 END, id ASC
            LIMIT 1
            """,
            (reply_id,),
        ))
        row = cur.fetchone()
        if row is None:
            cur.execute(_translate_query(
                "SELECT id, status FROM email_notifications WHERE related_type = 'contact_reply' AND related_id = ? ORDER BY id DESC LIMIT 1",
                (reply_id,),
            ))
            row = cur.fetchone()
            if row is None:
                return ("missing", None)
            email_id, status = row
            if status == "sent":
                return ("sent", email_id)
            return ("busy", email_id)
        email_id, status = row
        if status == "pending":
            cur.execute(_translate_query(
                "UPDATE email_notifications SET status = 'pending', retry_count = 0, error_message = NULL, next_retry_at = CURRENT_TIMESTAMP WHERE id = ? AND status = 'pending'",
                (email_id,),
            ))
        else:
            cur.execute(_translate_query(
                "UPDATE email_notifications SET status = 'pending', retry_count = 0, error_message = NULL, next_retry_at = CURRENT_TIMESTAMP WHERE id = ? AND status = 'failed'",
                (email_id,),
            ))
        conn.commit()
        return ("requeued", email_id)
    except Exception:
        conn.rollback()
        app.logger.exception("Failed to requeue contact reply email")
        return ("error", None)
    finally:
        _release_db_connection(conn)


def generate_password_reset_token(user_id: int, email: str) -> str:
    """Generate a signed password reset token valid for 1 hour."""
    return password_reset_serializer.dumps(
        {"user_id": user_id, "email": email}, salt="password-reset"
    )


def verify_password_reset_token(token: str, max_age: int = 3600) -> dict | None:
    """Verify a password reset token. Returns payload dict or None if invalid/expired."""
    try:
        return password_reset_serializer.loads(token, salt="password-reset", max_age=max_age)
    except Exception:
        return None


def fetch_all(query, params=()):
    query = _translate_query(query)
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(query, params)
        return rows_to_dicts(cur)
    finally:
        if conn:
            _release_db_connection(conn)


def fetch_one(query, params=()):
    query = _translate_query(query)
    rows = fetch_all(query, params)
    return rows[0] if rows else None


def execute(query, params=(), commit=False):
    query = _translate_query(query)
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(query, params)
        if commit:
            conn.commit()
        return cur
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            _release_db_connection(conn)


def validate_order_payload(data):
    errors = {}
    full_name = clean_text(data.get("fullName"), 200)
    company_name = clean_text(data.get("companyName"), 200)
    email = clean_text(data.get("email"), 200).lower()
    phone = clean_text(data.get("phone"), 50)
    service = clean_text(data.get("service"), 100)
    shipping_method = clean_text(data.get("shippingMethod"), 50) or "Not Sure"
    origin = clean_text(data.get("origin"), 200)
    destination = clean_text(data.get("destination"), 200)
    cargo_type = clean_text(data.get("cargoType"), 200)
    weight = clean_text(data.get("weight"), 100)
    message = clean_text(data.get("message"), 4000)

    if not full_name:
        errors["fullName"] = "Full name is required."
    if not email or not EMAIL_RE.fullmatch(email):
        errors["email"] = "A valid email address is required."
    if not phone or not PHONE_RE.fullmatch(phone):
        errors["phone"] = "A valid phone number is required."
    if not service:
        errors["service"] = "Service required is required."

    cleaned = {
        "full_name": full_name,
        "company_name": company_name or None,
        "email": email or None,
        "phone": phone or None,
        "service_required": service or None,
        "shipping_method": shipping_method,
        "origin": origin or None,
        "destination": destination or None,
        "cargo_type": cargo_type or None,
        "weight": weight or None,
        "message": message or None,
    }
    return cleaned, errors


def validate_contact_payload(data):
    full_name = clean_text(data.get("fullName"), 200)
    email = clean_text(data.get("email"), 200).lower()
    subject = clean_text(data.get("subject"), 200)
    message = clean_text(data.get("message"), 4000)
    errors = {}
    if not full_name:
        errors["fullName"] = "Full name is required."
    if not email or not EMAIL_RE.fullmatch(email):
        errors["email"] = "A valid email address is required."
    if not message:
        errors["message"] = "A message is required."
    return {"full_name": full_name, "email": email, "subject": subject or None, "message": message}, errors


def generate_tracking_number(order_id):
    return f"NIS-{datetime.now().strftime('%Y')}-{int(order_id):04d}"


def _parse_dt(value):
    """Parse datetime from string (SQLite) or return as-is (SQL Server)."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return None
    return value


def table_has_column(table, column):
    if is_using_sqlite():
        row = fetch_one(
            "SELECT 1 AS ok FROM pragma_table_info(?) WHERE name=?",
            (table, column),
        )
    elif is_using_mariadb():
        row = fetch_one(
            """
            SELECT 1 AS ok
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?
            """,
            (table, column),
        )
    elif is_using_postgresql():
        row = fetch_one(
            """
            SELECT 1 AS ok
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = 'public' AND TABLE_NAME = ? AND COLUMN_NAME = ?
            """,
            (table, column),
        )
    else:
        row = fetch_one(
            """
            SELECT 1 AS ok
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ? AND COLUMN_NAME = ?
            """,
            (table, column),
        )
    return bool(row)


_table_exists_cache = set()


def table_exists(table):
    # Positive results are cached for the process lifetime (schema changes
    # are additive migrations + restart); avoids an INFORMATION_SCHEMA query
    # (and, on Neon, a fresh round-trip) on every call.
    if table in _table_exists_cache:
        return True
    if is_using_sqlite():
        row = fetch_one(
            "SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name=?",
            (table,),
        )
    elif is_using_mariadb():
        row = fetch_one(
            "SELECT 1 AS ok FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME=?",
            (table,),
        )
    elif is_using_postgresql():
        row = fetch_one(
            "SELECT 1 AS ok FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='public' AND TABLE_NAME=?",
            (table,),
        )
    else:
        row = fetch_one(
            "SELECT 1 AS ok FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='dbo' AND TABLE_NAME=?",
            (table,),
        )
    if row:
        _table_exists_cache.add(table)
    return bool(row)


def require_admin_users_table():
    if not table_exists("admin_users"):
        raise RuntimeError("admin_users table is missing. Run database migrations first.")


def get_admin_user(email):
    require_admin_users_table()
    version_col = ", auth_version" if _auth_version_column_exists("admin_users") else ""
    if is_using_sqlite():
        return fetch_one(
            f"SELECT id, email, password_hash, is_active{version_col} FROM admin_users WHERE LOWER(email)=LOWER(?) LIMIT 1",
            (email,),
        )
    elif is_using_mariadb() or is_using_postgresql():
        return fetch_one(
            f"SELECT id, email, password_hash, is_active{version_col} FROM admin_users WHERE LOWER(email)=LOWER(?) LIMIT 1",
            (email,),
        )
    return fetch_one(
        f"SELECT TOP 1 id, email, password_hash, is_active{version_col} FROM dbo.admin_users WHERE LOWER(email)=LOWER(?)",
        (email,),
    )


def create_admin_account(email):
    email = clean_text(email, 200).lower()
    if not EMAIL_RE.fullmatch(email):
        raise ValueError("Enter a valid administrator email address.")
    require_admin_users_table()
    if get_admin_user(email):
        raise ValueError("An administrator with that email already exists.")

    password = getpass("New administrator password (at least 12 characters): ")
    confirmation = getpass("Confirm administrator password: ")
    if len(password) < 12:
        raise ValueError("The password must contain at least 12 characters.")
    if password != confirmation:
        raise ValueError("The passwords do not match.")

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_sqlite():
            cur.execute(
                """
                INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                VALUES (?, ?, ?, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                """,
                (email, generate_password_hash(password), "Administrator"),
            )
        elif is_using_mariadb() or is_using_mariadb_pymysql():
            cur.execute(
                """
                INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                VALUES (%s, %s, %s, 1, NOW(), NOW())
                """,
                (email, generate_password_hash(password), "Administrator"),
            )
        elif is_using_postgresql():
            cur.execute(
                """
                INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                VALUES (%s, %s, %s, TRUE, NOW(), NOW())
                """,
                (email, generate_password_hash(password), "Administrator"),
            )
        else:
            cur.execute(
                """
                INSERT INTO dbo.admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                VALUES (?, ?, ?, 1, GETDATE(), GETDATE())
                """,
                (email, generate_password_hash(password), "Administrator"),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        _release_db_connection(conn)


_AUTH_VERSION_COLUMN_CACHE = {}
_AUTH_VERSION_MIGRATION_RETRIED = False
_AUTH_VERSION_MIGRATION_LOCK = threading.Lock()
_AUTH_VERSION_MIGRATION_COOLDOWN_SECONDS = 60.0
_AUTH_VERSION_MIGRATION_LAST_ATTEMPT = None
_AUTH_VERSION_MIGRATION_FAILED = False


def _auth_table(table):
    """Return the qualified table name for the active backend."""
    if is_using_sqlite() or is_using_mariadb() or is_using_mariadb_pymysql() or is_using_postgresql():
        return table
    return f"dbo.{table}"


def _auth_version_column_exists_raw(table):
    """Uncached check whether the active backend's table has auth_version."""
    exists = False
    try:
        if is_using_sqlite():
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute(f"PRAGMA table_info({table})")
                exists = any(row[1] == "auth_version" for row in cur.fetchall())
            finally:
                _release_db_connection(conn)
        elif is_using_mariadb() or is_using_mariadb_pymysql():
            row = fetch_one(
                "SELECT COUNT(*) AS c FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                (table,),
            )
            exists = bool(row and row["c"])
        elif is_using_postgresql():
            row = fetch_one(
                "SELECT COUNT(*) AS c FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                (table,),
            )
            exists = bool(row and row["c"])
        else:
            row = fetch_one(
                "SELECT COUNT(*) AS c FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                (table,),
            )
            exists = bool(row and row["c"])
    except Exception:
        app.logger.exception("Could not determine whether %s has an auth_version column.", table)
        exists = False
    return exists


def _auth_version_column_exists(table):
    """Cache whether the active backend's table has the auth_version column."""
    global _AUTH_VERSION_MIGRATION_LAST_ATTEMPT, _AUTH_VERSION_MIGRATION_FAILED
    if table in _AUTH_VERSION_COLUMN_CACHE:
        return _AUTH_VERSION_COLUMN_CACHE[table]
    exists = _auth_version_column_exists_raw(table)
    if exists:
        _AUTH_VERSION_COLUMN_CACHE[table] = True
        return True
    # Lazy, cooldown-gated retry so a failed/skipped migration does not silently
    # disable session revocation, while avoiding a migration attempt on every
    # request.
    now = time.monotonic()
    with _AUTH_VERSION_MIGRATION_LOCK:
        if table in _AUTH_VERSION_COLUMN_CACHE:
            return _AUTH_VERSION_COLUMN_CACHE[table]
        exists = _auth_version_column_exists_raw(table)
        if exists:
            _AUTH_VERSION_COLUMN_CACHE[table] = True
            return True
        retry = (_AUTH_VERSION_MIGRATION_LAST_ATTEMPT is None
                 or (now - _AUTH_VERSION_MIGRATION_LAST_ATTEMPT)
                 >= _AUTH_VERSION_MIGRATION_COOLDOWN_SECONDS)
        if retry:
            _AUTH_VERSION_MIGRATION_LAST_ATTEMPT = now
            try:
                _ensure_auth_version_columns()
            except Exception:
                app.logger.exception("Auth-version migration retry failed for %s", table)
            exists = _auth_version_column_exists_raw(table)
            if not exists:
                _AUTH_VERSION_MIGRATION_FAILED = True
                app.logger.error(
                    "auth_version column still missing on %s after migration; "
                    "session revocation disabled until the migration succeeds.",
                    table,
                )
            else:
                _AUTH_VERSION_MIGRATION_FAILED = False
        _AUTH_VERSION_COLUMN_CACHE[table] = exists
        return exists


def _validate_session_auth(table, user_id, auth_version):
    """Validate session auth_version against the database.

    Returns a tuple (authenticated, available):
      - (True, True)   VALID:  DB confirms auth_version matches.
      - (False, True)  INVALID: DB confirms session is revoked or invalid.
      - (False, False) UNAVAILABLE: DB cannot be reached; session preserved.

    Never clears the session on transient DB failures. Returns UNAVAILABLE so
    callers can return HTTP 503 (preserving the session cookie) or refuse
    Socket.IO room membership without invalidating the browser session.
    """
    if not _auth_version_column_exists(table):
        app.logger.error(
            "auth_version column missing on %s; session revocation unavailable. "
            "Migration failed or not applied; returning 503 until resolved.",
            table,
        )
        return False, False
    if auth_version is None:
        return False, True
    try:
        row = fetch_one(
            _translate_query(f"SELECT auth_version FROM {_auth_table(table)} WHERE id = ?"), (user_id,)
        )
    except Exception:
        app.logger.exception("Auth version lookup failed for %s id=%s; DB unavailable.", table, user_id)
        return False, False
    authenticated = row is not None and int(row.get("auth_version") or 0) == int(auth_version)
    return authenticated, True


def _bump_auth_version(table, user_id):
    """Increment the account's auth_version, invalidating older session cookies."""
    if not _auth_version_column_exists(table):
        return
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            _translate_query(f"UPDATE {_auth_table(table)} SET auth_version = auth_version + 1 WHERE id = ?"),
            (user_id,),
        )
        conn.commit()
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to increment auth_version for %s id=%s.", table, user_id)
    finally:
        if conn:
            _release_db_connection(conn)


def _ensure_auth_version_columns():
    """Idempotently add auth_version columns to admin_users and customers.

    Production tables created before auth_version was introduced lack the
    column; CREATE TABLE IF NOT EXISTS never adds columns to existing tables,
    so an explicit ALTER is required. Runs safely on every backend and is a
    no-op when the column already exists. Never raises; failures are logged so
    they are never silent. Duplicate-column errors from concurrent migrations
    are treated as success.
    """
    with _AUTH_VERSION_MIGRATION_LOCK:
        for table in ("admin_users", "customers"):
            # Resolve whether the column exists.
            exists = False
            try:
                if is_using_sqlite():
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(f"PRAGMA table_info({table})")
                        exists = any(row[1] == "auth_version" for row in cur.fetchall())
                    finally:
                        _release_db_connection(conn)
                elif is_using_mariadb() or is_using_mariadb_pymysql():
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM information_schema.COLUMNS "
                        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                        (table,),
                    )
                    exists = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
                elif is_using_postgresql():
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM information_schema.COLUMNS "
                        "WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                        (table,),
                    )
                    exists = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
                else:
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM INFORMATION_SCHEMA.COLUMNS "
                        "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ? AND COLUMN_NAME = 'auth_version'",
                        (table,),
                    )
                    exists = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
            except Exception:
                app.logger.exception("Could not check auth_version column on %s", table)
                continue
            if exists:
                continue
            # Table must exist before altering.
            table_present = False
            try:
                if is_using_sqlite():
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
                        )
                        table_present = cur.fetchone() is not None
                    finally:
                        _release_db_connection(conn)
                elif is_using_mariadb() or is_using_mariadb_pymysql():
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM information_schema.TABLES "
                        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", (table,)
                    )
                    table_present = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
                elif is_using_postgresql():
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM information_schema.TABLES "
                        "WHERE TABLE_SCHEMA = CURRENT_SCHEMA() AND TABLE_NAME = ?", (table,)
                    )
                    table_present = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
                else:
                    row = fetch_one(
                        "SELECT COUNT(*) AS c FROM INFORMATION_SCHEMA.TABLES "
                        "WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = ?", (table,)
                    )
                    table_present = bool(row and (row.get("c") if isinstance(row, dict) else row[0]))
            except Exception:
                app.logger.exception("Could not check existence of %s", table)
                continue
            if not table_present:
                continue
            try:
                if is_using_sqlite():
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(f"ALTER TABLE {table} ADD COLUMN auth_version INTEGER NOT NULL DEFAULT 0")
                        conn.commit()
                    finally:
                        _release_db_connection(conn)
                elif is_using_mariadb() or is_using_mariadb_pymysql():
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(_translate_query(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS auth_version INT NOT NULL DEFAULT 0"))
                        conn.commit()
                    finally:
                        _release_db_connection(conn)
                elif is_using_postgresql():
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS auth_version INTEGER NOT NULL DEFAULT 0")
                        conn.commit()
                    finally:
                        _release_db_connection(conn)
                else:
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.execute(
                            f"IF NOT EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID('dbo.{table}') AND name = 'auth_version') "
                            f"ALTER TABLE dbo.{table} ADD auth_version INT NOT NULL DEFAULT 0"
                        )
                        conn.commit()
                    finally:
                        _release_db_connection(conn)
                app.logger.info("Added auth_version column to %s", table)
            except Exception as exc:
                msg = str(exc).lower()
                if ("duplicate column" in msg or "already exists" in msg
                        or "duplicate column name" in msg or "column names in each table must be unique" in msg):
                    app.logger.info("auth_version column already present on %s (concurrent migration)", table)
                else:
                    app.logger.exception("Failed to add auth_version column to %s", table)
    # Invalidate the existence cache so callers see the new state.
    _AUTH_VERSION_COLUMN_CACHE.pop("admin_users", None)
    _AUTH_VERSION_COLUMN_CACHE.pop("customers", None)


def login_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("admin_id"):
            return redirect(url_for("admin_login", next=request.path))
        authenticated, available = _validate_session_auth("admin_users", session.get("admin_id"), session.get("admin_auth_version"))
        if not available:
            # DB unreachable: preserve session, return 503, retry on next request.
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Authentication service temporarily unavailable."}), 503
            return "Authentication service temporarily unavailable. Please try again.", 503
        if not authenticated:
            session.clear()
            flash("Your session has expired. Please sign in again.", "error")
            return redirect(url_for("admin_login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


def get_csrf_token():
    token = session.get("csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["csrf_token"] = token
    return token


@app.context_processor
def inject_globals():
    admin_id = session.get("admin_id")
    unread_count = 0
    if admin_id:
        try:
            unread_count = get_admin_notification_unread_count(admin_id)
        except Exception:
            unread_count = 0
    return {
        "csrf_token": get_csrf_token,
        "current_year": datetime.now().year,
        "admin_email": session.get("admin_email"),
        "admin_notification_unread_count": unread_count,
    }


@app.before_request
def csrf_protect():
    if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
        if request.path in {"/api/contact", "/api/reliability/js-error"}:
            return
        token = session.get("csrf_token")
        sent = request.headers.get("X-CSRFToken") or request.form.get("csrf_token")
        if request.is_json:
            payload = request.get_json(silent=True) or {}
            sent = sent or payload.get("csrf_token")
        if not token or not sent or not secrets.compare_digest(str(token), str(sent)):
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Invalid or missing CSRF token."}), 400
            # Auth forms: token/session may be stale (expired cookie, app
            # restart, back-forward-cache page). Still reject the POST, but
            # send the user back to a fresh form with an explanation instead
            # of a bare 400 page; the fresh GET issues a valid token/cookie.
            if request.path in {"/login", "/customer/register", "/admin/login", "/forgot-password"} or request.path.startswith("/reset-password/"):
                flash("Your session has expired for security reasons. Please reload this page and try again.", "error")
                target = request.path
                nxt = request.args.get("next") or request.form.get("next")
                if nxt and request.path in {"/login", "/admin/login"}:
                    target = target + "?" + urlencode({"next": nxt})
                return redirect(target)
            abort(400, description="Invalid or missing CSRF token.")


@app.template_filter("datetimeformat")
def datetimeformat(value, fmt="%b %d, %Y %I:%M %p"):
    if value is None:
        return "-"
    if hasattr(value, "strftime"):
        return value.strftime(fmt)
    return str(value)


def clean_text(value, max_len=200):
    text = value.strip() if isinstance(value, str) else ""
    return text[:max_len] if len(text) > max_len else text


def _insert_order(cur, tracking_number, payload, customer_id=None):
    """Insert order and return new ID (works with SQL Server, SQLite, MariaDB, and PostgreSQL)."""
    if is_using_sqlite():
        cur.execute(
            """
            INSERT INTO orders
                (tracking_number, customer_id, full_name, company_name, email, phone,
                 service_required, shipping_method, origin, destination,
                 cargo_type, weight, message, status, submission_date, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                tracking_number,
                customer_id,
                payload["full_name"],
                payload["company_name"],
                payload["email"],
                payload["phone"],
                payload["service_required"],
                payload["shipping_method"],
                payload["origin"],
                payload["destination"],
                payload["cargo_type"],
                payload["weight"],
                payload["message"],
            ),
        )
        return cur.lastrowid
    elif is_using_mariadb() or is_using_mariadb_pymysql():
        cur.execute(
            """
            INSERT INTO orders
                (tracking_number, customer_id, full_name, company_name, email, phone,
                 service_required, shipping_method, origin, destination,
                 cargo_type, weight, message, status, submission_date, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', NOW(), NOW(), NOW())
            """,
            (
                tracking_number,
                customer_id,
                payload["full_name"],
                payload["company_name"],
                payload["email"],
                payload["phone"],
                payload["service_required"],
                payload["shipping_method"],
                payload["origin"],
                payload["destination"],
                payload["cargo_type"],
                payload["weight"],
                payload["message"],
            ),
        )
        return cur.lastrowid
    elif is_using_postgresql():
        cur.execute(
            """
            INSERT INTO orders
                (tracking_number, customer_id, full_name, company_name, email, phone,
                 service_required, shipping_method, origin, destination,
                 cargo_type, weight, message, status, submission_date, created_at, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', NOW(), NOW(), NOW())
            RETURNING id
            """,
            (
                tracking_number,
                customer_id,
                payload["full_name"],
                payload["company_name"],
                payload["email"],
                payload["phone"],
                payload["service_required"],
                payload["shipping_method"],
                payload["origin"],
                payload["destination"],
                payload["cargo_type"],
                payload["weight"],
                payload["message"],
            ),
        )
        return cur.fetchone()[0]
    else:
        cur.execute(
            """
            INSERT INTO dbo.orders
                (tracking_number, customer_id, full_name, company_name, email, phone,
                 service_required, shipping_method, origin, destination,
                 cargo_type, weight, message, status, submission_date, created_at, updated_at)
            OUTPUT INSERTED.id
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', GETDATE(), GETDATE(), GETDATE())
            """,
            (
                tracking_number,
                customer_id,
                payload["full_name"],
                payload["company_name"],
                payload["email"],
                payload["phone"],
                payload["service_required"],
                payload["shipping_method"],
                payload["origin"],
                payload["destination"],
                payload["cargo_type"],
                payload["weight"],
                payload["message"],
            ),
        )
        return cur.fetchone()[0]


def validate_contact_payload(data):
    full_name = clean_text(data.get("fullName"), 200)
    email = clean_text(data.get("email"), 200).lower()
    subject = clean_text(data.get("subject"), 200)
    message = clean_text(data.get("message"), 4000)
    errors = {}
    if not full_name:
        errors["fullName"] = "Full name is required."
    if not email or not EMAIL_RE.fullmatch(email):
        errors["email"] = "A valid email address is required."
    if not message:
        errors["message"] = "A message is required."
    return {"full_name": full_name, "email": email, "subject": subject or None, "message": message}, errors


def generate_tracking_number(order_id):
    return f"NIS-{datetime.now().strftime('%Y')}-{int(order_id):04d}"


# ----------------------------------------------------------------------
# Public customer site
# ----------------------------------------------------------------------
@app.route("/")
def customer_home():
    return render_template("customer/index.html", customer_logged_in=bool(session.get("customer_id")))


# ----------------------------------------------------------------------
# Customer authentication and dashboard
# ----------------------------------------------------------------------
@app.route("/login", methods=["GET", "POST"])
@limiter.limit("10 per minute")
def customer_login():
    if session.get("customer_id"):
        return redirect(url_for("customer_dashboard"))

    if request.method == "POST":
        email = clean_text(request.form.get("email"), 200).lower()
        password = request.form.get("password") or ""
        if not EMAIL_RE.fullmatch(email):
            flash("Please enter a valid email address.", "error")
            return render_template("customer/login.html", next=request.args.get("next", "")), 400

        customer = fetch_one(
            "SELECT id, email, password_hash, is_active, auth_version FROM dbo.customers WHERE LOWER(email) = LOWER(?)"
            if _auth_version_column_exists("customers")
            else "SELECT id, email, password_hash, is_active FROM dbo.customers WHERE LOWER(email) = LOWER(?)",
            (email,),
        )
        valid = bool(customer and customer.get("is_active", 1) and customer.get("password_hash") and check_password_hash(customer["password_hash"], password))
        if valid:
            # Do not wipe a concurrent admin session in the same browser; only
            # reset customer-related keys so admin and customer authentication
            # stay isolated across tabs and concurrent requests.
            for k in ("customer_id", "customer_email", "customer_role",
                      "customer_auth_version", "auth_version"):
                session.pop(k, None)
            session["customer_id"] = customer["id"]
            session["customer_email"] = customer["email"]
            session["customer_role"] = "customer"
            session["auth_version"] = int(customer.get("auth_version") or 0)
            session["customer_auth_version"] = int(customer.get("auth_version") or 0)
            session.permanent = request.form.get("remember") == "on"
            get_csrf_token()
            next_url = request.args.get("next") or request.form.get("next")
            target = urlsplit(next_url) if next_url else None
            if (
                target
                and target.scheme == ""
                and target.netloc == ""
                and target.path.startswith("/customer")
                and not target.path.startswith("//")
                and "\\" not in target.path
            ):
                return redirect(next_url)
            return redirect(url_for("customer_dashboard"))
        flash("Invalid email or password.", "error")
    return render_template("customer/login.html", next=request.args.get("next", ""))


@app.route("/customer/logout", methods=["POST"])
def customer_logout():
    if session.get("customer_id"):
        _bump_auth_version("customers", session.get("customer_id"))
    for k in ("customer_id", "customer_email", "customer_role", "customer_auth_version"):
        session.pop(k, None)
    if not session.get("admin_id"):
        session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("customer_home"))


def customer_required(view):
    @wraps(view)
    def wrapped(*args, **kwargs):
        if not session.get("customer_id"):
            return redirect(url_for("customer_login", next=request.path))
        authenticated, available = _validate_session_auth("customers", session.get("customer_id"), session.get("customer_auth_version"))
        if not available:
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": "Authentication service temporarily unavailable."}), 503
            return "Authentication service temporarily unavailable. Please try again.", 503
        if not authenticated:
            session.clear()
            flash("Your session has expired. Please log in again.", "error")
            return redirect(url_for("customer_login", next=request.path))
        return view(*args, **kwargs)

    return wrapped


@app.route("/customer")
@customer_required
def customer_dashboard():
    customer_id = session.get("customer_id")
    customer = fetch_one(
        "SELECT id, full_name, company_name, email, phone, created_at, updated_at FROM dbo.customers WHERE id = ?",
        (customer_id,),
    )
    if not customer:
        session.pop("customer_id", None)
        flash("Your account could not be found. Please log in again.", "error")
        return redirect(url_for("customer_login"))

    orders = fetch_all(
        """
        SELECT id, tracking_number, service_required, origin, destination, status,
               submission_date, approved_at, approved_by, rejected_at, rejected_by, rejection_reason
        FROM dbo.orders
        WHERE customer_id = ?
           OR (customer_id IS NULL AND LOWER(email) = LOWER(?))
        ORDER BY submission_date DESC, id DESC
        """,
        (customer_id, customer["email"]),
    )
    stats = {
        "total": len(orders),
        "pending": sum(1 for o in orders if str(o.get("status") or "").lower() == "pending"),
        "approved": sum(1 for o in orders if str(o.get("status") or "").lower() == "approved"),
        "rejected": sum(1 for o in orders if str(o.get("status") or "").lower() == "rejected"),
    }
    return render_template("customer/dashboard.html", customer=customer, orders=orders, stats=stats)


@app.route("/customer/orders/<int:order_id>")
@customer_required
def customer_order_details(order_id):
    customer_id = session.get("customer_id")
    customer_email = session.get("customer_email")
    order = fetch_one(
        """
        SELECT o.*, c.id AS linked_customer_id, c.full_name AS customer_full_name,
               c.company_name AS customer_company_name, c.email AS customer_email,
               c.phone AS customer_phone, c.created_at AS customer_created_at
        FROM dbo.orders o
        LEFT JOIN dbo.customers c ON o.customer_id = c.id
        WHERE o.id = ?
          AND (o.customer_id = ?
               OR (o.customer_id IS NULL AND LOWER(o.email) = LOWER(?)))
        """,
        (order_id, customer_id, customer_email),
    )
    if not order:
        flash("Order not found.", "error")
        return redirect(url_for("customer_dashboard"))
    return render_template("customer/order_details.html", order=order)


@app.route("/customer/register", methods=["GET", "POST"])
@limiter.limit("5 per minute")
def customer_register():
    if session.get("customer_id"):
        return redirect(url_for("customer_dashboard"))

    if request.method == "POST":
        full_name = clean_text(request.form.get("full_name"), 200)
        email = clean_text(request.form.get("email"), 200).lower()
        phone = clean_text(request.form.get("phone"), 50)
        password = request.form.get("password") or ""
        confirm = request.form.get("confirm_password") or ""
        errors = {}
        if not full_name:
            errors["full_name"] = "Full name is required."
        if not email or not EMAIL_RE.fullmatch(email):
            errors["email"] = "A valid email address is required."
        if not phone or not PHONE_RE.fullmatch(phone):
            errors["phone"] = "A valid phone number is required."
        if len(password) < 12:
            errors["password"] = "Password must be at least 12 characters."
        if password != confirm:
            errors["confirm_password"] = "Passwords do not match."

        if errors:
            return render_template("customer/register.html", errors=errors), 400

        existing = fetch_one("SELECT id FROM dbo.customers WHERE LOWER(email) = LOWER(?)", (email,))
        if existing:
            flash("An account with that email already exists.", "error")
            return render_template("customer/register.html"), 400

        if is_using_postgresql():
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT INTO customers (full_name, company_name, email, phone, password_hash, is_active, created_at, updated_at)
                    VALUES (%s, NULL, %s, %s, %s, TRUE, NOW(), NOW())
                    """,
                    (full_name, email, phone, generate_password_hash(password)),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                _release_db_connection(conn)
        else:
            execute(
                """
                INSERT INTO dbo.customers (full_name, company_name, email, phone, password_hash, is_active, created_at, updated_at)
                VALUES (?, NULL, ?, ?, ?, 1, GETDATE(), GETDATE())
                """,
                (full_name, email, phone, generate_password_hash(password)),
                commit=True,
            )

        flash("Account created. Please log in.", "success")
        return redirect(url_for("customer_login"))

    return render_template("customer/register.html", errors={})


# ----------------------------------------------------------------------
# Customer password reset
# ----------------------------------------------------------------------
@app.route("/forgot-password", methods=["GET", "POST"])
@limiter.limit("5 per minute")
def forgot_password():
    if session.get("customer_id"):
        return redirect(url_for("customer_dashboard"))

    if request.method == "POST":
        email = clean_text(request.form.get("email"), 200).lower()
        if not EMAIL_RE.fullmatch(email):
            flash("Please enter a valid email address.", "error")
            return render_template("customer/forgot_password.html"), 400

        if is_using_postgresql():
            customer = fetch_one(
                "SELECT id, email FROM dbo.customers WHERE LOWER(email) = LOWER(?) AND is_active = TRUE",
                (email,),
            )
        else:
            customer = fetch_one(
                "SELECT id, email FROM dbo.customers WHERE LOWER(email) = LOWER(?) AND is_active = 1",
                (email,),
            )
        if customer:
            token = generate_password_reset_token(customer["id"], customer["email"])
            reset_url = url_for("reset_password", token=token, _external=True)
            sent, err = send_email(
                customer["email"],
                "Password Reset Request - Nisanho Logistics",
                f"Dear Customer,\n\nYou requested a password reset for your Nisanho Logistics account.\n\nClick the link below to reset your password:\n{reset_url}\n\nThis link expires in 1 hour.\n\nIf you did not request this, please ignore this email.\n\nBest regards,\nNisanho Team",
                html=f"<p>Dear Customer,</p><p>You requested a password reset for your Nisanho Logistics account.</p><p>Click the link below to reset your password:</p><p><a href=\"{reset_url}\">Reset Password</a></p><p>This link expires in 1 hour.</p><p>If you did not request this, please ignore this email.</p><p>Best regards,<br>Nisanho Team</p>",
            )
            if not sent:
                app.logger.warning(f"Failed to send password reset email: {err}")
        # Always show success message to prevent email enumeration
        flash("If an account with that email exists, a password reset link has been sent.", "info")
        return redirect(url_for("customer_login"))

    return render_template("customer/forgot_password.html")


@app.route("/reset-password/<token>", methods=["GET", "POST"])
def reset_password(token):
    if session.get("customer_id"):
        return redirect(url_for("customer_dashboard"))

    payload = verify_password_reset_token(token)
    if not payload:
        flash("Invalid or expired password reset link. Please request a new one.", "error")
        return redirect(url_for("forgot_password"))

    if request.method == "POST":
        password = request.form.get("password") or ""
        confirm = request.form.get("confirm_password") or ""
        if len(password) < 12:
            flash("Password must be at least 12 characters.", "error")
            return render_template("customer/reset_password.html", token=token), 400
        if password != confirm:
            flash("Passwords do not match.", "error")
            return render_template("customer/reset_password.html", token=token), 400

        user_id = payload["user_id"]
        conn = None
        try:
            conn = get_db_connection()
            cur = conn.cursor()
            if is_using_postgresql():
                cur.execute(
                    """
                    UPDATE customers SET password_hash=%s, updated_at=NOW() WHERE id=%s
                    """,
                    (generate_password_hash(password), user_id),
                )
            else:
                cur.execute(
                    _translate_query(
                        """
                        UPDATE dbo.customers SET password_hash=?, updated_at=GETDATE() WHERE id=?
                        """,
                    ),
                    (generate_password_hash(password), user_id),
                )
            conn.commit()
            flash("Your password has been reset successfully. Please log in.", "success")
            return redirect(url_for("customer_login"))
        except Exception:
            if conn:
                conn.rollback()
            app.logger.exception("Failed to reset password.")
            flash("An error occurred while resetting your password. Please try again.", "error")
        finally:
            if conn:
                _release_db_connection(conn)

    return render_template("customer/reset_password.html", token=token)


@app.route("/api/orders", methods=["POST"])
def api_create_order():
    # Require a valid customer session for all order submissions.
    # Unauthenticated requests are rejected before any validation or DB write.
    if not session.get("customer_id"):
        return jsonify({"ok": False, "error": "Customer login required to place an order."}), 401

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        data = request.form.to_dict()
    payload, errors = validate_order_payload(data)
    if errors:
        return jsonify({"ok": False, "errors": errors, "error": "Validation failed."}), 400

    # When a customer is logged in, bind the order to their authenticated
    # session (customer_id and email) rather than trusting the browser-supplied
    # email. Guest checkouts keep the form-supplied values.
    session_customer_id = session.get("customer_id")
    if session_customer_id:
        cust = fetch_one("SELECT id, email FROM dbo.customers WHERE id=?", (session_customer_id,))
        if cust:
            payload["customer_id"] = session_customer_id
            payload["email"] = cust["email"]

    # Idempotency: prevent duplicate order submissions with the same key
    idem_key = request.headers.get("Idempotency-Key")
    if idem_key:
        is_dup, prev_result = check_idempotency(idem_key)
        if is_dup and prev_result:
            return jsonify(prev_result), 200

    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        temporary_tracking_number = f"TEMP-{secrets.token_hex(16).upper()}"
        new_id = _insert_order(cur, temporary_tracking_number, payload, payload.get("customer_id"))
        tracking_number = generate_tracking_number(new_id)
        if is_using_mariadb() or is_using_mariadb_pymysql() or is_using_postgresql():
            cur.execute("UPDATE orders SET tracking_number = %s WHERE id = %s", (tracking_number, new_id))
        else:
            cur.execute("UPDATE orders SET tracking_number = ? WHERE id = ?", (tracking_number, new_id))
        conn.commit()
        result = {"ok": True, "tracking_number": tracking_number, "order_id": new_id}
        if idem_key:
            mark_idempotency_result(idem_key, result)
        try:
            emit_payload = {
                "id": new_id,
                "tracking_number": tracking_number,
                "full_name": payload["full_name"],
                "email": payload["email"],
                "service_required": payload["service_required"],
                "origin": payload["origin"],
                "destination": payload["destination"],
                "status": "pending",
                "submission_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            socketio.emit("order_created", emit_payload, to="admins")
            # Notify the customer who placed the order so their dashboard can
            # refresh without a full page reload (e.g. across tabs).
            if payload.get("customer_id"):
                socketio.emit("order_created", emit_payload, to=f"customer_{payload['customer_id']}")
        except Exception:
            app.logger.exception("Failed to emit order_created event.")
        return jsonify(result), 201
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to save customer order.")
        return jsonify({"ok": False, "error": "The order could not be saved. Please try again later."}), 500
    finally:
        if conn:
            _release_db_connection(conn)


@app.route("/api/tracking/<string:tracking_number>")
def api_track_order(tracking_number):
    tracking_number = clean_text(tracking_number, 50)
    if not tracking_number:
        return jsonify({"ok": False, "error": "A tracking number is required."}), 400
    order = fetch_one(
        """
        SELECT tracking_number, status, submission_date, updated_at, approved_at, rejected_at, customer_id, email
        FROM dbo.orders
        WHERE tracking_number = ?
        """,
        (tracking_number,),
    )
    if not order:
        return jsonify({"ok": False, "error": "No order was found for that tracking number."}), 404

    # When a customer is logged in, they may only track their own orders.
    session_customer_id = session.get("customer_id")
    if session_customer_id:
        order_customer_id = order.get("customer_id") if isinstance(order, dict) else order["customer_id"]
        order_email = order.get("email") if isinstance(order, dict) else order["email"]
        cust = fetch_one("SELECT id, email FROM dbo.customers WHERE id=?", (session_customer_id,))
        if cust and (int(order_customer_id or 0) != int(cust["id"]) or str(order_email or "").lower() != str(cust["email"]).lower()):
            return jsonify({"ok": False, "error": "No order was found for that tracking number."}), 404

    status = str(order["status"] or "").lower()
    if status not in ORDER_STATUSES:
        status = "pending"
    submitted_at = _parse_dt(order["submission_date"])
    updated_at = _parse_dt(order["updated_at"] or order["submission_date"])
    approved_at = _parse_dt(order["approved_at"])
    rejected_at = _parse_dt(order["rejected_at"])
    if status == "approved":
        latest_update = f"Order approved on {(approved_at or updated_at):%b %d, %Y %I:%M %p}."
    elif status == "rejected":
        latest_update = f"Order rejected on {(rejected_at or updated_at):%b %d, %Y %I:%M %p}."
    else:
        latest_update = "Your order has been received and is awaiting review."
    return jsonify(
        {
            "ok": True,
            "tracking_number": order["tracking_number"],
            "status": status,
            "submitted_at": submitted_at.strftime("%b %d, %Y %I:%M %p") if submitted_at else "-",
            "latest_update": latest_update,
        }
    )


@app.route("/api/contact", methods=["POST"])
def api_create_contact_message():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        data = request.form.to_dict()
    payload, errors = validate_contact_payload(data)
    if errors:
        return jsonify({"ok": False, "errors": errors, "error": "Validation failed."}), 400

    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_sqlite():
            cur.execute(
                """
                INSERT INTO contact_messages (full_name, email, subject, message, created_at)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                """,
                (payload["full_name"], payload["email"], payload["subject"], payload["message"]),
            )
        elif is_using_mariadb() or is_using_mariadb_pymysql():
            cur.execute(
                """
                INSERT INTO contact_messages (full_name, email, subject, message, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                """,
                (payload["full_name"], payload["email"], payload["subject"], payload["message"]),
            )
        elif is_using_postgresql():
            cur.execute(
                """
                INSERT INTO contact_messages (full_name, email, subject, message, created_at)
                VALUES (%s, %s, %s, %s, NOW())
                """,
                (payload["full_name"], payload["email"], payload["subject"], payload["message"]),
            )
        else:
            cur.execute(
                """
                INSERT INTO dbo.contact_messages (full_name, email, subject, message, created_at)
                VALUES (?, ?, ?, ?, GETDATE())
                """,
                (payload["full_name"], payload["email"], payload["subject"], payload["message"]),
            )
        conn.commit()
        # Notify admins about the new contact inquiry (separate notification system)
        try:
            msg_id = cur.lastrowid if not is_using_postgresql() else None
            if is_using_postgresql():
                # For PostgreSQL, re-select the inserted row id
                cur2 = conn.cursor()
                cur2.execute("SELECT id FROM contact_messages ORDER BY created_at DESC, id DESC LIMIT 1")
                row = cur2.fetchone()
                msg_id = row[0] if row else None
            admin_ids = [a["id"] for a in fetch_all("SELECT id FROM admin_users")]
            if msg_id and admin_ids:
                create_contact_inquiry_notifications_bulk(admin_ids, msg_id,
                    f"New contact inquiry submitted.")
        except Exception:
            app.logger.exception("Failed to create contact inquiry notification.")
        # Notify admins in real time after the inquiry is committed.
        try:
            if msg_id:
                socketio.emit("contact_inquiry", {"id": msg_id}, to="admins")
        except Exception:
            app.logger.exception("Failed to emit contact_inquiry event.")
        return jsonify({"ok": True}), 201
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to save customer contact message.")
        return jsonify({"ok": False, "error": "Your message could not be saved. Please try again later."}), 500
    finally:
        if conn:
            _release_db_connection(conn)


# ----------------------------------------------------------------------
# Admin auth
# ----------------------------------------------------------------------
@app.route("/admin/login", methods=["GET", "POST"])
@limiter.limit("10 per minute")
def admin_login():
    if session.get("admin_id"):
        return redirect(url_for("admin_dashboard"))

    if request.method == "POST":
        email = clean_text(request.form.get("email"), 200).lower()
        password = request.form.get("password") or ""
        try:
            user = get_admin_user(email) if EMAIL_RE.fullmatch(email) else None
        except Exception:
            app.logger.exception("Admin login could not access the administrator table.")
            flash("Admin login is temporarily unavailable. Check the SQL Server configuration and database migration.", "error")
            return render_template("admin/login.html", next=request.args.get("next", "")), 503
        valid = bool(user and user.get("is_active", 0) and check_password_hash(user["password_hash"], password))
        if valid:
            # Do not wipe a concurrent customer session in the same browser;
            # only reset admin-related keys so admin and customer
            # authentication stay isolated across tabs and requests.
            for k in ("admin_id", "admin_email", "admin_auth_version",
                      "auth_version"):
                session.pop(k, None)
            session["admin_id"] = user["id"]
            session["admin_email"] = user["email"]
            session["auth_version"] = int(user.get("auth_version") or 0)
            session["admin_auth_version"] = int(user.get("auth_version") or 0)
            session.permanent = request.form.get("remember") == "on"
            get_csrf_token()
            next_url = request.args.get("next") or request.form.get("next")
            target = urlsplit(next_url) if next_url else None
            if (
                target
                and target.scheme == ""
                and target.netloc == ""
                and target.path.startswith("/")
                and not target.path.startswith("//")
                and "\\" not in target.path
            ):
                return redirect(next_url)
            return redirect(url_for("admin_dashboard"))
        flash("Invalid email or password.", "error")
    return render_template("admin/login.html", next=request.args.get("next", ""))


@app.route("/admin/logout", methods=["POST"])
@login_required
def admin_logout():
    if session.get("admin_id"):
        _bump_auth_version("admin_users", session.get("admin_id"))
    for k in ("admin_id", "admin_email", "admin_auth_version"):
        session.pop(k, None)
    if not session.get("customer_id"):
        session.clear()
    flash("You have been logged out.", "info")
    return redirect(url_for("admin_login"))


# ----------------------------------------------------------------------
# Admin dashboard
# ----------------------------------------------------------------------
@app.route("/admin")
@login_required
def admin_dashboard():
    row = fetch_one(
        """
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
            SUM(CASE WHEN status = 'approved' THEN 1 ELSE 0 END) AS approved,
            SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END) AS rejected
        FROM dbo.orders
        """
    )
    customers = fetch_one("SELECT COUNT(*) AS c FROM dbo.customers")["c"]
    contact_unread = 0
    if table_exists('contact_messages'):
        try:
            contact_unread_row = fetch_one(
                "SELECT COUNT(1) AS cnt FROM contact_messages WHERE is_read = 0" if not is_using_postgresql()
                else "SELECT COUNT(1) AS cnt FROM contact_messages WHERE is_read = FALSE"
            )
            contact_unread = int((contact_unread_row or {}).get('cnt') or 0) if contact_unread_row is not None else 0
        except Exception:
            app.logger.exception("Failed to read contact_messages.is_read; defaulting contact_unread to 0")
            contact_unread = 0
    stats = {
        "total": row["total"] if row else 0,
        "pending": row["pending"] if row else 0,
        "approved": row["approved"] if row else 0,
        "rejected": row["rejected"] if row else 0,
        "customers": customers,
        "contact_unread": contact_unread,
    }
    recent_orders = fetch_all(
        """
        SELECT TOP 10 o.id, o.tracking_number, o.full_name, o.email, o.service_required,
               o.status, o.submission_date
        FROM dbo.orders o
        ORDER BY o.submission_date DESC, o.id DESC
        """
    )
    return render_template("admin/dashboard.html", stats=stats, recent_orders=recent_orders)


# ----------------------------------------------------------------------
# Orders management
# ----------------------------------------------------------------------
@app.route("/admin/orders")
@login_required
def admin_orders():
    q = clean_text(request.args.get("q"), 200)
    status = clean_text(request.args.get("status"), 20).lower()
    sort = request.args.get("sort", "submission_date")
    direction = request.args.get("dir", "desc").lower()

    allowed_sorts = {
        "id": "o.id",
        "full_name": "o.full_name",
        "email": "o.email",
        "status": "o.status",
        "submission_date": "o.submission_date",
    }
    order_col = allowed_sorts.get(sort, "o.submission_date")
    order_dir = "ASC" if direction == "asc" else "DESC"

    where = ["1=1"]
    params = []
    if q:
        where.append("(o.tracking_number LIKE ? OR o.full_name LIKE ? OR o.email LIKE ? OR o.phone LIKE ?)")
        like = f"%{q}%"
        params.extend([like, like, like, like])
    if status in ORDER_STATUSES:
        where.append("o.status = ?")
        params.append(status)

    orders = fetch_all(
        f"""
        SELECT o.id, o.tracking_number, o.full_name, o.company_name, o.email, o.phone,
               o.service_required, o.shipping_method, o.origin, o.destination,
               o.cargo_type, o.weight, o.status, o.submission_date,
               o.approved_at, o.approved_by, o.rejected_at, o.rejected_by,
               o.rejection_reason,
               c.id AS customer_id, c.full_name AS customer_full_name
        FROM dbo.orders o
        LEFT JOIN dbo.customers c ON o.customer_id = c.id
        WHERE {' AND '.join(where)}
        ORDER BY {order_col} {order_dir}, o.id DESC
        """,
        tuple(params),
    )
    return render_template("admin/orders.html", orders=orders, q=q, status=status, sort=sort, direction=direction)


@app.route("/admin/orders/<int:order_id>")
@login_required
def admin_order_details(order_id):
    order = fetch_one(
        """
        SELECT o.*, c.id AS linked_customer_id, c.full_name AS customer_full_name,
               c.company_name AS customer_company_name, c.email AS customer_email,
               c.phone AS customer_phone, c.created_at AS customer_created_at
        FROM dbo.orders o
        LEFT JOIN dbo.customers c ON o.customer_id = c.id
        WHERE o.id = ?
        """,
        (order_id,),
    )
    if not order:
        flash("Order not found.", "error")
        return redirect(url_for("admin_orders"))
    return render_template("admin/order_details.html", order=order)


def audit(conn, admin_email, action, order_id, details):
    cur = conn.cursor()
    cur.execute(
        _translate_query(
            "INSERT INTO dbo.admin_audit_log (admin_email, action, order_id, details, created_at) VALUES (?, ?, ?, ?, GETDATE())"
        ),
        (admin_email, action, order_id, details),
    )


@app.route("/admin/orders/<int:order_id>/approve", methods=["POST"])
@login_required
def approve_order(order_id):
    admin_email = session.get("admin_email")
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            _translate_query(
                """
                SELECT status, email, full_name, company_name, phone
                FROM dbo.orders WITH (UPDLOCK, ROWLOCK)
                WHERE id = ?
                """
            ),
            (order_id,),
        )
        row = cur.fetchone()
        if not row:
            flash("Order not found.", "error")
            conn.rollback()
            return redirect(url_for("admin_orders"))
        # Normalize row to dict: psycopg returns tuples by default; PyMySQL
        # DictCursor and mysql.connector may return dicts or tuples depending
        # on the driver/cursor class. Use cursor.description column names so
        # dict-style access below works for all backends.
        if not isinstance(row, dict) and cur.description:
            row = dict(zip([d[0] for d in cur.description], row))
        status = row["status"]
        email = row["email"]
        full_name = row["full_name"]
        company_name = row["company_name"]
        phone = row["phone"]
        if status != "pending":
            flash("Only pending orders can be approved.", "error")
            conn.rollback()
            return redirect(url_for("admin_order_details", order_id=order_id))

        cur.execute(
            _translate_query(
                "SELECT id FROM dbo.customers WITH (UPDLOCK, HOLDLOCK) WHERE LOWER(email) = LOWER(?)"
            ),
            (email,),
        )
        crow = cur.fetchone()
        if crow:
            customer_id = crow["id"] if isinstance(crow, dict) else crow[0]
            cur.execute(
                _translate_query(
                    """
                    UPDATE dbo.customers
                    SET full_name=?, company_name=COALESCE(?, company_name),
                        phone=COALESCE(?, phone), updated_at=GETDATE()
                    WHERE id=?
                    """
                ),
                (full_name, company_name, phone, customer_id),
            )
        else:
            if is_using_postgresql():
                cur.execute(
                    """
                    INSERT INTO customers (full_name, company_name, email, phone, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, NOW(), NOW())
                    RETURNING id
                    """,
                    (full_name, company_name, email, phone),
                )
                crow2 = cur.fetchone()
                customer_id = crow2["id"] if isinstance(crow2, dict) else crow2[0]
            else:
                cur.execute(
                    _translate_query(
                        """
                        INSERT INTO dbo.customers (full_name, company_name, email, phone, created_at, updated_at)
                        VALUES (?, ?, ?, ?, GETDATE(), GETDATE())
                        """
                    ),
                    (full_name, company_name, email, phone),
                )
                customer_id = cur.lastrowid

        cur.execute(
            _translate_query(
                """
                UPDATE dbo.orders
                SET customer_id=?, status='approved', approved_at=GETDATE(), approved_by=?, updated_at=GETDATE()
                WHERE id=? AND status='pending'
                """
            ),
            (customer_id, admin_email, order_id),
        )
        if cur.rowcount != 1:
            conn.rollback()
            flash("This order was already processed by another administrator.", "error")
            return redirect(url_for("admin_order_details", order_id=order_id))
        audit(conn, admin_email, "approve", order_id, f"Order approved and linked to customer {customer_id}.")
        conn.commit()
        try:
            ord_row = fetch_one(_translate_query("SELECT tracking_number, status, full_name, email, service_required, origin, destination, cargo_type, weight FROM dbo.orders WHERE id=?"), (order_id,))
            socketio.emit("order_status", {"id": order_id, "status": "approved", "tracking_number": (ord_row or {}).get("tracking_number")}, to="admins")
            socketio.emit("order_status", {"id": order_id, "status": "approved", "tracking_number": (ord_row or {}).get("tracking_number")}, to=f"customer_{customer_id}")
            socketio.emit("customer_notification", {
                "type": "order_approved",
                "order_id": order_id,
                "tracking_number": (ord_row or {}).get("tracking_number"),
                "content": f"Your order #{order_id} has been approved.",
            }, to=f"customer_{customer_id}")
        except Exception:
            app.logger.exception("Failed to emit approve event.")
        # Send order approval email
        tracking = (ord_row or {}).get("tracking_number") or str(order_id)
        safe_full_name = html.escape(full_name or "")
        safe_order_id = html.escape(str(order_id))
        safe_tracking = html.escape(str(tracking))
        safe_service = html.escape((ord_row or {}).get("service_required") or "the requested service")
        safe_origin = html.escape((ord_row or {}).get("origin") or "origin not specified")
        safe_destination = html.escape((ord_row or {}).get("destination") or "destination not specified")
        safe_cargo = html.escape((ord_row or {}).get("cargo_type") or "not specified")
        safe_weight = html.escape((ord_row or {}).get("weight") or "not specified")
        approval_body = (
            f"Dear {safe_full_name},\n\nGreat news! Your order #{safe_order_id} "
            f"(tracking: {safe_tracking}) has been approved.\n\n"
            f"Service requested: {safe_service}\n"
            f"Route: {safe_origin} to {safe_destination}\n"
            f"Cargo: {safe_cargo}\n"
            f"Weight: {safe_weight}\n\n"
            f"Next steps: Use your tracking number to monitor your order. "
            f"If you have any questions or need assistance, please contact Nisanho support.\n\n"
            f"Thank you for choosing Nisanho Logistics.\n\nBest regards,\nNisanho Team"
        )
        approval_html = (
            f"<p>Dear {safe_full_name},</p>"
            f"<p>Great news! Your order <strong>#{safe_order_id}</strong> "
            f"(tracking: <strong>{safe_tracking}</strong>) has been "
            f"<strong style='color:green;'>approved</strong>.</p>"
            f"<p><strong>Service requested:</strong> {safe_service}</p>"
            f"<p><strong>Route:</strong> {safe_origin} to {safe_destination}</p>"
            f"<p><strong>Cargo:</strong> {safe_cargo}</p>"
            f"<p><strong>Weight:</strong> {safe_weight}</p>"
            f"<p><strong>Next steps:</strong> Use your tracking number to monitor your order. "
            f"If you have any questions or need assistance, please contact Nisanho support.</p>"
            f"<p>Thank you for choosing Nisanho Logistics.</p>"
            f"<p>Best regards,<br>Nisanho Team</p>"
        )
        sent, err = send_email(
            email,
            f"Your Order #{safe_order_id} Has Been Approved",
            approval_body,
            html=approval_html,
            related_type='order_decision',
            related_id=order_id,
        )
        if not sent:
            app.logger.warning(f"Failed to send order approval email: {err}")
        # Create customer notification record
        try:
            create_customer_notification(
                customer_id,
                f"Your order #{order_id} has been approved.",
                "order_approved",
            )
        except Exception:
            app.logger.exception("Failed to create customer notification for order approval.")
        flash(f"Order #{order_id} approved.", "success")
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to approve order %s.", order_id)
        flash("A database error prevented this order from being approved.", "error")
    finally:
        if conn:
            _release_db_connection(conn)
    return redirect(url_for("admin_order_details", order_id=order_id))


@app.route("/admin/orders/<int:order_id>/reject", methods=["POST"])
@login_required
def reject_order(order_id):
    admin_email = session.get("admin_email")
    reason = clean_text(request.form.get("rejection_reason"), 2000)
    if not reason:
        flash("A rejection reason is required.", "error")
        return redirect(url_for("admin_order_details", order_id=order_id))

    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            _translate_query(
                "SELECT status FROM dbo.orders WITH (UPDLOCK, ROWLOCK) WHERE id = ?"
            ),
            (order_id,),
        )
        row = cur.fetchone()
        cur.execute(
            _translate_query(
                "SELECT status, email, full_name FROM dbo.orders WITH (UPDLOCK, ROWLOCK) WHERE id = ?"
            ),
            (order_id,),
        )
        row = cur.fetchone()
        if not row:
            flash("Order not found.", "error")
            conn.rollback()
            return redirect(url_for("admin_orders"))
        # Normalize row to dict: psycopg returns tuples by default; PyMySQL
        # DictCursor and mysql.connector may return dicts or tuples depending
        # on the driver/cursor class. Use cursor.description column names so
        # dict-style access below works for all backends.
        if not isinstance(row, dict) and cur.description:
            row = dict(zip([d[0] for d in cur.description], row))
        if row["status"] != "pending":
            flash("Only pending orders can be rejected.", "error")
            conn.rollback()
            return redirect(url_for("admin_order_details", order_id=order_id))
        order_email = row["email"]
        order_full_name = row["full_name"]
        # Look up or create customer record by email (same as approve_order)
        cur.execute(
            _translate_query(
                "SELECT id FROM dbo.customers WITH (UPDLOCK, HOLDLOCK) WHERE LOWER(email) = LOWER(?)"
            ),
            (order_email,),
        )
        crow = cur.fetchone()
        if crow:
            customer_id = crow["id"] if isinstance(crow, dict) else crow[0]
            cur.execute(
                _translate_query(
                    """
                    UPDATE dbo.customers
                    SET full_name=?, updated_at=GETDATE()
                    WHERE id=?
                    """
                ),
                (order_full_name, customer_id),
            )
        else:
            if is_using_postgresql():
                cur.execute(
                    """
                    INSERT INTO customers (full_name, email, created_at, updated_at)
                    VALUES (%s, %s, NOW(), NOW())
                    RETURNING id
                    """,
                    (order_full_name, order_email),
                )
                crow2 = cur.fetchone()
                customer_id = crow2["id"] if isinstance(crow2, dict) else crow2[0]
            else:
                cur.execute(
                    _translate_query(
                        """
                        INSERT INTO dbo.customers (full_name, email, created_at, updated_at)
                        VALUES (?, ?, GETDATE(), GETDATE())
                        """
                    ),
                    (order_full_name, order_email),
                )
                customer_id = cur.lastrowid
        cur.execute(
            _translate_query(
                """
                UPDATE dbo.orders
                SET status='rejected', rejection_reason=?, rejected_at=GETDATE(), rejected_by=?, updated_at=GETDATE()
                WHERE id=? AND status='pending'
                """
            ),
            (reason, admin_email, order_id),
        )
        if cur.rowcount != 1:
            conn.rollback()
            flash("This order was already processed by another administrator.", "error")
            return redirect(url_for("admin_order_details", order_id=order_id))
        audit(conn, admin_email, "reject", order_id, reason)
        conn.commit()
        try:
            ord_row = fetch_one("SELECT tracking_number, status, customer_id, service_required, origin, destination, cargo_type, weight FROM dbo.orders WHERE id=?", (order_id,))
            socketio.emit("order_status", {"id": order_id, "status": "rejected", "tracking_number": (ord_row or {}).get("tracking_number")}, to="admins")
            socketio.emit("order_status", {"id": order_id, "status": "rejected", "tracking_number": (ord_row or {}).get("tracking_number")}, to=f"customer_{customer_id}")
            socketio.emit("customer_notification", {
                "type": "order_rejected",
                "order_id": order_id,
                "tracking_number": (ord_row or {}).get("tracking_number"),
                "content": f"Your order #{order_id} has been rejected.",
            }, to=f"customer_{customer_id}")
        except Exception:
            app.logger.exception("Failed to emit reject event.")
        # Send order rejection email
        tracking = (ord_row or {}).get("tracking_number") or str(order_id)
        safe_order_full_name = html.escape(order_full_name or "")
        safe_order_id = html.escape(str(order_id))
        safe_tracking = html.escape(str(tracking))
        safe_reason = html.escape(reason or "no specific reason was provided")
        sent, err = send_email(
            order_email,
            f"Your Order #{safe_order_id} Has Been Rejected",
            f"Dear {safe_order_full_name},\n\nWe regret to inform you that your order #{safe_order_id} "
            f"(tracking: {safe_tracking}) has been rejected.\n\n"
            f"Reason: {safe_reason}\n\n"
            f"Please contact Nisanho support if you have questions about this decision "
            f"or would like to submit a new request.\n\nBest regards,\nNisanho Team",
            html=(
                f"<p>Dear {safe_order_full_name},</p>"
                f"<p>We regret to inform you that your order <strong>#{safe_order_id}</strong> "
                f"(tracking: <strong>{safe_tracking}</strong>) has been "
                f"<strong style='color:red;'>rejected</strong>.</p>"
                f"<p><strong>Reason:</strong> {safe_reason}</p>"
                f"<p>Please contact Nisanho support if you have questions about this decision "
                f"or would like to submit a new request.</p>"
                f"<p>Best regards,<br>Nisanho Team</p>"
            ),
            related_type='order_decision',
            related_id=order_id,
        )
        if not sent:
            app.logger.warning(f"Failed to send order rejection email: {err}")
        # Create customer notification record
        try:
            create_customer_notification(
                customer_id,
                f"Your order #{order_id} has been rejected.",
                "order_rejected",
            )
        except Exception:
            app.logger.exception("Failed to create customer notification for order rejection.")
        flash(f"Order #{order_id} rejected.", "success")
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to reject order %s.", order_id)
        flash("A database error prevented this order from being rejected.", "error")
    finally:
        if conn:
            _release_db_connection(conn)
    return redirect(url_for("admin_order_details", order_id=order_id))


# ----------------------------------------------------------------------
# Customers management
# ----------------------------------------------------------------------
@app.route("/admin/customers")
@login_required
def admin_customers():
    q = clean_text(request.args.get("q"), 200)
    params = []
    where = "1=1"
    if q:
        where = "(c.full_name LIKE ? OR c.company_name LIKE ? OR c.email LIKE ? OR c.phone LIKE ?)"
        like = f"%{q}%"
        params = [like, like, like, like]
    customers = fetch_all(
        f"""
        SELECT c.id, c.full_name, c.company_name, c.email, c.phone, c.created_at,
               COUNT(o.id) AS order_count,
               SUM(CASE WHEN o.status = 'approved' THEN 1 ELSE 0 END) AS approved_count,
               SUM(CASE WHEN o.status = 'rejected' THEN 1 ELSE 0 END) AS rejected_count,
               SUM(CASE WHEN o.status = 'pending' THEN 1 ELSE 0 END) AS pending_count
        FROM dbo.customers c
        LEFT JOIN dbo.orders o ON o.customer_id = c.id
        WHERE {where}
        GROUP BY c.id, c.full_name, c.company_name, c.email, c.phone, c.created_at
        ORDER BY c.created_at DESC, c.id DESC
        """,
        tuple(params),
    )
    return render_template("admin/customers.html", customers=customers, q=q)


@app.route("/admin/customers/<int:customer_id>")
@login_required
def admin_customer_details(customer_id):
    customer = fetch_one(
        "SELECT id, full_name, company_name, email, phone, created_at, updated_at FROM dbo.customers WHERE id = ?",
        (customer_id,),
    )
    if not customer:
        flash("Customer not found.", "error")
        return redirect(url_for("admin_customers"))
    orders = fetch_all(
        """
        SELECT id, tracking_number, service_required, origin, destination, status,
               submission_date, approved_at, approved_by, rejected_at, rejected_by, rejection_reason
        FROM dbo.orders
        WHERE customer_id = ? OR LOWER(email) = LOWER(?)
        ORDER BY submission_date DESC, id DESC
        """,
        (customer_id, customer["email"]),
    )
    return render_template("admin/customer_details.html", customer=customer, orders=orders)


@app.route("/admin/messages")
@login_required
def admin_messages():
    q = clean_text(request.args.get("q"), 200)
    messages = []
    try:
        if q:
            like = f"%{q}%"
            messages = fetch_all(
                """
                SELECT TOP 250 id, full_name, email, subject, message, is_read, created_at
                FROM dbo.contact_messages
                WHERE full_name LIKE ? OR email LIKE ? OR subject LIKE ? OR message LIKE ?
                ORDER BY created_at DESC, id DESC
                """,
                (like, like, like, like),
            )
        else:
            messages = fetch_all(
                """
                SELECT TOP 250 id, full_name, email, subject, message, is_read, created_at
                FROM dbo.contact_messages
                ORDER BY created_at DESC, id DESC
                """
            )
    except Exception:
        app.logger.exception("Failed to load contact messages; is_read column may be missing")
        messages = []
    return render_template("admin/messages.html", messages=messages, q=q)


@app.route("/admin/messages/<int:message_id>")
@login_required
def admin_message_detail(message_id):
    """View contact message detail and reply history."""
    # Mark as read when viewed
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute("UPDATE contact_messages SET is_read = TRUE WHERE id = %s", (message_id,))
        else:
            cur.execute(_translate_query("UPDATE contact_messages SET is_read = 1 WHERE id = ?"), (message_id,))
        conn.commit()
    except Exception:
        app.logger.exception("Failed to mark contact message as read")
        if conn:
            conn.rollback()
    finally:
        if conn:
            _release_db_connection(conn)

    # Get the original message
    msg = None
    try:
        msg = fetch_one(
            _translate_query(
                "SELECT id, full_name, email, subject, message, is_read, created_at FROM contact_messages WHERE id = ?"
            ),
            (message_id,),
        )
    except Exception:
        app.logger.exception("Failed to load contact message detail; is_read column may be missing")
    if not msg:
        flash("Message not found.", "error")
        return redirect(url_for("admin_messages"))

    # Get reply history
    replies = fetch_all(
        _translate_query(
            """
            SELECT r.id, r.admin_id, r.reply_content, r.email_sent, r.email_error,
                   r.email_sent_at, r.created_at, u.email as admin_email, u.full_name as admin_name
            FROM contact_message_replies r
            JOIN admin_users u ON u.id = r.admin_id
            WHERE r.contact_message_id = ?
            ORDER BY r.created_at ASC
            """
        ),
        (message_id,),
    )

    return render_template(
        "admin/message_detail.html",
        message=msg,
        replies=replies,
    )


@app.route("/admin/messages/<int:message_id>/reply", methods=["POST"])
@login_required
def admin_message_reply(message_id):
    """Send a reply to a contact message via SMTP email."""
    # Verify the message exists
    msg = fetch_one(
        _translate_query(
            "SELECT id, full_name, email, subject, message, created_at FROM contact_messages WHERE id = ?"
        ),
        (message_id,),
    )
    if not msg:
        flash("Message not found.", "error")
        return redirect(url_for("admin_messages"))

    reply_content = clean_text(request.form.get("reply_content"), 10000)
    if not reply_content:
        flash("Reply cannot be empty.", "error")
        return redirect(url_for("admin_message_detail", message_id=message_id))

    admin_id = session.get("admin_id")
    admin_email = session.get("admin_email")

    customer_email = msg["email"]
    customer_name = msg["full_name"]
    original_subject = msg["subject"] or "Your inquiry"

    # Sanitize subject for email header (prevent header injection)
    safe_subject = original_subject.replace("\n", " ").replace("\r", " ").strip()

    # Build email content
    safe_customer_name = html.escape(customer_name or "")
    safe_admin_name = html.escape(admin_email or "Nisanho Team")
    safe_reply_content = html.escape(reply_content)
    safe_original_message = html.escape(msg["message"] or "")

    subject = f"Re: {safe_subject}"
    body = (
        f"Dear {safe_customer_name},\n\n"
        f"Thank you for contacting Nisanho Logistics. Our team has replied to your inquiry.\n\n"
        f"--- Original Message ---\n"
        f"Subject: {html.escape(original_subject)}\n"
        f"Message: {safe_original_message}\n\n"
        f"--- Reply from {safe_admin_name} ---\n"
        f"{safe_reply_content}\n\n"
        f"Best regards,\n"
        f"Nisanho Logistics Team"
    )
    html_body = (
        f"<p>Dear {safe_customer_name},</p>"
        f"<p>Thank you for contacting Nisanho Logistics. Our team has replied to your inquiry.</p>"
        f"<hr>"
        f"<p><strong>Original Message:</strong></p>"
        f"<p><strong>Subject:</strong> {html.escape(original_subject)}</p>"
        f"<p><strong>Message:</strong> {safe_original_message}</p>"
        f"<hr>"
        f"<p><strong>Reply from {safe_admin_name}:</strong></p>"
        f"<div style='white-space: pre-wrap;'>{safe_reply_content}</div>"
        f"<hr>"
        f"<p>Best regards,<br>Nisanho Logistics Team</p>"
    )

    # Save reply first (email pending), then queue delivery via the durable
    # background email worker. SMTP never blocks this HTTP request.
    try:
        reply_id = _save_contact_reply(message_id, admin_id, reply_content)
    except Exception:
        app.logger.exception(f"Failed to save reply for message {message_id}")
        flash("Failed to save reply. Please try again.", "error")
        return redirect(url_for("admin_message_detail", message_id=message_id))

    # Queue the email for background delivery (links to this reply so the
    # worker can mark email_sent/email_error once SMTP confirms).
    queued, queue_err = send_email(
        customer_email, subject, body, html_body,
        related_type="contact_reply", related_id=reply_id,
    )
    if queued:
        flash("Reply saved. Email delivery queued (background worker will send).", "info")
    else:
        app.logger.exception(f"Failed to queue contact reply email for message {message_id}: {queue_err}")
        flash("Reply saved, but email could not be queued for delivery.", "warning")

    return redirect(url_for("admin_message_detail", message_id=message_id))


@app.route("/admin/messages/<int:message_id>/retry/<int:reply_id>", methods=["POST"])
@login_required
def admin_message_reply_retry(message_id, reply_id):
    """Retry sending a failed email for a reply."""
    # Verify the message exists
    msg = fetch_one(
        _translate_query(
            "SELECT id, full_name, email, subject, message, created_at FROM contact_messages WHERE id = ?"
        ),
        (message_id,),
    )
    if not msg:
        flash("Message not found.", "error")
        return redirect(url_for("admin_messages"))

    # Get the existing reply
    reply = fetch_one(
        _translate_query(
            """
            SELECT r.id, r.admin_id, r.reply_content, r.email_sent, r.email_error
            FROM contact_message_replies r
            WHERE r.id = ? AND r.contact_message_id = ?
            """
        ),
        (reply_id, message_id),
    )
    if not reply:
        flash("Reply not found.", "error")
        return redirect(url_for("admin_message_detail", message_id=message_id))

    if reply["email_sent"]:
        flash("This email has already been sent successfully.", "info")
        return redirect(url_for("admin_message_detail", message_id=message_id))

    # Reuse the existing queue row for this reply instead of inserting a new
    # one, so retries never create duplicate queued emails. If the original
    # row is still pending/failed, reset its backoff so the worker retries it.
    action, email_id = _requeue_contact_reply_email(reply_id)
    if action == "sent":
        flash("This email has already been sent successfully.", "info")
        return redirect(url_for("admin_message_detail", message_id=message_id))
    if action == "busy":
        flash("A delivery attempt for this reply is already in progress.", "info")
        return redirect(url_for("admin_message_detail", message_id=message_id))
    if action == "error":
        flash("Could not prepare the retry. Please try again.", "error")
        return redirect(url_for("admin_message_detail", message_id=message_id))
    if action == "requeued":
        flash("Retry queued for delivery (background worker will send).", "info")
        return redirect(url_for("admin_message_detail", message_id=message_id))

    # No existing queue row for this reply: build content and create a new one.
    admin_id = session.get("admin_id")
    admin_email = session.get("admin_email")
    reply_content = reply["reply_content"]

    customer_email = msg["email"]
    customer_name = msg["full_name"]
    original_subject = msg["subject"] or "Your inquiry"

    # Sanitize subject for email header (prevent header injection)
    safe_subject = original_subject.replace("\n", " ").replace("\r", " ").strip()

    # Build email content
    safe_customer_name = html.escape(customer_name or "")
    safe_admin_name = html.escape(admin_email or "Nisanho Team")
    safe_reply_content = html.escape(reply_content)
    safe_original_message = html.escape(msg["message"] or "")

    subject = f"Re: {safe_subject}"
    body = (
        f"Dear {safe_customer_name},\n\n"
        f"Thank you for contacting Nisanho Logistics. Our team has replied to your inquiry.\n\n"
        f"--- Original Message ---\n"
        f"Subject: {html.escape(original_subject)}\n"
        f"Message: {safe_original_message}\n\n"
        f"--- Reply from {safe_admin_name} ---\n"
        f"{safe_reply_content}\n\n"
        f"Best regards,\n"
        f"Nisanho Logistics Team"
    )
    html_body = (
        f"<p>Dear {safe_customer_name},</p>"
        f"<p>Thank you for contacting Nisanho Logistics. Our team has replied to your inquiry.</p>"
        f"<hr>"
        f"<p><strong>Original Message:</strong></p>"
        f"<p><strong>Subject:</strong> {html.escape(original_subject)}</p>"
        f"<p><strong>Message:</strong> {safe_original_message}</p>"
        f"<hr>"
        f"<p><strong>Reply from {safe_admin_name}:</strong></p>"
        f"<div style='white-space: pre-wrap;'>{safe_reply_content}</div>"
        f"<hr>"
        f"<p>Best regards,<br>Nisanho Logistics Team</p>"
    )

    # Queue retry email via the durable background worker instead of blocking
    # on SMTP. Reuses the existing reply row (email_sent stays FALSE until
    # the worker confirms delivery).
    queued, queue_err = send_email(
        customer_email, subject, body, html_body,
        related_type="contact_reply", related_id=reply_id,
    )
    if queued:
        flash("Retry email queued for delivery (background worker will send).", "info")
    else:
        app.logger.exception(f"Failed to queue contact reply retry email for reply {reply_id}: {queue_err}")
        flash("Retry email could not be queued for delivery.", "warning")

    return redirect(url_for("admin_message_detail", message_id=message_id))


@app.route("/admin/health")
@login_required
def admin_health():
    """Admin-facing system health dashboard page."""
    return render_template(
        "admin/health.html",
        health=get_health_state(),
        stats=get_request_stats(),
        recent_errors=get_recent_errors(50),
        slow_requests=get_slow_requests(threshold_ms=2000, limit=20),
        correlation_id=get_correlation_id(),
        alert_state=get_alert_state(),
    )


@app.before_request
def _chat_request_start():
    if request.path.startswith("/api/chat/") or request.path in {"/customer/chat", "/admin/chat"}:
        g._chat_t0 = time.monotonic()
        g._chat_checkouts = 0


@app.after_request
def _chat_request_timing(response):
    start = getattr(g, "_chat_t0", None)
    if start is None:
        return response
    elapsed_ms = round((time.monotonic() - start) * 1000)
    if request.path.startswith("/api/chat/"):
        app.logger.info(
            "CHAT TIMING %s %s status=%s total_ms=%s",
            request.method, request.path, response.status_code, elapsed_ms,
        )
    return response


# ----------------------------------------------------------------------
# Static asset caching: cache CSS, JS, images, and favicon aggressively
# since they are versioned via filename/query and change rarely.
# ----------------------------------------------------------------------
_STATIC_EXTENSIONS = (".css", ".js", ".jpg", ".jpeg", ".png", ".svg", ".ico", ".woff", ".woff2", ".ttf", ".eot")


@app.after_request
def _static_cache_headers(response):
    try:
        path = request.path or ""
        if path.startswith("/static/") or any(path.endswith(ext) for ext in _STATIC_EXTENSIONS):
            # Immutable assets: versioned filename/query means content never changes.
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
            response.headers.pop("Expires", None)
    except Exception:
        pass
    return response


# ---------------------------------------------------------------------------
# Health endpoints
# ---------------------------------------------------------------------------

@app.route("/health")
def health_live():
    """Liveness probe: application is running.

    Does not check dependencies. Safe to call frequently.
    """
    cid = get_correlation_id()
    return jsonify({
        "ok": True,
        "status": "live",
        "correlation_id": cid,
        "uptime_seconds": round(time.monotonic() - get_health_state()["app"]["start_time"], 1),
    }), 200


@app.route("/health/ready")
def health_ready():
    """Readiness probe: application can serve requests.

    Checks database connectivity. Does not check Socket.IO (client-side).
    """
    cid = get_correlation_id()
    db_ok = False
    db_error = None
    try:
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            cur.execute(_translate_query("SELECT 1"))
            cur.fetchone()
            db_ok = True
        finally:
            _release_db_connection(conn)
    except Exception as e:
        db_error = str(e)[:200]
        set_health("db", False, db_error)
        if _OWNER_ALERT_EMAIL and should_send_alert("database_connection_error", request.path, is_db_failure=True):
            ok, err = send_owner_alert(
                subject="[Nisanho] Database connectivity failure",
                body=(
                    "Nisanho database connectivity check failed.\n\n"
                    f"Error: {db_error}\n"
                    f"Path: {request.path}\n"
                    f"Correlation ID: {cid}\n"
                ),
            )
            if ok:
                record_alert_sent()
            else:
                app.logger.warning("Failed to send owner alert for DB outage: %s", err)
    if db_ok:
        set_health("db", True)
    return jsonify({
        "ok": db_ok,
        "status": "ready" if db_ok else "not_ready",
        "correlation_id": cid,
        "checks": {
            "database": {"ok": db_ok, "error": db_error},
        },
    }), 200 if db_ok else 503


@app.route("/health/db")
def health_db():
    """Detailed database health check."""
    cid = get_correlation_id()
    ok = False
    error = None
    latency_ms = None
    try:
        t0 = time.monotonic()
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            cur.execute(_translate_query("SELECT 1"))
            cur.fetchone()
            ok = True
        finally:
            _release_db_connection(conn)
        latency_ms = round((time.monotonic() - t0) * 1000, 1)
    except Exception as e:
        error = str(e)[:300]
    set_health("db", ok, error)
    return jsonify({
        "ok": ok,
        "correlation_id": cid,
        "database": {"ok": ok, "latency_ms": latency_ms, "error": error},
    }), 200 if ok else 503


@app.route("/health/socketio")
def health_socketio():
    """Socket.IO health: reports whether the server-side Socket.IO instance is initialized."""
    cid = get_correlation_id()
    ok = socketio is not None
    set_health("socketio", ok)
    return jsonify({
        "ok": ok,
        "correlation_id": cid,
        "socketio": {"ok": ok, "async_mode": socketio.async_mode if socketio else None},
    }), 200 if ok else 503


@app.route("/health/full")
def health_full():
    """Aggregate health: all critical dependencies."""
    cid = get_correlation_id()
    checks = {}

    # Database
    db_ok = False
    db_error = None
    try:
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            cur.execute(_translate_query("SELECT 1"))
            cur.fetchone()
            db_ok = True
        finally:
            _release_db_connection(conn)
    except Exception as e:
        db_error = str(e)[:200]
    checks["database"] = {"ok": db_ok, "error": db_error}
    set_health("db", db_ok, db_error)

    # Auth-version migration status (session revocation availability).
    auth_version_ok = False
    try:
        auth_version_ok = _auth_version_column_exists("admin_users")
    except Exception as e:
        db_error = str(e)[:200]
    checks["auth_version"] = {
        "ok": auth_version_ok,
        "migration_failed": bool(_AUTH_VERSION_MIGRATION_FAILED),
    }
    set_health("auth_version", auth_version_ok)

    # Socket.IO
    sio_ok = socketio is not None
    checks["socketio"] = {"ok": sio_ok}
    set_health("socketio", sio_ok)

    all_ok = db_ok and sio_ok
    return jsonify({
        "ok": all_ok,
        "status": "healthy" if all_ok else "degraded",
        "correlation_id": cid,
        "checks": checks,
        "recent_errors": len(get_recent_errors(10)),
    }), 200 if all_ok else 503


@app.errorhandler(400)
def bad_request(e):
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": getattr(e, "description", "Bad request")}), 400
    return render_template("shared/error.html", code=400, message=getattr(e, "description", "Bad request")), 400


@app.errorhandler(404)
def not_found(e):
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": "Not found"}), 404
    return render_template("shared/error.html", code=404, message="Page not found."), 404


@app.errorhandler(500)
def server_error(e):
    if request.path.startswith("/api/"):
        return jsonify({"ok": False, "error": "Internal server error"}), 500
    return render_template("shared/error.html", code=500, message="Internal server error."), 500


# ----------------------------------------------------------------------
# Chat / messaging (persisted in SQL Server, real-time via Socket.IO)
# ----------------------------------------------------------------------

def ensure_conversation(customer_id: int):
    conv = fetch_one("SELECT id, customer_id, created_at, updated_at, last_message_at FROM dbo.conversations WHERE customer_id=?", (customer_id,))
    if conv:
        return conv
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                _translate_query(
                    "INSERT INTO dbo.conversations (customer_id, created_at, updated_at) VALUES (%s, NOW(), NOW()) RETURNING id"
                ),
                (customer_id,),
            )
            cid = cur.fetchone()[0]
        else:
            cur.execute(
                _translate_query(
                    "INSERT INTO dbo.conversations (customer_id, created_at, updated_at) VALUES (?, GETDATE(), GETDATE())"
                ),
                (customer_id,),
            )
            cid = cur.lastrowid
        conn.commit()
    except Exception:
        conn.rollback()
        # race: maybe created concurrently
        try:
            _release_db_connection(conn)
        except Exception:
            pass
        conv = fetch_one("SELECT id, customer_id, created_at, updated_at, last_message_at FROM dbo.conversations WHERE customer_id=?", (customer_id,))
        if conv:
            return conv
        raise
    else:
        _release_db_connection(conn)
        return fetch_one("SELECT id, customer_id, created_at, updated_at, last_message_at FROM dbo.conversations WHERE id=?", (cid,))


def get_or_create_conversation_for_customer(customer_id: int):
    return ensure_conversation(customer_id)


def list_conversations_for_admin():
    if is_using_postgresql():
        return fetch_all(
            """
            SELECT c.id, c.customer_id, c.updated_at, c.last_message_at,
                   cu.full_name, cu.email, cu.company_name,
                   (SELECT COUNT(1) FROM chat_messages m WHERE m.conversation_id=c.id AND m.sender_role='customer' AND m.is_read = FALSE) AS unread_for_admin,
                   (SELECT body FROM chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body
            FROM conversations c
            JOIN customers cu ON cu.id = c.customer_id
            ORDER BY COALESCE(c.last_message_at, c.updated_at) DESC, c.id DESC
            """
        )
    return fetch_all(
        """
        SELECT c.id, c.customer_id, c.updated_at, c.last_message_at,
               cu.full_name, cu.email, cu.company_name,
               (SELECT COUNT(1) FROM chat_messages m WHERE m.conversation_id=c.id AND m.sender_role='customer' AND m.is_read=0) AS unread_for_admin,
               (SELECT body FROM chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body
        FROM conversations c
        JOIN customers cu ON cu.id = c.customer_id
        ORDER BY COALESCE(c.last_message_at, c.updated_at) DESC, c.id DESC
        """
    )


def list_messages(conversation_id: int, limit: int = 200):
    # Latest `limit` messages, oldest-first for display. Ordered by id (the
    # monotonic insertion sequence) rather than created_at: PostgreSQL NOW()
    # is transaction-start time, so concurrent inserts can have created_at
    # out of order relative to id, which would scramble the display.
    rows = fetch_all(
        f"""
        SELECT id, conversation_id, sender_role, sender_id, sender_name, body, is_read, read_at, created_at
        FROM chat_messages
        WHERE conversation_id=?
        ORDER BY id DESC
        LIMIT {int(limit)}
        """,
        (conversation_id,),
    )
    rows.reverse()
    return rows


def list_messages_since(conversation_id: int, after_id: int, limit: int = 200):
    # Incremental sync: messages newer than `after_id`, oldest-first (by id).
    if after_id is None or after_id <= 0:
        return list_messages(conversation_id, limit)
    rows = fetch_all(
        f"""
        SELECT id, conversation_id, sender_role, sender_id, sender_name, body, is_read, read_at, created_at
        FROM chat_messages
        WHERE conversation_id=? AND id > ?
        ORDER BY id ASC
        LIMIT {int(limit)}
        """,
        (conversation_id, int(after_id)),
    )
    return rows


def _is_deadlock_or_timeout(err) -> bool:
    """True for DB deadlocks / lock timeouts that are safe to retry."""
    args = getattr(err, "args", ())
    code = str(args[0]) if args else ""
    msg = str(err).lower()
    if "deadlock" in msg or "deadlock" in code:
        return True
    if "lock wait timeout" in msg or "lock timeout" in msg or "1205" in code:
        return True
    if "could not serialize access" in msg or "40001" in code:
        return True
    if "expired" in msg or "closed" in msg or ("pool" in msg and "timeout" in msg):
        return True
    return False


def save_chat_message(conversation_id: int, sender_role: str, sender_id, sender_name: str, body: str):
    body = clean_text(body, 4000)
    if not body:
        raise ValueError("Message cannot be empty.")
    # Retry on transient deadlocks/lock timeouts (concurrent writers can
    # deadlock on the conversations row update). Never drops the message.
    last_err = None
    for attempt in range(4):
        conn = get_db_connection()
        msg = None
        try:
            cur = conn.cursor()
            if is_using_postgresql():
                cur.execute(
                    _translate_query(
                        """
                        INSERT INTO dbo.chat_messages (conversation_id, sender_role, sender_id, sender_name, body, is_read, created_at)
                        VALUES (%s, %s, %s, %s, %s, FALSE, NOW())
                        RETURNING id, conversation_id, sender_role, sender_id, sender_name, body, is_read, read_at, created_at
                        """
                    ),
                    (conversation_id, sender_role, sender_id, sender_name, body),
                )
                row = cur.fetchone()
                if row:
                    cols = [c[0] for c in cur.description]
                    msg = dict(zip(cols, row))
            else:
                cur.execute(
                    _translate_query(
                        """
                        INSERT INTO dbo.chat_messages (conversation_id, sender_role, sender_id, sender_name, body, is_read, created_at)
                        VALUES (?, ?, ?, ?, ?, 0, GETDATE())
                        """
                    ),
                    (conversation_id, sender_role, sender_id, sender_name, body),
                )
                msg_id = cur.lastrowid
                # Construct the message dict directly to avoid a separate
                # SELECT row fetch (saves one query per insert on SQLite/MariaDB).
                msg = {
                    "id": msg_id,
                    "conversation_id": conversation_id,
                    "sender_role": sender_role,
                    "sender_id": sender_id,
                    "sender_name": sender_name,
                    "body": body,
                    "is_read": False,
                    "read_at": None,
                    "created_at": datetime.utcnow().isoformat(),
                }
            cur.execute(
                _translate_query(
                    "UPDATE dbo.conversations SET updated_at=GETDATE(), last_message_at=GETDATE() WHERE id=?"
                ),
                (conversation_id,),
            )
            conn.commit()
            if msg:
                return msg
            last_err = RuntimeError("insert returned no row")
        except Exception as e:
            conn.rollback()
            last_err = e
            if _is_deadlock_or_timeout(e) and attempt < 3:
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
        finally:
            _release_db_connection(conn)
    raise last_err


def mark_messages_read(conversation_id: int, reader_role: str):
    # reader_role 'admin' marks customer messages read; 'customer' marks admin messages read
    other = 'customer' if reader_role == 'admin' else 'admin'
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                "UPDATE chat_messages SET is_read = TRUE, read_at = NOW() WHERE conversation_id = %s AND sender_role = %s AND is_read = FALSE",
                (conversation_id, other),
            )
        else:
            cur.execute(
                _translate_query(
                    "UPDATE dbo.chat_messages SET is_read=1, read_at=GETDATE() WHERE conversation_id=? AND sender_role=? AND is_read=0"
                ),
                (conversation_id, other),
            )
        conn.commit()
        return cur.rowcount
    except Exception:
        conn.rollback()
        raise
    finally:
        _release_db_connection(conn)


def serialize_message(m):
    if not m:
        return None
    created = m.get('created_at')
    if hasattr(created, 'isoformat'):
        created = created.strftime('%Y-%m-%d %H:%M:%S')
    read_at = m.get('read_at')
    if hasattr(read_at, 'isoformat'):
        read_at = read_at.strftime('%Y-%m-%d %H:%M:%S')
    return {
        'id': m.get('id'),
        'conversation_id': m.get('conversation_id'),
        'sender_role': m.get('sender_role'),
        'sender_id': m.get('sender_id'),
        'sender_name': m.get('sender_name'),
        'body': m.get('body'),
        'is_read': bool(m.get('is_read')),
        'read_at': read_at,
        'created_at': created,
    }


@app.route('/customer/chat')
@customer_required
def customer_chat():
    customer_id = session['customer_id']
    conv = get_or_create_conversation_for_customer(customer_id)
    messages = list_messages(conv['id'])
    mark_messages_read(conv['id'], 'customer')
    return render_template('customer/chat.html', conversation=conv, messages=messages)


@app.route('/admin/chat')
@login_required
def admin_chat():
    conversations = list_conversations_for_admin() if table_exists('conversations') else []
    selected_id = request.args.get('conversation_id', type=int)
    selected = None
    messages = []
    if conversations:
        if selected_id:
            selected = next((c for c in conversations if c['id'] == selected_id), None)
        if not selected:
            selected = conversations[0]
        messages = list_messages(selected['id'])
        mark_messages_read(selected['id'], 'admin')
        for c in conversations:
            if c['id'] == selected['id']:
                c['unread_for_admin'] = 0
    return render_template('admin/chat.html', conversations=conversations, selected=selected, messages=messages)


@app.route('/api/chat/customer/messages', methods=['GET', 'POST'])
@customer_required
def api_customer_chat_messages():
    customer_id = session['customer_id']
    # Retry the whole operation on transient deadlocks/lock timeouts so
    # concurrent writers never surface a 500 and never lose a message.
    last_err = None
    for attempt in range(4):
        try:
            return _api_customer_chat_messages(customer_id)
        except Exception as e:
            last_err = e
            if _is_deadlock_or_timeout(e) and attempt < 3:
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
    raise last_err


def _api_customer_chat_messages(customer_id: int):
    conv = get_or_create_conversation_for_customer(customer_id)
    if request.method == 'GET':
        mark_messages_read(conv['id'], 'customer')
        msgs = list_messages(conv['id'])
        return jsonify({'ok': True, 'conversation_id': conv['id'], 'messages': [serialize_message(m) for m in msgs]})
    # Accept both JSON (AJAX/fetch) and form-urlencoded (native HTML form
    # fallback when JavaScript is unavailable or fails).
    data = request.get_json(silent=True) or {}
    if not data and request.form:
        data = request.form.to_dict()
    body = (data.get('body') or '').strip()
    if not body:
        if request.is_json:
            return jsonify({'ok': False, 'error': 'Message cannot be empty.'}), 400
        flash('Message cannot be empty.', 'error')
        return redirect(url_for('customer_chat'))
    cust = fetch_one('SELECT full_name FROM dbo.customers WHERE id=?', (customer_id,))
    msg = save_chat_message(conv['id'], 'customer', customer_id, (cust or {}).get('full_name') or session.get('customer_email'), body)
    payload = {'conversation_id': conv['id'], 'message': serialize_message(msg)}
    socketio.emit('chat_message', payload, to='admins')
    socketio.emit('chat_message', payload, to=f"customer_{customer_id}")
    # Create notifications for all admins and emit socket notification
    try:
        if is_using_postgresql():
            admins = fetch_all("SELECT id FROM admin_users WHERE is_active = TRUE")
        else:
            admins = fetch_all("SELECT id FROM dbo.admin_users WHERE is_active = 1")
        customer_name = (cust or {}).get('full_name') or session.get('customer_email') or 'Customer'
        notif_content = f"New message from {customer_name}"
        create_admin_notifications_bulk([a['id'] for a in admins], customer_id, msg['id'], notif_content)
        socketio.emit('admin_notification', {
            'type': 'new_message',
            'customer_id': customer_id,
            'customer_name': customer_name,
            'message_id': msg['id'],
            'conversation_id': conv['id'],
            'content': notif_content,
        }, to='admins')
    except Exception:
        app.logger.exception("Failed to create admin notifications for new customer message")
    # Native HTML form fallback: redirect back to chat page with flash.
    # AJAX/fetch calls (request.is_json) get JSON as before.
    if not request.is_json:
        flash('Message sent.', 'success')
        return redirect(url_for('customer_chat'))
    return jsonify({'ok': True, **payload})


@app.route('/api/chat/admin/conversations/<int:conversation_id>/messages', methods=['GET', 'POST'])
@login_required
def api_admin_chat_messages(conversation_id):
    # Retry the whole operation on transient deadlocks/lock timeouts.
    last_err = None
    for attempt in range(4):
        try:
            return _api_admin_chat_messages(conversation_id)
        except Exception as e:
            last_err = e
            if _is_deadlock_or_timeout(e) and attempt < 3:
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
    raise last_err


def _api_admin_chat_messages(conversation_id: int):
    conv = fetch_one('SELECT c.id, c.customer_id, cu.full_name, cu.email FROM dbo.conversations c JOIN dbo.customers cu ON cu.id=c.customer_id WHERE c.id=?', (conversation_id,))
    if not conv:
        return jsonify({'ok': False, 'error': 'Conversation not found.'}), 404
    if request.method == 'GET':
        after = request.args.get('after', type=int)
        if after is not None:
            msgs = list_messages_since(conversation_id, after)
        else:
            mark_messages_read(conversation_id, 'admin')
            msgs = list_messages(conversation_id)
        return jsonify({'ok': True, 'conversation': {'id': conv['id'], 'customer_id': conv['customer_id'], 'full_name': conv['full_name'], 'email': conv['email']}, 'messages': [serialize_message(m) for m in msgs]})
    data = request.get_json(silent=True) or {}
    body = (data.get('body') or '').strip()
    if not body:
        return jsonify({'ok': False, 'error': 'Message cannot be empty.'}), 400
    admin_email = session.get('admin_email') or 'Admin'
    msg = save_chat_message(conversation_id, 'admin', session.get('admin_id'), admin_email, body)
    payload = {'conversation_id': conversation_id, 'message': serialize_message(msg)}
    socketio.emit('chat_message', payload, to='admins')
    socketio.emit('chat_message', payload, to=f"customer_{conv['customer_id']}")
    # Create customer notification record for admin reply (before email)
    try:
        create_customer_notification(
            conv['customer_id'],
            f"New reply from admin on your conversation.",
            "new_message",
        )
    except Exception:
        app.logger.exception("Failed to create customer notification for admin reply.")
    # Email notification in background: SMTP must never block the reply.
    cust_email = conv.get('email')
    cust_name = conv.get('full_name') or 'Customer'
    if cust_email:
        def _send_reply_email():
            with app.app_context():
                sent, err = send_email(
                    cust_email,
                    "New Message from Admin on Your Order Conversation",
                    f"Dear {cust_name},\n\nYou have received a new reply from our support team regarding your conversation.\n\nMessage: {body}\n\nLog in to your account to view and respond.\n\nBest regards,\nNisanho Team",
                    html=f"<p>Dear {html.escape(cust_name or '')},</p><p>You have received a new reply from our support team regarding your conversation.</p><p><strong>Message:</strong> {html.escape(body)}</p><p>Log in to your account to view and respond.</p><p>Best regards,<br>Nisanho Team</p>",
                )
                if not sent:
                    app.logger.warning(f"Failed to send admin reply email to customer: {err}")

        threading.Thread(target=_send_reply_email, daemon=True).start()
    return jsonify({'ok': True, **payload})


@app.route('/api/chat/admin/unread-count')
@login_required
def api_admin_chat_unread():
    if is_using_postgresql():
        row = fetch_one("SELECT COUNT(1) AS cnt FROM chat_messages WHERE sender_role='customer' AND is_read=FALSE") if table_exists('chat_messages') else {'cnt': 0}
    else:
        row = fetch_one("SELECT COUNT(1) AS cnt FROM dbo.chat_messages WHERE sender_role='customer' AND is_read=0") if table_exists('chat_messages') else {'cnt': 0}
    return jsonify({'ok': True, 'count': int((row or {}).get('cnt') or 0)})


@app.route('/api/admin/contact/unread-count')
@login_required
def api_admin_contact_unread():
    if table_exists('contact_messages'):
        try:
            if is_using_postgresql():
                row = fetch_one("SELECT COUNT(1) AS cnt FROM contact_messages WHERE is_read = FALSE")
            else:
                row = fetch_one("SELECT COUNT(1) AS cnt FROM contact_messages WHERE is_read = 0")
        except Exception:
            app.logger.exception("Failed to read contact_messages.is_read; defaulting unread count to 0")
            row = {'cnt': 0}
    else:
        row = {'cnt': 0}
    return jsonify({'ok': True, 'count': int((row or {}).get('cnt') or 0)})


@app.route('/api/chat/customer/unread-count')
@customer_required
def api_customer_chat_unread():
    conv = fetch_one('SELECT id FROM dbo.conversations WHERE customer_id=?', (session['customer_id'],))
    if not conv or not table_exists('chat_messages'):
        return jsonify({'ok': True, 'count': 0})
    row = fetch_one("SELECT COUNT(1) AS cnt FROM chat_messages WHERE conversation_id=%s AND sender_role='admin' AND is_read=FALSE", (conv['id'],)) if is_using_postgresql() else fetch_one("SELECT COUNT(1) AS cnt FROM dbo.chat_messages WHERE conversation_id=? AND sender_role='admin' AND is_read=0", (conv['id'],))
    return jsonify({'ok': True, 'count': int((row or {}).get('cnt') or 0)})


# ----------------------------------------------------------------------
# Customer Messages (Conversation Inbox) API
# ----------------------------------------------------------------------
def list_conversations_for_customer(customer_id: int):
    """Return the customer's conversations with latest-message/unread data.

    Shared by the Messages page render and the inbox API so the server-rendered
    inbox cannot drift from the API (it previously received the bare conversation
    row, which had no last_body/unread_count).
    """
    return fetch_all(
        _translate_query(
            """
            SELECT c.id, c.customer_id, c.created_at, c.updated_at, c.last_message_at,
                   (SELECT COUNT(1) FROM dbo.chat_messages m WHERE m.conversation_id=c.id AND m.sender_role='admin' AND m.is_read=FALSE) AS unread_count,
                   (SELECT m.body FROM dbo.chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_body,
                   (SELECT m.created_at FROM dbo.chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_message_at,
                   (SELECT m.sender_role FROM dbo.chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_sender_role,
                   (SELECT m.sender_name FROM dbo.chat_messages m WHERE m.conversation_id=c.id ORDER BY m.created_at DESC, m.id DESC LIMIT 1) AS last_sender_name
            FROM dbo.conversations c
            WHERE c.customer_id = ?
            ORDER BY c.last_message_at IS NULL, c.last_message_at DESC, c.updated_at DESC, c.id DESC
            """
        ),
        (customer_id,),
    ) or []


@app.route('/customer/messages')
@customer_required
def customer_messages():
    customer_id = session['customer_id']
    conv = get_or_create_conversation_for_customer(customer_id)
    messages = list_messages(conv['id'])
    mark_messages_read(conv['id'], 'customer')
    # Pass the full conversation row (last_body/unread_count) so the initial
    # inbox render is correct even before the JS inbox refresh completes.
    conversations = list_conversations_for_customer(customer_id)
    selected = next((c for c in conversations if c['id'] == conv['id']),
                    conversations[0] if conversations else conv)
    return render_template('customer/messages.html', conversation=selected, messages=messages)


@app.route('/api/customer/conversations', methods=['GET'])
@customer_required
def api_customer_conversations():
    customer_id = session['customer_id']
    convs = list_conversations_for_customer(customer_id)
    return jsonify({'ok': True, 'conversations': convs})


@app.route('/api/customer/conversations/<int:conv_id>/messages', methods=['GET', 'POST'])
@customer_required
def api_customer_conversation_messages(conv_id):
    customer_id = session['customer_id']
    # Verify ownership: conversation must belong to this customer
    conv = fetch_one(
        _translate_query(
            """
            SELECT c.id, c.customer_id FROM dbo.conversations c WHERE c.id = ? AND c.customer_id = ?
            """
        ),
        (conv_id, customer_id),
    )
    if not conv:
        return jsonify({'ok': False, 'error': 'Conversation not found or access denied.'}), 404

    if request.method == 'GET':
        msgs = list_messages(conv_id)
        mark_messages_read(conv_id, 'customer')
        return jsonify({'ok': True, 'conversation_id': conv_id, 'messages': [serialize_message(m) for m in msgs]})

    # POST: send a reply
    data = request.get_json(silent=True) or {}
    if not data and request.form:
        data = request.form.to_dict()
    body = (data.get('body') or '').strip()
    if not body:
        if request.is_json:
            return jsonify({'ok': False, 'error': 'Message cannot be empty.'}), 400
        flash('Message cannot be empty.', 'error')
        return redirect(url_for('customer_messages'))

    cust = fetch_one('SELECT full_name FROM dbo.customers WHERE id=?', (customer_id,))
    msg = save_chat_message(conv_id, 'customer', customer_id, (cust or {}).get('full_name') or session.get('customer_email'), body)
    payload = {'conversation_id': conv_id, 'message': serialize_message(msg)}
    socketio.emit('chat_message', payload, to='admins')
    socketio.emit('chat_message', payload, to=f"customer_{customer_id}")
    # Create notifications for all admins
    try:
        if is_using_postgresql():
            admins = fetch_all("SELECT id FROM admin_users WHERE is_active = TRUE")
        else:
            admins = fetch_all("SELECT id FROM dbo.admin_users WHERE is_active = 1")
        customer_name = (cust or {}).get('full_name') or session.get('customer_email') or 'Customer'
        notif_content = f"New message from {customer_name}"
        create_admin_notifications_bulk([a['id'] for a in admins], customer_id, msg['id'], notif_content)
        socketio.emit('admin_notification', {
            'type': 'new_message',
            'customer_id': customer_id,
            'customer_name': customer_name,
            'message_id': msg['id'],
            'conversation_id': conv_id,
            'content': notif_content,
        }, to='admins')
    except Exception:
        app.logger.exception("Failed to create admin notifications for new customer message")
    if not request.is_json:
        flash('Message sent.', 'success')
        return redirect(url_for('customer_messages'))
    return jsonify({'ok': True, 'conversation_id': conv_id, 'message': serialize_message(msg)})


# ----------------------------------------------------------------------
# Admin notifications API
# ----------------------------------------------------------------------
@app.route('/api/admin/notifications', methods=['GET'])
@login_required
def api_admin_notifications():
    admin_id = session.get('admin_id')
    notifications = get_admin_notifications(admin_id, limit=100)
    return jsonify({'ok': True, 'notifications': notifications})


@app.route('/api/admin/notifications/unread-count', methods=['GET'])
@login_required
def api_admin_notifications_unread():
    admin_id = session.get('admin_id')
    count = get_admin_notification_unread_count(admin_id)
    return jsonify({'ok': True, 'count': count})


@app.route('/api/admin/notifications/<int:notification_id>/read', methods=['POST'])
@login_required
def api_admin_notification_read(notification_id):
    admin_id = session.get('admin_id')
    ok = mark_admin_notification_read(admin_id, notification_id)
    count = get_admin_notification_unread_count(admin_id)
    return jsonify({'ok': ok, 'unread_count': count})


@app.route('/api/admin/notifications/read-all', methods=['POST'])
@login_required
def api_admin_notifications_read_all():
    admin_id = session.get('admin_id')
    updated = mark_all_admin_notifications_read(admin_id)
    count = get_admin_notification_unread_count(admin_id)
    return jsonify({'ok': True, 'updated': updated, 'unread_count': count})


@app.route('/api/admin/contact/notifications', methods=['GET'])
@login_required
def api_admin_contact_notifications():
    admin_id = session.get('admin_id')
    notifications = get_contact_inquiry_notifications(admin_id, limit=100)
    return jsonify({'ok': True, 'notifications': notifications})


@app.route('/api/admin/contact/notifications/unread-count', methods=['GET'])
@login_required
def api_admin_contact_notifications_unread():
    admin_id = session.get('admin_id')
    count = get_contact_inquiry_unread_count(admin_id)
    return jsonify({'ok': True, 'count': count})


@app.route('/api/admin/contact/notifications/<int:notification_id>/read', methods=['POST'])
@login_required
def api_admin_contact_notification_read(notification_id):
    admin_id = session.get('admin_id')
    ok = mark_contact_inquiry_notification_read(admin_id, notification_id)
    count = get_contact_inquiry_unread_count(admin_id)
    return jsonify({'ok': ok, 'unread_count': count})


@app.route('/api/admin/contact/notifications/read-all', methods=['POST'])
@login_required
def api_admin_contact_notifications_read_all():
    admin_id = session.get('admin_id')
    updated = mark_all_contact_inquiries_read(admin_id)
    count = get_contact_inquiry_unread_count(admin_id)
    return jsonify({'ok': True, 'updated': updated, 'unread_count': count})


# ----------------------------------------------------------------------
# Contact reply delivery status API (for frontend auto-refresh)
# ----------------------------------------------------------------------
@app.route('/api/admin/messages/<int:message_id>/replies', methods=['GET'])
@login_required
def api_admin_message_replies(message_id):
    """Return delivery status for all replies to a contact message."""
    replies = fetch_all(
        _translate_query("""
            SELECT r.id, r.reply_content, r.email_sent, r.email_error,
                   r.email_sent_at, r.created_at,
                   u.email AS admin_email, u.full_name AS admin_name
            FROM contact_message_replies r
            LEFT JOIN admin_users u ON u.id = r.admin_id
            WHERE r.contact_message_id = ?
            ORDER BY r.created_at ASC
        """),
        (message_id,),
    )
    return jsonify({'ok': True, 'replies': replies})


# ----------------------------------------------------------------------
# Customer notifications API
# ----------------------------------------------------------------------
@app.route('/api/customer/notifications', methods=['GET'])
@customer_required
def api_customer_notifications():
    customer_id = session.get('customer_id')
    try:
        notifications = fetch_all(
            """
            SELECT id, customer_id, notification_type, notification_content,
                   is_read, created_at, read_at
            FROM customer_notifications
            WHERE customer_id = ?
            ORDER BY created_at DESC, id DESC
            LIMIT 50
            """,
            (customer_id,),
        )
    except Exception:
        notifications = []
    return jsonify({'ok': True, 'notifications': notifications})


# ----------------------------------------------------------------------
# Email worker health diagnostic API
# ----------------------------------------------------------------------
@app.route('/api/admin/email/worker-health', methods=['GET'])
@login_required
def api_admin_email_worker_health():
    """Return the health of the background email worker and queue.

    Never exposes API keys, credentials, or other secrets.
    """
    # Read worker state under the lock to avoid a race between reading
    # _email_worker_thread and calling is_alive() on it.
    with _email_system_lock:
        _thread = _email_worker_thread
        worker_alive = _thread is not None and _thread.is_alive()
        worker_started = _email_worker_started
        supervisor_thread = _email_supervisor_thread
        supervisor_running = supervisor_thread is not None and supervisor_thread.is_alive()
        restart_count = _email_supervisor_restart_count
        consecutive_restarts = _email_supervisor_consecutive_restarts
        consecutive_attempts = _email_supervisor_consecutive_attempts
        last_restart_at = _email_supervisor_last_restart_wall
    supervisor_backoff = _email_supervisor_backoff_seconds()
    try:
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            if is_using_postgresql():
                cur.execute(
                    "SELECT status, COUNT(*) AS cnt FROM email_notifications GROUP BY status"
                )
            else:
                cur.execute(_translate_query(
                    "SELECT status, COUNT(*) AS cnt FROM email_notifications GROUP BY status"
                ))
            status_counts = {}
            for row in cur.fetchall():
                if isinstance(row, dict):
                    # MariaDB/PostgreSQL drivers may return dict rows; use the
                    # aliased column instead of positional indexes.
                    status_counts[row.get("status")] = int(row.get("cnt") or 0)
                else:
                    status_counts[row[0]] = row[1]
        finally:
            _release_db_connection(conn)
    except Exception:
        status_counts = {}
        app.logger.exception("Failed to read email queue counts for health check")

    return jsonify({
        'ok': True,
        'email_system_initialized': _email_system_initialized,
        'worker_running': worker_alive,
        'worker_started': worker_started,
        'supervisor_running': supervisor_running,
        'restart_count': restart_count,
        'consecutive_restarts': consecutive_restarts,
        'consecutive_attempts': consecutive_attempts,
        'supervisor_backoff_seconds': supervisor_backoff,
        'last_restart_at': last_restart_at.isoformat() if last_restart_at else None,
        'email_provider': EMAIL_PROVIDER,
        'resend_configured': bool(RESEND_API_KEY) and bool(RESEND_FROM_EMAIL),
        'resend_from_configured': bool(RESEND_FROM_EMAIL),
        'queue_counts': status_counts,
        'pending_count': status_counts.get('pending', 0),
        'failed_count': status_counts.get('failed', 0),
    })


@app.route('/api/customer/notifications/unread-count', methods=['GET'])
@customer_required
def api_customer_notifications_unread():
    customer_id = session.get('customer_id')
    try:
        row = fetch_one(
            "SELECT COUNT(1) AS cnt FROM customer_notifications WHERE customer_id = %s AND is_read = FALSE",
            (customer_id,),
        ) if is_using_postgresql() else fetch_one(
            _translate_query(
                "SELECT COUNT(1) AS cnt FROM customer_notifications WHERE customer_id = ? AND is_read = 0"
            ),
            (customer_id,),
        )
        count = int((row or {}).get('cnt') or 0)
    except Exception:
        count = 0
    return jsonify({'ok': True, 'count': count})


@app.route('/api/customer/notifications/<int:notification_id>/read', methods=['POST'])
@customer_required
def api_customer_notification_read(notification_id):
    customer_id = session.get('customer_id')
    try:
        ok = mark_customer_notification_read(customer_id, notification_id)
    except Exception:
        ok = False
    count = 0
    try:
        row = fetch_one(
            "SELECT COUNT(1) AS cnt FROM customer_notifications WHERE customer_id = %s AND is_read = FALSE",
            (customer_id,),
        ) if is_using_postgresql() else fetch_one(
            _translate_query(
                "SELECT COUNT(1) AS cnt FROM customer_notifications WHERE customer_id = ? AND is_read = 0"
            ),
            (customer_id,),
        )
        count = int((row or {}).get('cnt') or 0)
    except Exception:
        count = 0
    return jsonify({'ok': ok, 'unread_count': count})


@app.route('/api/customer/notifications/read-all', methods=['POST'])
@customer_required
def api_customer_notifications_read_all():
    """Mark all customer notifications as read."""
    customer_id = session.get('customer_id')
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                """
                UPDATE customer_notifications
                SET is_read = TRUE, read_at = NOW()
                WHERE customer_id = %s AND is_read = FALSE
                """,
                (customer_id,),
            )
        else:
            cur.execute(
                _translate_query(
                    """
                    UPDATE customer_notifications
                    SET is_read = 1, read_at = GETDATE()
                    WHERE customer_id = ? AND is_read = 0
                    """
                ),
                (customer_id,),
            )
        conn.commit()
        return jsonify({'ok': True, 'updated': cur.rowcount})
    except Exception:
        if conn:
            conn.rollback()
        return jsonify({'ok': False}), 500
    finally:
        if conn:
            _release_db_connection(conn)


@app.route('/api/reliability/js-error', methods=['POST'])
@limiter.limit("30 per minute")
def api_reliability_js_error():
    """Receive JavaScript error beacons from the frontend.

    No authentication required (beacon from browser). Stores only
    non-sensitive error metadata with correlation ID.
    """
    try:
        data = request.get_json(silent=True) or {}
        cid = data.get('cid', '') or get_correlation_id()
        record_error(
            correlation_id=cid,
            error_type='frontend_js_error',
            message=data.get('message', 'Frontend error')[:300],
            status_code=0,
            path=request.path,
            detail=f"type={data.get('type','')}",
        )
    except Exception:
        app.logger.exception("Failed to record frontend JS error")
    return jsonify({'ok': True}), 200


def mark_customer_notification_read(customer_id: int, notification_id: int) -> bool:
    """Mark a single customer notification as read."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                """
                UPDATE customer_notifications
                SET is_read = TRUE, read_at = NOW()
                WHERE id = %s AND customer_id = %s AND is_read = FALSE
                """,
                (notification_id, customer_id),
            )
        else:
            cur.execute(
                _translate_query(
                    """
                    UPDATE customer_notifications
                    SET is_read = 1, read_at = GETDATE()
                    WHERE id = ? AND customer_id = ? AND is_read = 0
                    """
                ),
                (notification_id, customer_id),
            )
        conn.commit()
        return cur.rowcount > 0
    except Exception:
        if conn:
            conn.rollback()
        return False
    finally:
        if conn:
            _release_db_connection(conn)


def create_customer_notification(customer_id: int, content: str, notif_type: str = "new_message") -> int | None:
    """Create a customer notification record and return its id."""
    conn = None
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        if is_using_postgresql():
            cur.execute(
                """
                INSERT INTO customer_notifications (customer_id, notification_type, notification_content, is_read, created_at)
                VALUES (%s, %s, %s, FALSE, NOW()) RETURNING id
                """,
                (customer_id, notif_type, content),
            )
            notif_id = cur.fetchone()[0]
        else:
            translated = _translate_query(
                """
                INSERT INTO customer_notifications (customer_id, notification_type, notification_content, is_read, created_at)
                VALUES (?, ?, ?, 0, GETDATE())
                """
            )
            cur.execute(
                translated,
                (customer_id, notif_type, content),
            )
            notif_id = cur.lastrowid
        conn.commit()
        return notif_id
    except Exception:
        if conn:
            conn.rollback()
        app.logger.exception("Failed to create customer notification")
        return None
    finally:
        if conn:
            _release_db_connection(conn)


# Socket.IO
@socketio.on('connect')
def on_connect():
    admin_id = session.get('admin_id')
    customer_id = session.get('customer_id')

    if admin_id:
        authenticated, available = _validate_session_auth("admin_users", admin_id, session.get("admin_auth_version"))
        if not available:
            emit('auth_failed', {'error': 'Authentication service temporarily unavailable. Please reconnect.'})
            return False
        if not authenticated:
            emit('auth_failed', {'error': 'Session expired. Please reload and sign in again.'})
            return False
        join_room('admins')
        emit('auth_ok', {'role': 'admin'})
    elif customer_id:
        authenticated, available = _validate_session_auth("customers", customer_id, session.get("customer_auth_version"))
        if not available:
            emit('auth_failed', {'error': 'Authentication service temporarily unavailable. Please reconnect.'})
            return False
        if not authenticated:
            emit('auth_failed', {'error': 'Session expired. Please reload and sign in again.'})
            return False
        join_room(f"customer_{customer_id}")
        emit('auth_ok', {'role': 'customer'})
    else:
        emit('auth_failed', {'error': 'Not authenticated.'})
        return False


@socketio.on('join_chat')
def on_join_chat(data=None):
    # customers join their conversation room; admins join specific conversation rooms
    data = data or {}
    conv_id = data.get('conversation_id')
    if session.get('admin_id') and conv_id:
        authenticated, available = _validate_session_auth("admin_users", session.get("admin_id"), session.get("admin_auth_version"))
        if not available:
            emit('chat_error', {'error': 'Authentication service temporarily unavailable. Please reconnect.'})
            return False
        if not authenticated:
            emit('chat_error', {'error': 'Session expired. Please reload and sign in again.'})
            return False
        conv = fetch_one('SELECT id FROM dbo.conversations WHERE id=?', (conv_id,))
        if conv:
            join_room(f'chat_{conv_id}')
            emit('joined_chat', {'conversation_id': conv_id})
    elif session.get('customer_id'):
        authenticated, available = _validate_session_auth("customers", session.get("customer_id"), session.get("customer_auth_version"))
        if not available:
            emit('chat_error', {'error': 'Authentication service temporarily unavailable. Please reconnect.'})
            return False
        if not authenticated:
            emit('chat_error', {'error': 'Session expired. Please reload and sign in again.'})
            return False
        conv = fetch_one('SELECT id FROM dbo.conversations WHERE customer_id=?', (session['customer_id'],))
        if conv:
            join_room(f'chat_{conv["id"]}')
            emit('joined_chat', {'conversation_id': conv['id']})


@socketio.on('chat_send')
def on_chat_send(data):
    data = data or {}
    if session.get('admin_id'):
        authenticated, available = _validate_session_auth("admin_users", session.get("admin_id"), session.get("admin_auth_version"))
        if not available:
            emit('chat_error', {'error': 'Authentication service temporarily unavailable. Please retry.'})
            return
        if not authenticated:
            emit('chat_error', {'error': 'Session expired. Please reload and sign in again.'})
            return
    elif session.get('customer_id'):
        authenticated, available = _validate_session_auth("customers", session.get("customer_id"), session.get("customer_auth_version"))
        if not available:
            emit('chat_error', {'error': 'Authentication service temporarily unavailable. Please retry.'})
            return
        if not authenticated:
            emit('chat_error', {'error': 'Session expired. Please reload and sign in again.'})
            return
    body = (data.get('body') or '').strip()
    if not body:
        emit('chat_error', {'error': 'Message cannot be empty.'})
        return
    if session.get('admin_id'):
        conv_id = data.get('conversation_id')
        conv = fetch_one('SELECT c.id, c.customer_id, cu.email, cu.full_name FROM dbo.conversations c JOIN dbo.customers cu ON cu.id=c.customer_id WHERE c.id=?', (conv_id,)) if conv_id else None
        if not conv:
            emit('chat_error', {'error': 'Conversation not found.'})
            return
        msg = save_chat_message(conv_id, 'admin', session.get('admin_id'), session.get('admin_email') or 'Admin', body)
        payload = {'conversation_id': conv_id, 'message': serialize_message(msg)}
        socketio.emit('chat_message', payload, to=f'chat_{conv_id}')
        socketio.emit('chat_message', payload, to=f"customer_{conv['customer_id']}")
        socketio.emit('chat_message', payload, to='admins')
        # Create customer notification record for admin reply (before email)
        try:
            create_customer_notification(
                conv['customer_id'],
                f"New reply from admin on your conversation.",
                "new_message",
            )
        except Exception:
            app.logger.exception("Failed to create customer notification via Socket.IO.")
        # Email notification in background: SMTP must never block messaging.
        cust_email = conv.get('email')
        cust_name = conv.get('full_name') or 'Customer'
        if cust_email:
            def _send_reply_email_socket():
                with app.app_context():
                    sent, err = send_email(
                        cust_email,
                        "New Message from Admin on Your Order Conversation",
                        f"Dear {cust_name},\n\nYou have received a new reply from our support team regarding your conversation.\n\nMessage: {body}\n\nLog in to your account to view and respond.\n\nBest regards,\nNisanho Team",
                        html=f"<p>Dear {html.escape(cust_name or '')},</p><p>You have received a new reply from our support team regarding your conversation.</p><p><strong>Message:</strong> {html.escape(body)}</p><p>Log in to your account to view and respond.</p><p>Best regards,<br>Nisanho Team</p>",
                    )
                    if not sent:
                        app.logger.warning(f"Failed to send admin reply email via Socket.IO: {err}")

            threading.Thread(target=_send_reply_email_socket, daemon=True).start()
        # Emit customer notification for new admin message via Socket.IO
        try:
            socketio.emit("customer_notification", {
                "type": "new_message",
                "conversation_id": conv_id,
                "message_id": msg["id"],
                "content": f"New message from admin on your conversation.",
            }, to=f"customer_{conv['customer_id']}")
        except Exception:
            app.logger.exception("Failed to emit customer notification via Socket.IO.")
        return
    if session.get('customer_id'):
        customer_id = session['customer_id']
        conv = get_or_create_conversation_for_customer(customer_id)
        cust = fetch_one('SELECT full_name FROM dbo.customers WHERE id=?', (customer_id,))
        msg = save_chat_message(conv['id'], 'customer', customer_id, (cust or {}).get('full_name') or session.get('customer_email'), body)
        payload = {'conversation_id': conv['id'], 'message': serialize_message(msg)}
        socketio.emit('chat_message', payload, to=f'chat_{conv["id"]}')
        socketio.emit('chat_message', payload, to='admins')
        socketio.emit('chat_message', payload, to=f"customer_{customer_id}")
        # Create notifications for all admins and emit socket notification
        try:
            if is_using_postgresql():
                admins = fetch_all("SELECT id FROM admin_users WHERE is_active = TRUE")
            else:
                admins = fetch_all("SELECT id FROM dbo.admin_users WHERE is_active = 1")
            customer_name = (cust or {}).get('full_name') or session.get('customer_email') or 'Customer'
            notif_content = f"New message from {customer_name}"
            create_admin_notifications_bulk([a['id'] for a in admins], customer_id, msg['id'], notif_content)
            socketio.emit('admin_notification', {
                'type': 'new_message',
                'customer_id': customer_id,
                'customer_name': customer_name,
                'message_id': msg['id'],
                'conversation_id': conv['id'],
                'content': notif_content,
            }, to='admins')
        except Exception:
            app.logger.exception("Failed to create admin notifications for new customer message")
        return
    emit('chat_error', {'error': 'Not authenticated.'})



def main():
    init_sqlite_db()
    try:
        init_admin_notifications_table()
    except Exception:
        app.logger.exception("Admin notifications table init skipped")
    try:
        _ensure_auth_version_columns()
    except Exception:
        app.logger.exception("Auth-version migration skipped")
    # Start the durable email notification worker (retry queue).
    # SMTP failures never block chat messaging; failed emails are retried.
    start_email_worker()
    if len(sys.argv) > 1 and sys.argv[1] == "create-admin":
        email = sys.argv[2] if len(sys.argv) > 2 else input("Administrator email: ")
        try:
            create_admin_account(email)
        except (RuntimeError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            raise SystemExit(1) from exc
        except Exception:
            app.logger.exception("Could not create administrator account.")
            raise SystemExit(1)
        print("Administrator account created.")
        return

    host = os.getenv("FLASK_HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    public_base = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")
    open_base = public_base or f"http://{host}:{port}"

    if os.getenv("AUTO_OPEN_BROWSER", "true").lower() == "true" and not debug:
        import threading
        import webbrowser

        def _open_browser():
            webbrowser.open(f"{open_base}/")

        threading.Timer(1.0, _open_browser).start()

    if public_base:
        print(f"Customer site:   {public_base}/")
        print(f"Admin login:     {public_base}/admin/login")

    socketio.run(
        app,
        host=host,
        port=port,
        debug=debug,
        allow_unsafe_werkzeug=True,
    )


try:
    _ensure_auth_version_columns()
except Exception:
    app.logger.exception("Auth-version migration skipped at import")


if __name__ == "__main__":
    main()
