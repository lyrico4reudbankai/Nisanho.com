"""
Nisanho Reliability Module

Provides:
- Correlation ID generation and propagation for request tracing
- Health check endpoints (app, database, Socket.IO)
- Structured error tracking with correlation IDs (in-memory, bounded)
- Database connection retry with bounded exponential backoff
- Email delivery retry with bounded exponential backoff
- Idempotency helpers for order/message creation to prevent duplicates

Designed for Render Free + Neon PostgreSQL constraints:
- No background processes
- No excessive polling
- No unbounded memory growth
- No credentials or sensitive data in logs
"""

import os
import time
import uuid
import threading
import logging
from collections import deque
from functools import wraps
from flask import g, jsonify, request, current_app

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Correlation ID
# ---------------------------------------------------------------------------

_CORRELATION_ID_HEADER = "X-Correlation-ID"
_RESPONSE_HEADER = "X-Correlation-ID"
_MAX_ERRORS = 200  # bounded in-memory error store

# ---------------------------------------------------------------------------
# Owner alert configuration (all via environment variables)
# ---------------------------------------------------------------------------

_OWNER_ALERT_EMAIL = os.getenv("OWNER_ALERT_EMAIL", "").strip()
_OWNER_ALERT_COOLDOWN_SECONDS = float(os.getenv("OWNER_ALERT_COOLDOWN_SECONDS", "300"))
_OWNER_ALERT_ERROR_THRESHOLD = int(os.getenv("OWNER_ALERT_ERROR_THRESHOLD", "5"))

# Alert state (in-memory, per-process)
_alert_lock = threading.Lock()
_alert_state = {
    "last_alert_ts": 0.0,
    "error_counts": {},  # "error_type|path" -> count since last alert
    "consecutive_db_failures": 0,
    "alerts_sent": 0,
}


def _scrub_sensitive(text: str) -> str:
    """Remove potential secrets from alert text.

    Strips anything that looks like a password, token, key, URL, or email.
    """
    if not text:
        return ""
    import re as _re
    # Remove email addresses
    text = _re.sub(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", "[redacted]", text)
    # Remove database URLs
    text = _re.sub(r"(postgres|postgresql|mysql|mariadb|sqlite)://[^\s]+", "[db-url-redacted]", text)
    # Remove common secret patterns
    text = _re.sub(r"(?i)(password|secret|token|api[_-]?key|private[_-]?key)\s*[:=]\s*\S+", r"\1=[redacted]", text)
    return text[:300]


def should_send_alert(error_type: str, path: str, is_db_failure: bool = False) -> bool:
    """Decide whether an owner alert should be sent.

    Groups repeated errors and enforces a cooldown. Returns True only when
    the threshold is met and the cooldown has elapsed.
    """
    now = time.time()
    with _alert_lock:
        if is_db_failure:
            _alert_state["consecutive_db_failures"] += 1
            # Alert on DB failure after threshold consecutive failures
            if _alert_state["consecutive_db_failures"] >= _OWNER_ALERT_ERROR_THRESHOLD:
                if now - _alert_state["last_alert_ts"] >= _OWNER_ALERT_COOLDOWN_SECONDS:
                    _alert_state["last_alert_ts"] = now
                    _alert_state["consecutive_db_failures"] = 0
                    return True
                return False
            return False

        key = f"{error_type}|{path or ''}"
        _alert_state["error_counts"][key] = _alert_state["error_counts"].get(key, 0) + 1
        count = _alert_state["error_counts"][key]
        if count >= _OWNER_ALERT_ERROR_THRESHOLD:
            if now - _alert_state["last_alert_ts"] >= _OWNER_ALERT_COOLDOWN_SECONDS:
                _alert_state["last_alert_ts"] = now
                _alert_state["error_counts"] = {}
                return True
            return False
        return False


def send_owner_alert(subject: str, body: str) -> tuple[bool, str | None]:
    """Send an alert email to the owner.

    Returns (success, error). Never blocks the application for long;
    delegates to the existing send_email() with its own timeout.
    """
    if not _OWNER_ALERT_EMAIL:
        return False, "OWNER_ALERT_EMAIL not configured"
    try:
        from app import send_email
        safe_subject = _scrub_sensitive(subject)
        safe_body = _scrub_sensitive(body)
        return send_email(_OWNER_ALERT_EMAIL, safe_subject, safe_body)
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


def get_alert_state() -> dict:
    """Return alert state for the admin health dashboard (no secrets)."""
    with _alert_lock:
        return {
            "owner_email_configured": bool(_OWNER_ALERT_EMAIL),
            "cooldown_seconds": _OWNER_ALERT_COOLDOWN_SECONDS,
            "error_threshold": _OWNER_ALERT_ERROR_THRESHOLD,
            "alerts_sent": _alert_state["alerts_sent"],
            "consecutive_db_failures": _alert_state["consecutive_db_failures"],
            "grouped_error_types": list(_alert_state["error_counts"].keys()),
        }


def record_alert_sent():
    with _alert_lock:
        _alert_state["alerts_sent"] += 1


def generate_correlation_id() -> str:
    return uuid.uuid4().hex[:16]


def get_correlation_id() -> str:
    return getattr(g, "correlation_id", None)


def set_correlation_id(cid: str):
    g.correlation_id = cid


# ---------------------------------------------------------------------------
# Error tracking (bounded in-memory, thread-safe)
# ---------------------------------------------------------------------------

_error_lock = threading.Lock()
_recent_errors = deque(maxlen=_MAX_ERRORS)
_health_state = {
    "db": {"ok": True, "last_check": 0.0, "last_error": None, "consecutive_failures": 0},
    "socketio": {"ok": True, "last_check": 0.0, "last_error": None, "consecutive_failures": 0},
    "app": {"ok": True, "start_time": time.monotonic()},
}


def record_error(correlation_id: str, error_type: str, message: str, status_code: int = 500, path: str = None, detail: str = None):
    """Record an error for the admin health dashboard.

    Never records passwords, session cookies, CSRF tokens, database URLs,
    or private customer messages. `detail` is optional and should not
    contain sensitive data.
    """
    entry = {
        "ts": time.time(),
        "correlation_id": correlation_id,
        "error_type": error_type,
        "message": message[:500],
        "status_code": status_code,
        "path": path,
    }
    if detail:
        entry["detail"] = detail[:500]
    with _error_lock:
        _recent_errors.append(entry)
    logger.error(
        "Reliability error | cid=%s type=%s status=%s path=%s msg=%s",
        correlation_id, error_type, status_code, path, message[:200],
    )

    # Trigger owner alert for critical errors (500s, DB/Socket.IO failures),
    # grouped and rate-limited. Never alert on 404s or client errors.
    is_critical = status_code >= 500 or error_type in {
        "database_connection_error",
        "socketio_connection_error",
        "db_outage",
    }
    if is_critical and _OWNER_ALERT_EMAIL and should_send_alert(error_type, path or ""):
        ok, err = send_owner_alert(
            subject=f"[Nisanho] Critical error: {error_type}",
            body=(
                f"A critical error occurred on Nisanho.\n\n"
                f"Type: {error_type}\n"
                f"Path: {path or '(unknown)'}\n"
                f"Status: {status_code}\n"
                f"Message: {_scrub_sensitive(message)[:300]}\n"
                f"Correlation ID: {correlation_id}\n"
            ),
        )
        if ok:
            record_alert_sent()
        else:
            logger.warning("Failed to send owner alert: %s", err)


def get_recent_errors(limit: int = 50):
    with _error_lock:
        return list(_recent_errors)[-limit:]


def get_error_count_since(since_ts: float) -> int:
    with _error_lock:
        return sum(1 for e in _recent_errors if e["ts"] >= since_ts)


# ---------------------------------------------------------------------------
# Health state
# ---------------------------------------------------------------------------

def set_health(component: str, ok: bool, error: str = None):
    if component not in _health_state:
        _health_state[component] = {"ok": True, "last_check": 0.0, "last_error": None, "consecutive_failures": 0}
    st = _health_state[component]
    st["last_check"] = time.monotonic()
    st["ok"] = ok
    if error:
        st["last_error"] = error
        st["consecutive_failures"] = st.get("consecutive_failures", 0) + 1
    else:
        st["consecutive_failures"] = 0
        st["last_error"] = None


def get_health_state() -> dict:
    return dict(_health_state)


# ---------------------------------------------------------------------------
# Database retry with bounded exponential backoff
# ---------------------------------------------------------------------------

def db_retry(func, max_attempts: int = 4, base_delay: float = 0.05, max_delay: float = 2.0, deadlock_check=None):
    """Execute a database operation with bounded exponential backoff.

    Retries only on transient failures (deadlocks, lock wait timeouts,
    connection errors). Non-transient errors are raised immediately.
    Returns the function result on success.
    """
    last_err = None
    for attempt in range(max_attempts):
        try:
            return func()
        except Exception as e:
            last_err = e
            if deadlock_check and not deadlock_check(e):
                raise
            if attempt < max_attempts - 1:
                delay = min(base_delay * (2 ** attempt), max_delay)
                time.sleep(delay)
    raise last_err


# ---------------------------------------------------------------------------
# Email retry with bounded exponential backoff
# ---------------------------------------------------------------------------

def email_retry(send_func, to: str, subject: str, body: str, html: str = None,
                max_attempts: int = 3, base_delay: float = 1.0, max_delay: float = 10.0):
    """Send email with bounded retry for transient SMTP failures.

    Returns (success: bool, error: str | None).
    Never blocks the calling thread for more than max_delay * max_attempts.
    """
    last_err = None
    for attempt in range(max_attempts):
        try:
            sent, err = send_func(to, subject, body, html)
            if sent:
                return True, None
            last_err = err or "Unknown email error"
        except Exception as e:
            last_err = str(e)
        if attempt < max_attempts - 1:
            delay = min(base_delay * (2 ** attempt), max_delay)
            time.sleep(delay)
    return False, last_err or "Email delivery failed after retries"


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------

_idempotency_lock = threading.Lock()
_processed_requests = {}  # key -> (timestamp, result_status)
_IDEMPOTENCY_TTL_SECONDS = 300  # 5 minutes


def _prune_idempotency():
    now = time.time()
    stale = [k for k, (ts, _) in _processed_requests.items() if now - ts > _IDEMPOTENCY_TTL_SECONDS]
    for k in stale:
        del _processed_requests[k]


def check_idempotency(key: str):
    """Return (is_duplicate: bool, previous_result: dict | None).

    If the key was seen recently, returns (True, previous_result).
    Otherwise registers the key and returns (False, None).
    """
    with _idempotency_lock:
        _prune_idempotency()
        if key in _processed_requests:
            return True, _processed_requests[key][1]
        _processed_requests[key] = (time.time(), None)
        return False, None


def mark_idempotency_result(key: str, result: dict):
    with _idempotency_lock:
        if key in _processed_requests:
            ts, _ = _processed_requests[key]
            _processed_requests[key] = (ts, result)


def make_idempotency_key(prefix: str, *parts) -> str:
    raw = "|".join(str(p) for p in parts)
    return f"{prefix}:{uuid.uuid5(uuid.NAMESPACE_URL, raw).hex[:12]}"


# ---------------------------------------------------------------------------
# Idempotency limitations (documentation)
# ---------------------------------------------------------------------------
#
# The current idempotency implementation is in-memory and per-process:
#
#   _processed_requests = {}  # key -> (timestamp, result_status)
#
# Limitations:
#   1. Single-process only — each Gunicorn worker has its own dict. With
#      --workers 1 --threads 4 (current Render Free setup), idempotency works
#      correctly within the single worker. Scaling to --workers > 1 without
#      sticky sessions or a shared store means duplicate requests hitting
#      different workers will NOT be deduplicated.
#   2. Not persistent — on application restart (Render redeploy, spin-down
#      after 15 min idle, or process crash), _processed_requests is empty.
#      A duplicate request arriving immediately after restart will be treated
#      as new. The TTL (300 seconds) means very old duplicates could be
#      re-processed after restart.
#   3. TTL-based expiry — entries older than _IDEMPOTENCY_TTL_SECONDS
#      (default 300s / 5 minutes) are pruned. A duplicate submission after
#      the TTL will create a new order.
#
# Future PostgreSQL-backed idempotency (not implemented):
#   - Add an `idempotency_keys` table (key TEXT PRIMARY KEY, created_at,
#     result JSONB). Check/insert in a single transaction with
#     ON CONFLICT DO NOTHING for cross-worker, persistent dedup.
#   - This would require a database migration (approved separately) and would
#     survive restarts and work across workers.
#
# No additional infrastructure (Redis, etc.) is introduced. For the current
# single-worker Render Free deployment, in-memory idempotency is sufficient
# to prevent double-submission from browser retries within a process lifetime.



# ---------------------------------------------------------------------------
# Request timing
# ---------------------------------------------------------------------------

_request_times = deque(maxlen=1000)
_request_times_lock = threading.Lock()


def record_request_time(path: str, method: str, elapsed_ms: float, status_code: int):
    with _request_times_lock:
        _request_times.append({
            "ts": time.time(),
            "path": path,
            "method": method,
            "elapsed_ms": elapsed_ms,
            "status_code": status_code,
        })


def get_slow_requests(threshold_ms: float = 2000, limit: int = 20):
    with _request_times_lock:
        slow = [r for r in _request_times if r["elapsed_ms"] > threshold_ms]
        return slow[-limit:]


def get_request_stats() -> dict:
    with _request_times_lock:
        if not _request_times:
            return {"count": 0, "avg_ms": 0, "p95_ms": 0, "error_rate": 0.0}
        times = [r["elapsed_ms"] for r in _request_times]
        errors = sum(1 for r in _request_times if r["status_code"] >= 500)
        sorted_times = sorted(times)
        p95_idx = int(len(sorted_times) * 0.95) - 1
        p95_idx = max(0, min(p95_idx, len(sorted_times) - 1))
        return {
            "count": len(times),
            "avg_ms": round(sum(times) / len(times), 1),
            "p95_ms": round(sorted_times[p95_idx], 1),
            "error_rate": round(errors / len(times) * 100, 2),
        }


# ---------------------------------------------------------------------------
# Optional Sentry integration (env-var gated, non-blocking)
# ---------------------------------------------------------------------------

_SENTRY_INITIALIZED = False


def init_sentry() -> bool:
    """Initialize Sentry SDK if SENTRY_DSN is configured.

    Returns True if Sentry was initialized, False otherwise.
    Never blocks app startup if sentry_sdk is missing or DSN is unset.
    """
    global _SENTRY_INITIALIZED
    if _SENTRY_INITIALIZED:
        return True

    dsn = os.getenv("SENTRY_DSN", "").strip()
    if not dsn:
        return False

    try:
        import sentry_sdk  # type: ignore
        from sentry_sdk.integrations.flask import FlaskIntegration  # type: ignore

        sentry_sdk.init(
            dsn=dsn,
            integrations=[FlaskIntegration()],
            # Only send errors, not transactions/traces (free tier friendly)
            traces_sample_rate=0.0,
            send_default_pii=False,
            # Scrub sensitive data before it leaves the server
            before_send=_sentry_before_send,
            # Tag events with the deployment environment
            environment=os.getenv("FLASK_ENV", "production"),
        )
        _SENTRY_INITIALIZED = True
        logger.info("Sentry initialized (optional error monitoring)")
        return True
    except ImportError:
        logger.warning("SENTRY_DSN set but sentry_sdk not installed; skipping Sentry")
        return False
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to initialize Sentry: %s", exc)
        return False


def _sentry_before_send(event, hint):
    """Scrub sensitive data from Sentry events before transmission."""
    # Remove request data that might contain cookies, headers with secrets
    if "request" in event and isinstance(event["request"], dict):
        req = event["request"]
        if "headers" in req and isinstance(req["headers"], dict):
            req["headers"] = {
                k: "[redacted]" if k.lower() in {"cookie", "authorization", "x-csrftoken", "x-correlation-id"} else v
                for k, v in req["headers"].items()
            }
        if "data" in req and isinstance(req["data"], dict):
            req["data"] = {
                k: "[redacted]" if k.lower() in {"password", "csrf_token", "mail_password", "secret"} else v
                for k, v in req["data"].items()
            }
    # Remove user data that might contain emails
    if "user" in event and isinstance(event["user"], dict):
        user = event["user"]
        if "email" in user:
            user["email"] = "[redacted]"
    # Truncate exception values
    if "exception" in event and isinstance(event["exception"], dict):
        values = event["exception"].get("values", [])
        for val in values:
            if isinstance(val, dict) and "value" in val:
                val["value"] = _scrub_sensitive(str(val["value"]))[:500]
    return event


def sentry_capture_exception(correlation_id: str = None):
    """Manually capture an exception to Sentry if initialized."""
    if _SENTRY_INITIALIZED:
        try:
            import sentry_sdk  # type: ignore
            with sentry_sdk.push_scope() as scope:
                if correlation_id:
                    scope.set_tag("correlation_id", correlation_id)
                sentry_sdk.capture_exception()
        except Exception:
            pass
