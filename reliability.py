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
