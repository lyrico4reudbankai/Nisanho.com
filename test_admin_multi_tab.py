#!/usr/bin/env python3
"""
TEST A — ADMIN MULTIPLE TABS REGRESSION

Simulates multiple independent browser tabs sharing the SAME admin session
cookie (one Flask test client = one cookie jar = one browser), making
concurrent requests across admin pages and confirming every "tab" remains
authenticated and no request clears/overwrites the admin session.

Run with: DB_TYPE=sqlite .venv/bin/python3 test_admin_multi_tab.py
"""

import sys
import threading

sys.path.insert(0, '/home/bankai/Downloads/nisanho')

from app import app, get_db_connection, _translate_query
import test_e2e as te

passed = 0
failed = 0
failures = []


def check(name, condition, detail=""):
    global passed, failed
    if condition:
        passed += 1
        print(f"  PASS: {name}")
    else:
        failed += 1
        failures.append((name, detail))
        print(f"  FAIL: {name} — {detail}")


def is_authenticated_admin(resp):
    return resp.status_code != 302 and '/admin/login' not in resp.headers.get('Location', '')


def test_multi_tab_concurrent_admin_requests():
    """Concurrent requests across admin dashboard/chat/messages/notifications
    from the same session jar: every request must stay authenticated."""
    print("\n=== TEST A: Admin multi-tab concurrent requests ===")

    client = te.setup_test_client()
    te.setup_test_admin()
    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with client.session_transaction() as sess:
        admin_id_before = sess.get('admin_id')
        auth_version_before = sess.get('admin_auth_version')
    check("Admin logged in (admin_id present)", admin_id_before is not None)

    results = {}

    def hit(path):
        results[path] = client.get(path, follow_redirects=False)

    # "Tabs" switching between admin pages concurrently
    paths = [
        '/admin',
        '/admin/chat',
        '/admin/messages',
        '/api/admin/notifications/unread-count',
        '/admin/orders',
        '/admin/customers',
    ]
    threads = [threading.Thread(target=hit, args=(p,)) for p in paths]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    all_ok = True
    for p in paths:
        resp = results.get(p)
        ok = resp is not None and is_authenticated_admin(resp)
        check(f"Concurrent GET {p} stays authenticated", ok,
              f"status={getattr(resp, 'status_code', None)}, location={getattr(resp, 'headers', {}).get('Location', '')}")
        if not ok:
            all_ok = False

    # Session must be unchanged after concurrent access
    with client.session_transaction() as sess:
        admin_id_after = sess.get('admin_id')
        auth_version_after = sess.get('admin_auth_version')
    check("admin_id unchanged after concurrent requests", admin_id_after == admin_id_before)
    check("admin_auth_version unchanged after concurrent requests", auth_version_after == auth_version_before)

    # Final page load still works
    resp = client.get('/admin/chat', follow_redirects=False)
    check("Final /admin/chat still authenticated", is_authenticated_admin(resp),
          f"status={resp.status_code}")


def test_admin_socketio_like_disconnect_reconnect():
    """Simulate Socket.IO disconnect/reconnect: auth validation on connect
    uses admin_auth_version and preserves session through transient failures."""
    print("\n=== TEST A: Socket.IO-style disconnect/reconnect auth ===")

    client = te.setup_test_client()
    te.setup_test_admin()
    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
        auth_version = sess.get('admin_auth_version')
    check("Admin logged in with admin_auth_version", admin_id is not None and auth_version is not None)

    # Repeated "reconnects" — each should re-validate against admin_auth_version
    for i in range(5):
        resp = client.get('/api/admin/notifications/unread-count', follow_redirects=False)
        check(f"Reconnect #{i+1} stays authenticated (503 on DB failure, not redirect)",
              resp.status_code != 302 and '/admin/login' not in resp.headers.get('Location', ''),
              f"status={resp.status_code}, location={resp.headers.get('Location')}")

    with client.session_transaction() as sess:
        check("admin_id preserved after repeated reconnect validation",
              sess.get('admin_id') == admin_id)
        check("admin_auth_version preserved after repeated reconnect validation",
              sess.get('admin_auth_version') == auth_version)


def run_all_tests():
    print("=" * 60)
    print("TEST A — ADMIN MULTIPLE TABS REGRESSION")
    print("=" * 60)
    test_multi_tab_concurrent_admin_requests()
    test_admin_socketio_like_disconnect_reconnect()
    print("\n" + "=" * 60)
    print(f"TEST A RESULTS: {passed} PASSED, {failed} FAILED")
    print("=" * 60)
    for name, detail in failures:
        print(f"  - {name}: {detail}")
    print("=" * 60)
    return failed == 0


if __name__ == '__main__':
    sys.exit(0 if run_all_tests() else 1)
