#!/usr/bin/env python3
"""
Regression tests for the admin/customer session-isolation fix.

Root cause: a single shared `auth_version` session key plus `session.clear()`
on every login meant that logging in as one role wiped/clobbered the other
role's authentication state in the same browser (one shared session cookie).
When both roles lived in one session, the shared `auth_version` held only the
last-login's version, so the other role's `_validate_session_auth` compared
against the wrong version -> auth_version mismatch -> session.clear() -> redirect
to login (apparent "random logout" across tabs, during messaging, etc.).

Fix: store per-role auth_version keys (`admin_auth_version`,
`customer_auth_version`), validate each role against its own key, and stop
`session.clear()` from wiping the other role on login.

Run with: DB_TYPE=sqlite .venv/bin/python3 test_admin_session_isolation.py
"""

import sys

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


def is_authenticated_customer(resp):
    return resp.status_code != 302 and '/login' not in resp.headers.get('Location', '')


def bump_auth_version(table, user_id):
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            _translate_query(f"UPDATE {table} SET auth_version = auth_version + 1 WHERE id = ?"),
            (user_id,),
        )
        conn.commit()
    finally:
        conn.close()


def test_admin_login_then_customer_login_stay_authenticated():
    """One browser (one client/cookie jar): admin logs in, then customer logs in.
    Both must remain authenticated — neither login wipes the other role."""
    print("\n=== Test: Admin login then customer login, both stay authenticated ===")

    client = te.setup_test_client()
    te.setup_test_admin()

    # Register + login as customer
    email = te.unique_email("iso")
    te.register_customer(client, email)
    te.login_customer(client, email)
    with client.session_transaction() as sess:
        customer_id = sess.get('customer_id')
    check("Customer logged in (customer_id present)", customer_id is not None)

    # Now login as admin in the SAME client (shared cookie jar = shared browser)
    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
        still_customer = sess.get('customer_id')
    check("Admin logged in (admin_id present)", admin_id is not None)
    check("Customer NOT wiped by admin login", still_customer == customer_id,
          f"customer_id={still_customer}, expected={customer_id}")

    # Both roles authenticated simultaneously
    resp = client.get('/admin/chat', follow_redirects=False)
    check("Admin still authenticated after customer+admin co-login", is_authenticated_admin(resp),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")
    resp = client.get('/customer', follow_redirects=False)
    check("Customer still authenticated after customer+admin co-login", is_authenticated_customer(resp),
          f"status={resp.status_code}")


def test_customer_message_does_not_invalidate_admin():
    """A customer sending a message (customer_request) must not log out the admin
    sharing the same session/cookie jar."""
    print("\n=== Test: Customer message does not invalidate admin ===")

    client = te.setup_test_client()
    te.setup_test_admin()
    email = te.unique_email("msg")
    te.register_customer(client, email)
    te.login_customer(client, email)
    with client.session_transaction() as sess:
        customer_id = sess.get('customer_id')
        csrf_token = sess.get('csrf_token')

    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
    check("Admin logged in", admin_id is not None)

    # Customer sends a chat message (customer-authenticated request)
    resp = client.post('/api/chat/customer/messages', json={
        'body': 'Hello from customer',
        'csrf_token': csrf_token,
    }, follow_redirects=False)
    check("Customer message accepted", resp.status_code == 200 and resp.get_json().get('ok'),
          f"status={resp.status_code}")

    # Admin must still be authenticated afterwards
    resp = client.get('/admin/chat', follow_redirects=False)
    check("Admin still authenticated after customer message", is_authenticated_admin(resp),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


def test_admin_logout_preserves_customer():
    """Explicit admin logout revokes only the admin session; customer stays."""
    print("\n=== Test: Admin logout preserves customer session ===")

    client = te.setup_test_client()
    te.setup_test_admin()
    email = te.unique_email("pres")
    te.register_customer(client, email)
    te.login_customer(client, email)
    with client.session_transaction() as sess:
        customer_id = sess.get('customer_id')
        customer_auth_version = sess.get('customer_auth_version')
    check("Customer logged in", customer_id is not None)

    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/admin/logout', data={'csrf_token': csrf_token}, follow_redirects=False)
    check("Admin logout returns 302", resp.status_code == 302, f"status={resp.status_code}")

    # Admin gone
    resp = client.get('/admin/chat', follow_redirects=False)
    check("Admin redirected to logout after admin logout", resp.status_code == 302 and '/admin/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")

    # Customer preserved (auth_version not clobbered)
    with client.session_transaction() as sess:
        check("customer_id preserved after admin logout", sess.get('customer_id') == customer_id)
        check("customer_auth_version preserved after admin logout",
              sess.get('customer_auth_version') == customer_auth_version)
    resp = client.get('/customer', follow_redirects=False)
    check("Customer still authenticated after admin logout", is_authenticated_customer(resp),
          f"status={resp.status_code}")


def test_genuine_revoked_session_rejected():
    """Bumping the admin's auth_version (logout/password change) rejects the
    stale admin session on the next request."""
    print("\n=== Test: Genuine revoked admin session is rejected ===")

    client = te.setup_test_client()
    te.setup_test_admin()
    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
    check("Admin logged in", admin_id is not None)

    # Simulate logout/password change: bump admin auth_version in DB
    bump_auth_version('dbo.admin_users', admin_id)

    # Next admin request must be rejected
    resp = client.get('/admin/chat', follow_redirects=False)
    check("Revoked admin session redirected to login",
          resp.status_code == 302 and '/admin/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


def test_db_failure_preserves_session():
    """A transient DB failure during auth validation must return 503 and
    preserve the session cookie (not clear it / redirect to login)."""
    print("\n=== Test: Transient DB failure preserves admin session ===")

    from unittest.mock import patch
    from app import fetch_one as real_fetch_one

    client = te.setup_test_client()
    te.setup_test_admin()
    te.login_admin(client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
        auth_version = sess.get('admin_auth_version')
    check("Admin logged in with admin_auth_version", admin_id is not None and auth_version is not None)

    def failing_fetch_one(query, params=None):
        raise Exception("Simulated DB connection error")

    with patch('app.fetch_one', side_effect=failing_fetch_one):
        resp = client.get('/admin/chat', follow_redirects=False)
        check("/admin/chat returns 503 on DB failure (not redirect)",
              resp.status_code == 503,
              f"status={resp.status_code}, location={resp.headers.get('Location')}")

    # Session preserved after DB failure
    with client.session_transaction() as sess:
        check("admin_id preserved after DB failure", sess.get('admin_id') == admin_id)
        check("admin_auth_version preserved after DB failure", sess.get('admin_auth_version') == auth_version)


def run_all_tests():
    print("=" * 60)
    print("ADMIN SESSION ISOLATION REGRESSION TESTS")
    print("=" * 60)

    test_admin_login_then_customer_login_stay_authenticated()
    test_customer_message_does_not_invalidate_admin()
    test_admin_logout_preserves_customer()
    test_genuine_revoked_session_rejected()
    test_db_failure_preserves_session()

    print("\n" + "=" * 60)
    print(f"RESULTS: {passed} PASSED, {failed} FAILED")
    print("=" * 60)
    if failures:
        print("\nFailures:")
        for name, detail in failures:
            print(f"  - {name}: {detail}")
    print("=" * 60)
    return failed == 0


if __name__ == '__main__':
    success = run_all_tests()
    sys.exit(0 if success else 1)
