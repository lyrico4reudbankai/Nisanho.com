#!/usr/bin/env python3
"""
TEST B — CUSTOMER IN A SEPARATE BROWSER REGRESSION

Admin session in one independent test client (its own cookie jar);
customer session in a completely separate test client (its own cookie jar).
Customer sends messages repeatedly, triggers admin notifications and
background synchronization. Confirm admin remains authenticated and can
open conversations; confirm customer cannot access admin routes.

Run with: DB_TYPE=sqlite .venv/bin/python3 test_admin_customer_separate_browser.py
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


def test_separate_browser_customer_messages_dont_affect_admin():
    """Separate browser clients: admin + customer. Customer sends messages,
    triggers notifications/background sync. Admin stays authenticated; customer
    cannot reach admin routes."""
    print("\n=== TEST B: Customer in separate browser vs admin ===")

    # Two completely independent clients (separate cookie jars = separate browsers)
    admin_client = te.setup_test_client()
    customer_client = te.setup_test_client()

    te.setup_test_admin()

    # Login admin in browser 1
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with admin_client.session_transaction() as sess:
        admin_id_before = sess.get('admin_id')
        auth_version_before = sess.get('admin_auth_version')
    check("Admin logged in (browser 1)", admin_id_before is not None and auth_version_before is not None)

    # Register + login customer in browser 2 (own cookie jar)
    email = te.unique_email("sepb")
    te.register_customer(customer_client, email)
    te.login_customer(customer_client, email)
    with customer_client.session_transaction() as sess:
        customer_id = sess.get('customer_id')
    check("Customer logged in (browser 2)", customer_id is not None)

    # Customer sends messages repeatedly
    with customer_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    for i in range(5):
        resp = customer_client.post('/api/chat/customer/messages', json={
            'body': f'Customer message #{i+1}',
            'csrf_token': csrf_token,
        }, follow_redirects=False)
        check(f"Customer message #{i+1} accepted",
              resp.status_code == 200 and resp.get_json().get('ok'),
              f"status={resp.status_code}, body={resp.get_data(as_text=True)[:120]}")

    # Admin notification / background sync reads
    for i in range(3):
        resp = admin_client.get('/api/admin/notifications/unread-count', follow_redirects=False)
        check(f"Admin notification read #{i+1} stays authenticated",
              is_authenticated_admin(resp),
              f"status={resp.status_code}, location={resp.headers.get('Location')}")
        resp = admin_client.get('/admin/chat', follow_redirects=False)
        check(f"Admin chat open #{i+1} stays authenticated",
              is_authenticated_admin(resp),
              f"status={resp.status_code}, location={resp.headers.get('Location')}")

    # Customer cannot access admin routes
    resp = customer_client.get('/admin/chat', follow_redirects=False)
    check("Customer redirected away from /admin/chat",
          resp.status_code == 302 and '/admin/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")
    resp = customer_client.get('/admin', follow_redirects=False)
    check("Customer redirected away from /admin",
          resp.status_code == 302 and '/admin/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")

    # Admin session unchanged after all customer activity
    with admin_client.session_transaction() as sess:
        admin_id_after = sess.get('admin_id')
        auth_version_after = sess.get('admin_auth_version')
    check("admin_id unchanged after customer activity", admin_id_after == admin_id_before)
    check("admin_auth_version unchanged after customer activity", auth_version_after == auth_version_before)

    # Admin can still open a conversation (customer's)
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("Admin can open /admin/chat after customer messaging", is_authenticated_admin(resp),
          f"status={resp.status_code}")


def test_admin_auth_version_not_overwritten_by_customer_activity():
    """Admin's admin_auth_version must never be touched by customer requests
    from a separate browser."""
    print("\n=== TEST B: Admin auth_version isolation from customer browser ===")

    admin_client = te.setup_test_client()
    customer_client = te.setup_test_client()

    te.setup_test_admin()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)
    with admin_client.session_transaction() as sess:
        admin_auth_version_before = sess.get('admin_auth_version')
        admin_id_before = sess.get('admin_id')

    email = te.unique_email("iso2")
    te.register_customer(customer_client, email)
    te.login_customer(customer_client, email)
    with customer_client.session_transaction() as sess:
        customer_id = sess.get('customer_id')
    check("Customer logged in separately", customer_id is not None)

    # Hammer customer endpoints
    with customer_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    for _ in range(10):
        customer_client.post('/api/chat/customer/messages', json={
            'body': 'Hammer message',
            'csrf_token': csrf_token,
        }, follow_redirects=False)
        customer_client.get('/customer', follow_redirects=False)
        customer_client.get('/api/customer/notifications/unread-count', follow_redirects=False)

    # Admin session must be completely untouched
    with admin_client.session_transaction() as sess:
        check("admin_id untouched by separate customer browser",
              sess.get('admin_id') == admin_id_before)
        check("admin_auth_version untouched by separate customer browser",
              sess.get('admin_auth_version') == admin_auth_version_before)

    # Admin still fully functional
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("Admin still authenticated after customer hammering", is_authenticated_admin(resp),
          f"status={resp.status_code}")


def run_all_tests():
    print("=" * 60)
    print("TEST B — CUSTOMER IN SEPARATE BROWSER REGRESSION")
    print("=" * 60)
    test_separate_browser_customer_messages_dont_affect_admin()
    test_admin_auth_version_not_overwritten_by_customer_activity()
    print("\n" + "=" * 60)
    print(f"TEST B RESULTS: {passed} PASSED, {failed} FAILED")
    print("=" * 60)
    for name, detail in failures:
        print(f"  - {name}: {detail}")
    print("=" * 60)
    return failed == 0


if __name__ == '__main__':
    sys.exit(0 if run_all_tests() else 1)
