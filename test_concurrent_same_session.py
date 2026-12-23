#!/usr/bin/env python3
"""
Test concurrent same-session scenario: both admin_id and customer_id in one
session, then one logs out. Verifies the other role's auth_version is preserved.

Run with: DB_TYPE=mariadb .venv/bin/python3 test_concurrent_same_session.py
"""

import sys

sys.path.insert(0, '/home/bankai/Downloads/nisanho')

from app import app, get_db_connection, _translate_query, generate_password_hash
import app as app_module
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


def setup_test_users():
    """Create test admin and customer users in the DB."""
    # Create admin user
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        # Check if test admin exists
        cur.execute(_translate_query("SELECT id FROM dbo.admin_users WHERE email = ?"),
                    ('concurrent_admin@nisanho.com',))
        existing = cur.fetchone()
        if not existing:
            if te.is_using_postgresql():
                cur.execute(
                    "INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at) "
                    "VALUES (%s, %s, %s, TRUE, NOW(), NOW())",
                    ('concurrent_admin@nisanho.com', generate_password_hash('ConcurrentAdminPass123!'), 'Concurrent Admin'),
                )
            else:
                cur.execute(
                    _translate_query("INSERT INTO dbo.admin_users (email, password_hash, full_name, is_active, created_at, updated_at) "
                                     "VALUES (?, ?, ?, 1, NOW(), NOW())"),
                    ('concurrent_admin@nisanho.com', generate_password_hash('ConcurrentAdminPass123!'), 'Concurrent Admin'),
                )
            conn.commit()

        # Get admin id and auth_version
        cur.execute(_translate_query("SELECT id, auth_version FROM dbo.admin_users WHERE email = ?"),
                    ('concurrent_admin@nisanho.com',))
        admin_row = cur.fetchone()
        if admin_row:
            admin_id = admin_row.get('id') if isinstance(admin_row, dict) else admin_row[0]
        # Reset admin auth_version to 0 so @login_required validation passes
        cur.execute(
            _translate_query("UPDATE dbo.admin_users SET auth_version = 0 WHERE email = ?"),
            ('concurrent_admin@nisanho.com',),
        )
        admin_auth_version = 0
        conn.commit()
    finally:
        conn.close()

    # Create customer user
    cust_email = te.unique_email('concurrent')
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(_translate_query("SELECT id, auth_version FROM dbo.customers WHERE LOWER(email) = LOWER(?)"),
                    (cust_email,))
        existing = cur.fetchone()
        if not existing:
            if te.is_using_postgresql():
                cur.execute(
                    "INSERT INTO dbo.customers (email, password_hash, full_name, is_active, created_at, updated_at) "
                    "VALUES (%s, %s, %s, TRUE, NOW(), NOW())",
                    (cust_email, generate_password_hash('ConcurrentCustPass123!'), 'Concurrent Customer'),
                )
            else:
                cur.execute(
                    _translate_query("INSERT INTO dbo.customers (email, password_hash, full_name, is_active, created_at, updated_at) "
                                     "VALUES (?, ?, ?, 1, NOW(), NOW())"),
                    (cust_email, generate_password_hash('ConcurrentCustPass123!'), 'Concurrent Customer'),
                )
            conn.commit()

        cur.execute(_translate_query("SELECT id, auth_version FROM dbo.customers WHERE LOWER(email) = LOWER(?)"),
                    (cust_email,))
        cust_row = cur.fetchone()
        if cust_row:
            customer_id = cust_row.get('id') if isinstance(cust_row, dict) else cust_row[0]
        # Reset customer auth_version to 0 so @login_required validation passes
        cur.execute(
            _translate_query("UPDATE dbo.customers SET auth_version = 0 WHERE LOWER(email) = LOWER(?)"),
            (cust_email,),
        )
        customer_auth_version = 0
        conn.commit()
    finally:
        conn.close()

    return admin_id, admin_auth_version, customer_id, customer_auth_version, cust_email


def test_same_session_concurrent_logout():
    """Both admin and customer in same session; admin logs out; customer auth_version preserved."""
    print("\n=== Test: Same-session concurrent logout (auth_version preserved) ===")

    admin_id, admin_auth_version, customer_id, customer_auth_version, cust_email = setup_test_users()

    client = app.test_client()
    client.testing = True

    # Simulate both admin and customer logged in the same session
    with client.session_transaction() as sess:
        sess['csrf_token'] = 'test_csrf_token_12345'
        sess['admin_id'] = admin_id
        sess['admin_email'] = 'concurrent_admin@nisanho.com'
        sess['customer_id'] = customer_id
        sess['customer_email'] = cust_email
        sess['auth_version'] = customer_auth_version  # shared key (customer logs in last)
        sess['admin_auth_version'] = admin_auth_version
        sess['customer_auth_version'] = customer_auth_version

    # Verify session state before logout
    with client.session_transaction() as sess:
        check("admin_id present before logout", sess.get('admin_id') == admin_id)
        check("customer_id present before logout", sess.get('customer_id') == customer_id)
        check("auth_version present before logout", sess.get('auth_version') == customer_auth_version)

    # Admin logs out (POST /admin/logout with CSRF)
    # Note: @login_required will validate auth_version against DB
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/admin/logout', data={'csrf_token': csrf_token}, follow_redirects=False)
    check("Admin logout returns 302", resp.status_code == 302,
          f"status={resp.status_code}")

    # After admin logout: admin keys removed, customer keys + auth_version PRESERVED
    with client.session_transaction() as sess:
        check("admin_id removed after admin logout", sess.get('admin_id') is None)
        check("admin_email removed after admin logout", sess.get('admin_email') is None)
        check("customer_id preserved after admin logout", sess.get('customer_id') == customer_id)
        check("customer_email preserved after admin logout", sess.get('customer_email') == cust_email)
        check("auth_version PRESERVED after admin logout (my fix)",
              sess.get('auth_version') == customer_auth_version,
              f"auth_version={sess.get('auth_version')}, expected={customer_auth_version}")

    # Customer should still be able to access protected routes
    resp = client.get('/customer', follow_redirects=False)
    check("Customer can access /customer after admin logout", resp.status_code == 200,
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


def test_same_session_customer_logout_preserves_admin():
    """Both in same session; customer logs out; admin auth_version preserved."""
    print("\n=== Test: Same-session customer logout preserves admin ===")

    admin_id, admin_auth_version, customer_id, customer_auth_version, cust_email = setup_test_users()

    client = app.test_client()
    client.testing = True

    with client.session_transaction() as sess:
        sess['csrf_token'] = 'test_csrf_token_12345'
        sess['admin_id'] = admin_id
        sess['admin_email'] = 'concurrent_admin@nisanho.com'
        sess['customer_id'] = customer_id
        sess['customer_email'] = cust_email
        sess['auth_version'] = admin_auth_version
        sess['admin_auth_version'] = admin_auth_version
        sess['customer_auth_version'] = customer_auth_version

    # Customer logs out
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/customer/logout', data={'csrf_token': csrf_token}, follow_redirects=False)
    check("Customer logout returns 302", resp.status_code == 302,
          f"status={resp.status_code}")

    # After customer logout: customer keys removed, admin keys + auth_version PRESERVED
    with client.session_transaction() as sess:
        check("customer_id removed after customer logout", sess.get('customer_id') is None)
        check("customer_email removed after customer logout", sess.get('customer_email') is None)
        check("admin_id preserved after customer logout", sess.get('admin_id') == admin_id)
        check("admin_email preserved after customer logout", sess.get('admin_email') == 'concurrent_admin@nisanho.com')
        check("auth_version PRESERVED after customer logout (my fix)",
              sess.get('auth_version') == admin_auth_version,
              f"auth_version={sess.get('auth_version')}")

    # Admin should still be able to access protected routes
    resp = client.get('/admin', follow_redirects=False)
    check("Admin can access /admin after customer logout", resp.status_code == 200,
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


def test_same_session_admin_logout_no_customer_clears_all():
    """Admin-only session (no customer_id); admin logout clears everything including auth_version."""
    print("\n=== Test: Admin-only logout clears all session ===")

    admin_id, admin_auth_version, _, _, _ = setup_test_users()

    client = app.test_client()
    client.testing = True

    with client.session_transaction() as sess:
        sess['csrf_token'] = 'test_csrf_token_12345'
        sess['admin_id'] = admin_id
        sess['admin_email'] = 'concurrent_admin@nisanho.com'
        sess['auth_version'] = admin_auth_version

    # Admin logs out
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/admin/logout', data={'csrf_token': csrf_token}, follow_redirects=False)
    check("Admin logout returns 302", resp.status_code == 302,
          f"status={resp.status_code}")

    # Everything cleared (session.clear() called because no customer_id)
    with client.session_transaction() as sess:
        check("admin_id removed", sess.get('admin_id') is None)
        check("admin_email removed", sess.get('admin_email') is None)
        check("auth_version removed (session.clear)", sess.get('auth_version') is None)


def test_auth_version_column_and_revocation():
    """auth_version exists on admin_users/customers; bumping invalidates older
    session values and accepts the new value."""
    print("\n=== Test: auth_version column and revocation ===")
    admin_id, admin_version, _, _, _ = setup_test_users()

    check("admin_users has auth_version column",
          app_module._auth_version_column_exists("admin_users"))
    check("customers has auth_version column",
          app_module._auth_version_column_exists("customers"))

    ok_before, avail_before = app_module._validate_session_auth("admin_users", admin_id, admin_version)
    check("session valid before bump", ok_before and avail_before,
          f"ok={ok_before} available={avail_before}")

    app_module._bump_auth_version("admin_users", admin_id)
    ok_after, avail_after = app_module._validate_session_auth("admin_users", admin_id, admin_version)
    check("old session revoked after bump", not ok_after and avail_after,
          f"ok={ok_after} available={avail_after}")

    ok_new, avail_new = app_module._validate_session_auth("admin_users", admin_id, admin_version + 1)
    check("new session accepted after bump", ok_new and avail_new,
          f"ok={ok_new} available={avail_new}")


def run_all_tests():
    print("=" * 60)
    print("CONCURRENT SAME-SESSION LOGOUT TESTS")
    print("=" * 60)

    test_same_session_concurrent_logout()
    test_same_session_customer_logout_preserves_admin()
    test_same_session_admin_logout_no_customer_clears_all()
    test_auth_version_column_and_revocation()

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
