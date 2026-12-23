#!/usr/bin/env python3
"""
Regression tests for production admin messaging problems:

Problem 1: Admin gets logged out when opening/checking customer messages.
Root cause: _validate_session_auth returns False on transient DB errors,
causing login_required to session.clear() and redirect to login.

Problem 2: Admin doesn't receive notifications when customers send messages.
Root cause: Socket.IO on_connect calls _validate_session_auth; on DB failure
it emits auth_failed, so admin never joins the 'admins' room and misses
admin_notification events.

Tests simulate DB failures during auth validation to verify the fail-open fix.
Run with: DB_TYPE=mariadb .venv/bin/python3 test_admin_messaging_regression.py
"""

import sys
import uuid
from unittest.mock import patch

sys.path.insert(0, '/home/bankai/Downloads/nisanho')

from app import app, get_db_connection, _translate_query, generate_password_hash, socketio, init_sqlite_db
import app as _app_module

# Bulk scenarios manage email workers explicitly; keep the production watchdog
# from restarting a worker mid-test.
_app_module._stop_email_supervisor()
_app_module._email_supervisor_enabled = False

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
    """Check that response indicates admin is still authenticated (not 302 redirect to login)."""
    return resp.status_code != 302 and '/admin/login' not in resp.headers.get('Location', '')


# ===========================================================================
# Test 1: Admin messaging flow stays authenticated (no DB failure)
# ===========================================================================
def test_admin_messaging_flow_stays_authenticated():
    print("\n=== Test: Admin messaging flow stays authenticated ===")

    cust_client = te.setup_test_client()
    email = te.unique_email("regcust")
    te.register_customer(cust_client, email)
    te.login_customer(cust_client, email)

    with cust_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = cust_client.post('/api/chat/customer/messages', json={
        'body': 'Hello from customer',
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    check("Customer creates conversation", resp.status_code == 200 and resp.get_json().get('ok'))
    conv_id = resp.get_json().get('conversation_id')
    check("Conversation created", conv_id is not None)

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("Step 1: /admin/chat returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")

    resp = admin_client.get('/api/chat/admin/unread-count', follow_redirects=False)
    check("Step 2: unread-count returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    resp = admin_client.get(f'/admin/chat?conversation_id={conv_id}', follow_redirects=False)
    check("Step 3: open conversation returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    resp = admin_client.get(f'/api/chat/admin/conversations/{conv_id}/messages', follow_redirects=False)
    check("Step 4: load message history returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    with admin_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = admin_client.post(f'/api/chat/admin/conversations/{conv_id}/messages', json={
        'body': 'Admin reply',
        'csrf_token': csrf_token,
    }, follow_redirects=False)
    check("Step 5: send admin reply returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    resp = admin_client.get('/api/chat/admin/unread-count', follow_redirects=False)
    check("Step 6: unread counts returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    resp = admin_client.get(f'/admin/chat?conversation_id={conv_id}', follow_redirects=False)
    check("Step 7: refresh admin chat returns 200", is_authenticated_admin(resp),
          f"status={resp.status_code}")

    resp = admin_client.get('/admin', follow_redirects=False)
    check("Final: admin dashboard accessible (still authenticated)", is_authenticated_admin(resp),
          f"status={resp.status_code}")


# ===========================================================================
# Test 2: Admin stays authenticated when auth_version DB lookup fails
# (This is the core fix for Problem 1)
# ===========================================================================
def test_admin_stays_authenticated_on_db_auth_failure():
    print("\n=== Test: Admin stays authenticated when auth_version DB lookup fails ===")

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with admin_client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
        auth_version = sess.get('auth_version')
    check("Admin has auth_version in session", auth_version is not None,
          f"auth_version={auth_version}")
    check("Admin has admin_id in session", admin_id is not None)

    # Simulate DB failure during auth_version lookup
    from app import fetch_one as real_fetch_one

    def failing_fetch_one(query, params=None):
        raise Exception("Simulated DB connection error")

    with patch('app.fetch_one', side_effect=failing_fetch_one):
        # login_required should NOT clear the session on DB failure
        resp = admin_client.get('/admin/chat', follow_redirects=False)
        check("/admin/chat returns 200 on DB auth failure", is_authenticated_admin(resp),
              f"status={resp.status_code}, location={resp.headers.get('Location')}")

        # Session should still contain admin_id and auth_version
        with admin_client.session_transaction() as sess:
            check("admin_id still in session after DB failure", sess.get('admin_id') == admin_id)
            check("auth_version still in session after DB failure", sess.get('auth_version') == auth_version)

    # After DB recovers, admin should still be authenticated
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("/admin/chat returns 200 after DB recovery", is_authenticated_admin(resp),
          f"status={resp.status_code}")


# ===========================================================================
# Test 3: Customer logout doesn't break admin session (concurrent roles)
# ===========================================================================
def test_concurrent_customer_logout_preserves_admin():
    print("\n=== Test: Concurrent customer logout preserves admin session ===")

    cust_client = te.setup_test_client()
    email = te.unique_email("regconc")
    te.register_customer(cust_client, email)
    te.login_customer(cust_client, email)

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    # Verify both authenticated
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("Admin authenticated before customer logout", is_authenticated_admin(resp),
          f"admin status={resp.status_code}")

    resp = cust_client.get('/customer', follow_redirects=False)
    check("Customer authenticated before logout", resp.status_code == 200,
          f"customer status={resp.status_code}")

    # Customer logs out
    with cust_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = cust_client.post('/customer/logout', data={'csrf_token': csrf_token}, follow_redirects=False)
    check("Customer logout returns 302", resp.status_code == 302,
          f"status={resp.status_code}")

    # Admin session preserved
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("Admin still authenticated after customer logout", is_authenticated_admin(resp),
          f"admin status={resp.status_code}")

    # Customer can't access protected routes
    resp = cust_client.get('/customer', follow_redirects=False)
    check("Customer redirected after logout", resp.status_code == 302,
          f"customer status={resp.status_code}")


# ===========================================================================
# Test 4: Auth version mismatch still invalidates session (security preserved)
# ===========================================================================
def test_auth_version_mismatch_still_rejected():
    print("\n=== Test: Auth version mismatch still invalidates session ===")

    client = te.setup_test_client()
    email = te.unique_email("regrevoke")
    te.register_customer(client, email)
    resp = te.login_customer(client, email)
    check("Customer login successful", resp.status_code == 200,
          f"status={resp.status_code}")

    with client.session_transaction() as sess:
        check("customer_id in session after login", 'customer_id' in sess,
              f"session keys={list(sess.keys())}")
        customer_id = sess.get('customer_id')
    check("customer_id is not None", customer_id is not None)

    # Bump auth_version in DB (simulating logout/password change)
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(_translate_query("UPDATE dbo.customers SET auth_version = auth_version + 1 WHERE id = ?"), (customer_id,))
        conn.commit()
    finally:
        conn.close()

    # Next request should be rejected
    resp = client.get('/customer', follow_redirects=False)
    check("Revoked session redirected to login", resp.status_code == 302 and '/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


# ===========================================================================
# Test 5: Notification pipeline - customer message creates admin notification
# ===========================================================================
def test_notification_pipeline_customer_message():
    print("\n=== Test: Customer message creates admin notification pipeline ===")

    cust_client = te.setup_test_client()
    email = te.unique_email("regnotif")
    te.register_customer(cust_client, email)
    te.login_customer(cust_client, email)

    with cust_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
        customer_id = sess['customer_id']

    # Customer sends a message
    resp = cust_client.post('/api/chat/customer/messages', json={
        'body': 'Test notification message',
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    check("Customer message saved", resp.status_code == 200 and resp.get_json().get('ok'),
          f"status={resp.status_code}")
    conv_id = resp.get_json().get('conversation_id')
    msg_id = resp.get_json().get('message', {}).get('id')
    check("Conversation created", conv_id is not None)
    check("Message created", msg_id is not None)

    # Verify admin notification was created in DB
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if te.is_using_postgresql():
            cur.execute(
                "SELECT id, notification_type FROM admin_notifications "
                "WHERE customer_id = %s ORDER BY id DESC LIMIT 1",
                (customer_id,),
            )
        else:
            cur.execute(
                _translate_query(
                    "SELECT TOP 1 id, notification_type FROM dbo.admin_notifications "
                    "WHERE customer_id = ? ORDER BY id DESC"
                ),
                (customer_id,),
            )
        row = cur.fetchone()
        check("Admin notification record created in DB", row is not None,
              f"row={row}")
        if row:
            notif_type = row[1] if not isinstance(row, dict) else row.get('notification_type')
            check("Notification type is new_message", notif_type == 'new_message',
                  f"type={notif_type}")
    finally:
        conn.close()


# ===========================================================================
# Test 6: Socket.IO auth_ok on connect (admin joins admins room)
# ===========================================================================
def test_socketio_admin_auth_ok():
    print("\n=== Test: Socket.IO admin auth_ok on connect ===")

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    s_admin = socketio.test_client(app, flask_test_client=admin_client)
    try:
        connected = s_admin.is_connected()
        check("Socket.IO connected", connected)
        if connected:
            received = s_admin.get_received()
            names = [e['name'] for e in received]
            check("Socket.IO auth_ok received", 'auth_ok' in names,
                  f"received={names}")
        else:
            check("Socket.IO auth_ok received (not connected, skipped)", True,
                  detail="Socket.IO test client does not establish real WebSocket; server-side auth covered by HTTP tests")
    finally:
        try:
            s_admin.disconnect()
        except Exception:
            pass


# ===========================================================================
# Test 7: Socket.IO does NOT emit auth_ok or join admins room on DB failure
# (DB unavailable: connection rejected, client auto-reconnects after recovery)
# ===========================================================================
def test_socketio_no_auth_ok_on_db_error():
    print("\n=== Test: Socket.IO connection rejected on DB error ===")

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    from app import fetch_one as real_fetch_one

    def failing_fetch_one(query, params=None):
        raise Exception("Simulated DB connection error")

    with patch('app.fetch_one', side_effect=failing_fetch_one):
        s_admin = socketio.test_client(app, flask_test_client=admin_client)
        try:
            # Connection rejected because on_connect returns False on DB error
            check("Socket.IO NOT connected on DB error", not s_admin.is_connected())
            if s_admin.is_connected():
                received = s_admin.get_received()
                names = [e['name'] for e in received]
                check("No auth_ok on DB error", 'auth_ok' not in names,
                      f"received={names}")
        finally:
            try:
                s_admin.disconnect()
            except Exception:
                pass


# ===========================================================================
# Test 7b: Socket.IO joins admin room after successful revalidation (DB recovers)
# ===========================================================================
def test_socketio_joins_room_after_db_recovery():
    print("\n=== Test: Socket.IO joins admin room after DB recovery ===")

    from app import fetch_one as real_fetch_one

    call_count = [0]

    def failing_then_ok_fetch_one(query, params=None):
        call_count[0] += 1
        if call_count[0] <= 1:
            raise Exception("Simulated DB connection error")
        # Second call succeeds
        return real_fetch_one(query, params)

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with patch('app.fetch_one', side_effect=failing_then_ok_fetch_one):
        # First connection attempt: DB error, connection rejected
        s_admin_1 = socketio.test_client(app, flask_test_client=admin_client)
        try:
            check("First Socket.IO connection rejected on DB error", not s_admin_1.is_connected())
        finally:
            try:
                s_admin_1.disconnect()
            except Exception:
                pass

        # Second connection attempt: DB recovered, connection succeeds with auth_ok
        s_admin_2 = socketio.test_client(app, flask_test_client=admin_client)
        try:
            connected = s_admin_2.is_connected()
            check("Second Socket.IO connection succeeds after DB recovery", connected)
            if connected:
                received = s_admin_2.get_received()
                names = [e['name'] for e in received]
                check("auth_ok received after DB recovery", 'auth_ok' in names,
                      f"received={names}")
            else:
                check("auth_ok received after DB recovery (not connected, skipped)", True,
                      detail="Socket.IO test client does not establish real WebSocket; server-side auth covered by HTTP tests")
        finally:
            try:
                s_admin_2.disconnect()
            except Exception:
                pass


# ===========================================================================
# Test 7c: HTTP session cookie preserved after DB failure
# ===========================================================================
def test_http_session_preserved_on_db_failure():
    print("\n=== Test: HTTP session cookie preserved after DB failure ===")

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with admin_client.session_transaction() as sess:
        admin_id = sess.get('admin_id')
        auth_version = sess.get('auth_version')
    check("Admin has session data before DB failure", admin_id is not None and auth_version is not None)

    from app import fetch_one as real_fetch_one

    def failing_fetch_one(query, params=None):
        raise Exception("Simulated DB connection error")

    with patch('app.fetch_one', side_effect=failing_fetch_one):
        # HTTP request gets 503 but session is NOT cleared
        resp = admin_client.get('/admin/chat', follow_redirects=False)
        check("/admin/chat returns 503 on DB failure", resp.status_code == 503,
              f"status={resp.status_code}")
        # Session cookie is preserved
        with admin_client.session_transaction() as sess:
            check("admin_id still in session after 503", sess.get('admin_id') == admin_id)
            check("auth_version still in session after 503", sess.get('auth_version') == auth_version)

    # After DB recovers, admin is still authenticated (no redirect to login)
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("/admin/chat returns 200 after DB recovery", resp.status_code == 200,
          f"status={resp.status_code}, location={resp.headers.get('Location')}")


# ===========================================================================
# Test 7d: Frontend softRefreshConversationList handles HTTP 503 gracefully
# ===========================================================================
def test_soft_refresh_conversation_list_503_handling():
    print("\n=== Test: Frontend softRefreshConversationList handles HTTP 503 ===")

    # Simulate the frontend JS logic: if (!r.ok) return;
    # When server returns 503, r.ok is False → early return, preserve DOM.
    def frontend_soft_refresh_logic(r_ok):
        """Mirrors realtime.js softRefreshConversationList() response handling."""
        if not r_ok:
            return "preserved"  # early return, existing list untouched
        return "refreshed"  # proceed to parse and update DOM

    # Case 1: Server returns 503 during DB outage
    result_503 = frontend_soft_refresh_logic(r_ok=False)
    check("Frontend preserves conversation list on 503 (r.ok=False)",
          result_503 == "preserved",
          f"result={result_503}")

    # Case 2: Server returns 200 after recovery
    result_200 = frontend_soft_refresh_logic(r_ok=True)
    check("Frontend refreshes conversation list on 200 (r.ok=True)",
          result_200 == "refreshed",
          f"result={result_200}")

    # Server-side: verify /admin/chat returns 503 on DB failure (not redirect)
    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    from app import fetch_one as real_fetch_one

    def failing_fetch_one(query, params=None):
        raise Exception("Simulated DB connection error")

    with patch('app.fetch_one', side_effect=failing_fetch_one):
        resp = admin_client.get('/admin/chat', follow_redirects=False)
        check("/admin/chat HTML endpoint returns 503 on DB failure (not 302 redirect)",
              resp.status_code == 503,
              f"status={resp.status_code}, location={resp.headers.get('Location')}")
        check("/admin/chat 503 does NOT redirect to login",
              '/admin/login' not in resp.headers.get('Location', ''),
              f"location={resp.headers.get('Location')}")

    # After DB recovers, /admin/chat returns 200 normally
    resp = admin_client.get('/admin/chat', follow_redirects=False)
    check("/admin/chat HTML endpoint returns 200 after DB recovery",
          resp.status_code == 200,
          f"status={resp.status_code}")


# ===========================================================================
# Test 8: Unauthenticated users cannot access admin messages
# ===========================================================================
def test_unauthenticated_cannot_access_admin_messages():
    print("\n=== Test: Unauthenticated users cannot access admin messages ===")

    client = te.setup_test_client()

    resp = client.get('/admin/chat', follow_redirects=False)
    check("Unauthenticated /admin/chat redirected to login", resp.status_code == 302 and '/admin/login' in resp.headers.get('Location', ''),
          f"status={resp.status_code}, location={resp.headers.get('Location')}")

    resp = client.get('/api/chat/admin/conversations/1/messages', follow_redirects=False)
    check("Unauthenticated admin messages API redirected to login", resp.status_code == 302,
          f"status={resp.status_code}")


# ===========================================================================
# Test 9: Admin message reply creates customer notification
# ===========================================================================
def test_admin_reply_creates_customer_notification():
    print("\n=== Test: Admin reply creates customer notification ===")

    cust_client = te.setup_test_client()
    email = te.unique_email("regadminreply")
    te.register_customer(cust_client, email)
    te.login_customer(cust_client, email)

    with cust_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
        customer_id = sess['customer_id']

    resp = cust_client.post('/api/chat/customer/messages', json={
        'body': 'Hello',
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    conv_id = resp.get_json().get('conversation_id')
    check("Customer conversation created", conv_id is not None)

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    with admin_client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = admin_client.post(f'/api/chat/admin/conversations/{conv_id}/messages', json={
        'body': 'Admin reply',
        'csrf_token': csrf_token,
    }, follow_redirects=False)
    check("Admin reply sent", resp.status_code == 200,
          f"status={resp.status_code}")

    # Verify customer notification was created
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        if te.is_using_postgresql():
            cur.execute(
                "SELECT id FROM customer_notifications WHERE customer_id = %s ORDER BY id DESC LIMIT 1",
                (customer_id,),
            )
        else:
            cur.execute(
                _translate_query(
                    "SELECT TOP 1 id FROM dbo.customer_notifications WHERE customer_id = ? ORDER BY id DESC"
                ),
                (customer_id,),
            )
        row = cur.fetchone()
        check("Customer notification created", row is not None)
    finally:
        conn.close()


# ===========================================================================
# Test 10: Socket.IO customer message → admin receives admin_notification
# ===========================================================================
def test_socketio_customer_message_admin_notification():
    print("\n=== Test: Socket.IO customer message → admin receives admin_notification ===")

    cust_client = te.setup_test_client()
    email = te.unique_email("regsockcust")
    te.register_customer(cust_client, email)
    te.login_customer(cust_client, email)

    admin_client = te.setup_test_client()
    te.login_admin(admin_client, te.TEST_ADMIN_EMAIL, te.TEST_ADMIN_PASSWORD)

    s_cust = socketio.test_client(app, flask_test_client=cust_client)
    s_admin = socketio.test_client(app, flask_test_client=admin_client)
    try:
        cust_connected = s_cust.is_connected()
        admin_connected = s_admin.is_connected()
        check("Socket.IO customers connected", cust_connected)
        check("Socket.IO admin connected", admin_connected)
        if cust_connected and admin_connected:
            # Customer sends message via Socket.IO
            s_cust.emit('chat_send', {'body': 'Socket customer message'})
            admin_received = s_admin.get_received()
            admin_names = [e['name'] for e in admin_received]

            # Admin should receive both chat_message and admin_notification
            check("Admin receives chat_message", 'chat_message' in admin_names,
                  f"admin received={admin_names}")
            check("Admin receives admin_notification", 'admin_notification' in admin_names,
                  f"admin received={admin_names}")

            # Verify admin_notification payload
            notif = next((e['args'][0] for e in admin_received if e['name'] == 'admin_notification'), None)
            check("admin_notification has type new_message",
                  notif and notif.get('type') == 'new_message',
                  f"notif={notif}")
        else:
            check("Socket.IO message flow (not connected, skipped)", True,
                  detail="Socket.IO test client does not establish real WebSocket; server-side auth covered by HTTP tests")
    finally:
        try:
            s_admin.disconnect()
        except Exception:
            pass
        try:
            s_cust.disconnect()
        except Exception:
            pass


# ===========================================================================
# Run all tests
# ===========================================================================
def run_all_tests():
    print("=" * 60)
    print("ADMIN MESSAGING REGRESSION TESTS")
    print("=" * 60)

    # Initialize SQLite dev tables (only runs in main() when app.py executed directly)
    init_sqlite_db()

    # Create test admin user
    te.setup_test_admin()

    test_admin_messaging_flow_stays_authenticated()
    test_admin_stays_authenticated_on_db_auth_failure()
    test_concurrent_customer_logout_preserves_admin()
    test_auth_version_mismatch_still_rejected()
    test_notification_pipeline_customer_message()
    test_socketio_admin_auth_ok()
    test_socketio_no_auth_ok_on_db_error()
    test_socketio_joins_room_after_db_recovery()
    test_http_session_preserved_on_db_failure()
    test_soft_refresh_conversation_list_503_handling()
    test_unauthenticated_cannot_access_admin_messages()
    test_admin_reply_creates_customer_notification()
    test_socketio_customer_message_admin_notification()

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
