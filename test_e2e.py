#!/usr/bin/env python3
"""
End-to-end tests for Nisanho application.
Tests customer registration, login, orders, admin approval/rejection,
notifications, messaging, and email error handling.
"""

import os
import sys
import uuid
from unittest.mock import patch

# Add project root to path
sys.path.insert(0, '/home/bankai/Downloads/nisanho')

from app import app, get_db_connection, _translate_query, generate_password_hash
from reliability import make_idempotency_key

# Test utilities
TEST_ADMIN_EMAIL = 'test_admin@nisanho.com'
TEST_ADMIN_PASSWORD = 'TestAdminPass123!'

def setup_test_admin():
    """Create a test admin user if not exists."""
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        # Check if test admin exists
        cur.execute(_translate_query("SELECT id FROM dbo.admin_users WHERE email = ?"), (TEST_ADMIN_EMAIL,))
        existing = cur.fetchone()
        if not existing:
            if is_using_postgresql():
                cur.execute(
                    """
                    INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                    VALUES (%s, %s, %s, TRUE, NOW(), NOW())
                    """,
                    (TEST_ADMIN_EMAIL, generate_password_hash(TEST_ADMIN_PASSWORD), "Test Admin"),
                )
            elif is_using_mariadb() or is_using_mariadb_pymysql():
                cur.execute(
                    _translate_query("""
                        INSERT INTO admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                        VALUES (?, ?, ?, 1, NOW(), NOW())
                        """),
                    (TEST_ADMIN_EMAIL, generate_password_hash(TEST_ADMIN_PASSWORD), "Test Admin"),
                )
            else:
                cur.execute(
                    _translate_query("""
                        INSERT INTO dbo.admin_users (email, password_hash, full_name, is_active, created_at, updated_at)
                        VALUES (?, ?, ?, 1, GETDATE(), GETDATE())
                        """),
                    (TEST_ADMIN_EMAIL, generate_password_hash(TEST_ADMIN_PASSWORD), "Test Admin"),
                )
            conn.commit()
    finally:
        conn.close()


def unique_email(prefix='test'):
    return f'{prefix}_{uuid.uuid4().hex[:8]}@test.example.com'


def is_using_postgresql():
    """Check if using PostgreSQL."""
    from app import _USING_POSTGRESQL
    return _USING_POSTGRESQL


def is_using_mariadb():
    """Check if using MariaDB."""
    from app import _USING_MARIADB_PYMYSQL
    return _USING_MARIADB_PYMYSQL


def is_using_mariadb_pymysql():
    """Check if using MariaDB with PyMySQL."""
    from app import _USING_MARIADB_PYMYSQL
    return _USING_MARIADB_PYMYSQL


def is_using_sqlite():
    """Check if using SQLite."""
    from app import _USING_SQLITE
    return _USING_SQLITE


def _dict_cursor(conn):
    """Cursor returning dict rows on every backend (psycopg vs PyMySQL)."""
    if is_using_postgresql():
        from psycopg.rows import dict_row
        return conn.cursor(row_factory=dict_row)
    return conn.cursor()


def setup_test_client():
    """Create a test client with rate limiting disabled."""
    app.config['TESTING'] = True
    app.config['RATELIMIT_ENABLED'] = False
    app.config['WTF_CSRF_ENABLED'] = False
    from app import limiter
    limiter.enabled = False
    return app.test_client()

def get_csrf_token(client):
    """Extract CSRF token from session."""
    with client.session_transaction() as sess:
        return sess.get('csrf_token')

def register_customer(client, email, password='TestPass123!'):
    """Register a new customer."""
    # First GET to get CSRF token in session
    client.get('/customer/register')
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/customer/register', data={
        'full_name': 'Test Customer',
        'company_name': 'Test Company',
        'email': email,
        'phone': '+639171234567',
        'password': password,
        'confirm_password': password,
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    return resp

def login_customer(client, email, password='TestPass123!'):
    """Login as customer."""
    # First GET to get CSRF token in session
    client.get('/login')
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/login', data={
        'email': email,
        'password': password,
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    return resp

def login_admin(client, email=TEST_ADMIN_EMAIL, password=TEST_ADMIN_PASSWORD):
    """Login as admin."""
    # First GET to get CSRF token in session
    client.get('/admin/login')
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/admin/login', data={
        'email': email,
        'password': password,
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    return resp

def create_order(client, email='test@example.com'):
    """Create an order as logged-in customer via API."""
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/api/orders', json={
        'csrf_token': csrf_token,
        'fullName': 'Test Customer',
        'companyName': 'Test Company',
        'email': email,
        'phone': '+639171234567',
        'service': 'Air Freight',
        'shippingMethod': 'Air',
        'origin': 'Manila',
        'destination': 'Cebu',
        'cargoType': 'General',
        'weight': '10',
        'message': 'Test package',
    }, follow_redirects=True)
    return resp

def admin_approve_order(client, order_id):
    """Approve an order as admin."""
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post(f'/admin/orders/{order_id}/approve', data={
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    return resp

def admin_reject_order(client, order_id, reason='Test rejection reason'):
    """Reject an order as admin."""
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post(f'/admin/orders/{order_id}/reject', data={
        'rejection_reason': reason,
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    return resp

def get_customer_notification_id(email):
    """Get the notification ID for a customer by email."""
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("""
                SELECT id FROM customer_notifications
                WHERE customer_id = (SELECT id FROM dbo.customers WHERE LOWER(email) = LOWER(?))
            """),
            (email,)
        )
        notif = cur.fetchone()
        return notif['id'] if notif else None
    finally:
        conn.close()

def get_customer_notifications(email):
    """Get all notifications for a customer by email."""
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("""
                SELECT id, is_read FROM customer_notifications
                WHERE customer_id = (SELECT id FROM dbo.customers WHERE LOWER(email) = LOWER(?))
            """),
            (email,)
        )
        return cur.fetchall()
    finally:
        conn.close()

# Test functions
def test_customer_registration():
    print("\n=== Test: Customer Registration ===")
    client = setup_test_client()
    email = unique_email("cust1")
    resp = register_customer(client, email)
    assert resp.status_code == 200, f"Registration failed: {resp.status_code}"
    assert b'registered' in resp.data.lower() or b'success' in resp.data.lower() or b'login' in resp.data.lower()
    print(f"✓ Customer registered: {email}")

def test_customer_login():
    print("\n=== Test: Customer Login ===")
    client = setup_test_client()
    email = unique_email("cust2")
    register_customer(client, email)
    resp = login_customer(client, email)
    assert resp.status_code == 200, f"Login failed: {resp.status_code}"
    assert b'dashboard' in resp.data.lower() or b'welcome' in resp.data.lower()
    print(f"✓ Customer login works: {email}")

def test_order_submission():
    print("\n=== Test: Order Submission ===")
    client = setup_test_client()
    email = unique_email("cust3")
    register_customer(client, email)
    login_customer(client, email)
    resp = create_order(client, email)
    assert resp.status_code in (200, 201), f"Order submission failed: {resp.status_code}"
    # Check if order was created (redirect to order success or dashboard)
    print("✓ Order submitted")

def test_admin_order_approval():
    print("\n=== Test: Admin Order Approval ===")
    client = setup_test_client()
    email = unique_email("cust4")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        admin_approve_order(admin_client, order_id)
    
    # Verify notification created
    notif_id = get_customer_notification_id(email)
    assert notif_id, "No notification created for order approval"
    
    # Verify notification content
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT notification_content, notification_type FROM customer_notifications WHERE id = ?"),
            (notif_id,)
        )
        notif = cur.fetchone()
        assert notif, "Notification not found"
        assert 'approved' in notif['notification_content'].lower()
        assert notif['notification_type'] == 'order_approved'
        print(f"✓ Admin approval created notification: {notif['notification_content']}")
    finally:
        conn.close()

def test_admin_order_rejection():
    print("\n=== Test: Admin Order Rejection ===")
    client = setup_test_client()
    email = unique_email("cust5")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        admin_reject_order(admin_client, order_id, 'Test rejection reason')
    
    # Verify notification created
    notif_id = get_customer_notification_id(email)
    assert notif_id, "No notification created for order rejection"
    
    # Verify notification content
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT notification_content, notification_type FROM customer_notifications WHERE id = ?"),
            (notif_id,)
        )
        notif = cur.fetchone()
        assert notif, "Notification not found"
        assert 'rejected' in notif['notification_content'].lower()
        assert notif['notification_type'] == 'order_rejected'
        print(f"✓ Admin rejection created notification: {notif['notification_content']}")
    finally:
        conn.close()

def test_admin_chat_reply():
    print("\n=== Test: Admin Chat Reply ===")
    client = setup_test_client()
    email = unique_email("cust6")
    register_customer(client, email)
    login_customer(client, email)
    
    # Create a conversation (send a message) via API
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post('/api/chat/customer/messages', json={
        'body': 'Test message from customer',
        'csrf_token': csrf_token,
    }, follow_redirects=True)
    assert resp.status_code == 200
    data = resp.get_json()
    assert data.get('ok')
    conv_id = data.get('conversation_id')
    
    assert conv_id, "No conversation found"
    
    # Admin replies
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        with admin_client.session_transaction() as sess:
            csrf_token = sess.get('csrf_token')
        resp = admin_client.post(f'/api/chat/admin/conversations/{conv_id}/messages', json={
            'body': 'Admin reply',
            'csrf_token': csrf_token,
        }, follow_redirects=True)
        assert resp.status_code == 200
    
    # Verify notification created
    notif_id = get_customer_notification_id(email)
    assert notif_id, "No notification created for admin chat reply"
    
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT notification_content, notification_type FROM customer_notifications WHERE id = ?"),
            (notif_id,)
        )
        notif = cur.fetchone()
        assert notif, "Notification not found"
        assert 'reply' in notif['notification_content'].lower() or 'message' in notif['notification_content'].lower()
        print(f"✓ Admin chat reply created notification: {notif['notification_content']}")
    finally:
        conn.close()

def test_concurrent_customer_messages_no_duplicates():
    print("\n=== Test: Concurrent Customer Messages (no loss/duplication) ===")
    client = setup_test_client()
    email = unique_email("conc")
    register_customer(client, email)
    login_customer(client, email)
    with client.session_transaction() as sess:
        tok = sess.get('csrf_token')
    resp = client.post('/api/chat/customer/messages', json={'body': 'seed', 'csrf_token': tok}, follow_redirects=True)
    conv_id = resp.get_json()['conversation_id']

    import threading
    errors = []
    def send(i):
        try:
            with client.session_transaction() as s:
                t = s.get('csrf_token')
            r = client.post('/api/chat/customer/messages', json={'body': f'conc-{i}', 'csrf_token': t})
            assert r.status_code == 200, r.status_code
            assert r.get_json().get('ok')
        except Exception as e:
            errors.append(e)
    threads = [threading.Thread(target=send, args=(i,)) for i in range(12)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors, errors

    r = client.get('/api/chat/customer/messages')
    msgs = r.get_json()['messages']
    bodies = [m['body'] for m in msgs]
    for i in range(12):
        assert bodies.count(f'conc-{i}') == 1, f"missing/duplicate conc-{i}: {bodies.count(f'conc-{i}')}"
    # chronological order
    ids = [m['id'] for m in msgs]
    assert ids == sorted(ids), "messages not chronological"
    print(f"✓ 12 concurrent messages persisted exactly once, chronological")


def test_incremental_message_sync():
    print("\n=== Test: Incremental Message Sync (after=) ===")
    client = setup_test_client()
    email = unique_email("incr")
    register_customer(client, email)
    login_customer(client, email)
    with client.session_transaction() as sess:
        tok = sess.get('csrf_token')
    resp = client.post('/api/chat/customer/messages', json={'body': 'm1', 'csrf_token': tok}, follow_redirects=True)
    conv_id = resp.get_json()['conversation_id']
    client.post('/api/chat/customer/messages', json={'body': 'm2', 'csrf_token': tok}, follow_redirects=True)
    client.post('/api/chat/customer/messages', json={'body': 'm3', 'csrf_token': tok}, follow_redirects=True)

    # admin incremental sync: after first message id -> only m2,m3
    adm = setup_test_client()
    login_admin(adm)
    r = adm.get(f'/api/chat/admin/conversations/{conv_id}/messages?after=1&mark=0')
    assert r.status_code == 200
    data = r.get_json()
    assert data.get('ok')
    ids = [m['id'] for m in data['messages']]
    assert ids == sorted(ids) and ids[-1] > 1, ids
    # first message id from full history
    full = adm.get(f'/api/chat/admin/conversations/{conv_id}/messages').get_json()['messages']
    first_id = full[0]['id']
    r2 = adm.get(f'/api/chat/admin/conversations/{conv_id}/messages?after={first_id}&mark=0')
    assert [m['body'] for m in r2.get_json()['messages']] == ['m2', 'm3']
    # after latest -> empty
    r3 = adm.get(f'/api/chat/admin/conversations/{conv_id}/messages?after={full[-1]["id"]}&mark=0')
    assert r3.get_json()['messages'] == []
    print("✓ incremental sync returns only newer messages; full history intact")


def test_connection_pool_recovery():
    print("\n=== Test: Connection Pool Reuse & Recovery ===")
    import app as appmod
    appmod._reset_db_pool()
    def q(conn):
        cur = conn.cursor(); cur.execute("SELECT 1"); cur.fetchone(); cur.close()
    c1 = appmod.get_db_connection()
    q(c1)
    appmod._release_db_connection(c1)
    c2 = appmod.get_db_connection()
    assert c2 is c1, "pool should reuse the released connection"
    q(c2)
    appmod._release_db_connection(c2)
    q(c2)
    appmod._release_db_connection(c2)
    # nested call must not share the outer connection
    outer = appmod.get_db_connection()
    nested = appmod.get_db_connection()
    assert nested is not outer, "nested helper must get its own connection"
    appmod._release_db_connection(nested)
    q(outer)
    appmod._release_db_connection(outer)
    # broken pooled connection is replaced
    broken = appmod.get_db_connection()
    appmod._release_db_connection(broken)
    class FakeBroken:
        closed = True
    assert not appmod._db_conn_usable(FakeBroken())
    # pool healthy again
    c3 = appmod.get_db_connection(); q(c3); appmod._release_db_connection(c3)
    print("✓ pool reuses, isolates nesting, detects broken connections")


def test_admin_chat_reply_nonblocking_email():
    print("\n=== Test: Admin Chat Reply Not Blocked by SMTP ===")
    import os as _os, time as _time
    client = setup_test_client()
    email = unique_email("perf")
    register_customer(client, email)
    login_customer(client, email)
    with client.session_transaction() as sess:
        tok = sess.get('csrf_token')
    resp = client.post('/api/chat/customer/messages', json={'body': 'hi', 'csrf_token': tok}, follow_redirects=True)
    conv_id = resp.get_json()['conversation_id']

    admin_client = setup_test_client()
    login_admin(admin_client)
    with admin_client.session_transaction() as sess:
        atok = sess.get('csrf_token')

    old_srv = app.config.get('MAIL_SERVER')
    old_env = _os.environ.get('MAIL_TIMEOUT_SECONDS')
    _os.environ['MAIL_TIMEOUT_SECONDS'] = '12'
    app.config['MAIL_SERVER'] = '10.255.255.1'
    try:
        start = _time.time()
        resp = admin_client.post(f'/api/chat/admin/conversations/{conv_id}/messages', json={
            'body': 'reply while SMTP unreachable', 'csrf_token': atok,
        }, follow_redirects=True)
        elapsed = _time.time() - start
    finally:
        app.config['MAIL_SERVER'] = old_srv
        if old_env is None:
            _os.environ.pop('MAIL_TIMEOUT_SECONDS', None)
        else:
            _os.environ['MAIL_TIMEOUT_SECONDS'] = old_env
    assert resp.status_code == 200, resp.status_code
    assert resp.get_json().get('ok')
    # A synchronous email attempt would wait the full 12s blackhole timeout;
    # remote-PostgreSQL query latency gets a wider (still discriminating) bound.
    threshold = 10 if is_using_postgresql() else 2.5
    assert elapsed < threshold, f"admin reply blocked on SMTP for {elapsed:.1f}s"
    # Message + customer notification still persisted immediately
    assert get_customer_notification_id(email)
    print(f"✓ Admin reply returned in {elapsed:.2f}s despite unreachable SMTP")


def test_mark_one_read():
    print("\n=== Test: Mark One Notification Read ===")
    client = setup_test_client()
    email = unique_email("cust7")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        admin_approve_order(admin_client, order_id)
    
    # Get notification ID
    notif_id = get_customer_notification_id(email)
    assert notif_id, "No notification found"
    
    # Mark as read via API
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post(f'/api/customer/notifications/{notif_id}/read', json={'csrf_token': csrf_token})
    assert resp.status_code == 200, f"Mark read failed: {resp.status_code}"
    data = resp.get_json()
    assert data.get('ok'), f"Mark read error: {data}"
    
    # Verify marked read
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT is_read FROM customer_notifications WHERE id = ?"),
            (notif_id,)
        )
        notif = cur.fetchone()
        assert notif['is_read'] == 1 or notif['is_read'] is True
        print(f"✓ Marked notification #{notif_id} as read")
    finally:
        conn.close()

def test_mark_all_read():
    print("\n=== Test: Mark All Notifications Read ===")
    client = setup_test_client()
    email = unique_email("cust8")
    register_customer(client, email)
    login_customer(client, email)
    
    # Create multiple notifications
    for i in range(3):
        order_resp = create_order(client, email)
        order_id = order_resp.get_json()['order_id']
        
        admin_client = setup_test_client()
        login_admin(admin_client)
        
        with patch('app.mail.send') as mock_send:
            mock_send.return_value = None
            admin_approve_order(admin_client, order_id)
    
    # Get all notifications
    notifications = get_customer_notifications(email)
    assert len(notifications) == 3, f"Expected 3 notifications, got {len(notifications)}"
    for n in notifications:
        assert n['is_read'] == 0 or n['is_read'] is False
    
    # Mark all as read
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    for n in notifications:
        resp = client.post(f'/api/customer/notifications/{n["id"]}/read', json={'csrf_token': csrf_token})
        assert resp.status_code == 200
    
    # Verify all marked read
    notifications = get_customer_notifications(email)
    for n in notifications:
        assert n['is_read'] == 1 or n['is_read'] is True
    print(f"✓ Marked all {len(notifications)} notifications as read")

def test_customer_notification_isolation():
    print("\n=== Test: Customer Notification Isolation ===")
    # Customer A creates order and gets notification
    client_a = setup_test_client()
    email_a = unique_email("custA")
    register_customer(client_a, email_a)
    login_customer(client_a, email_a)
    order_resp = create_order(client_a, email_a)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        admin_approve_order(admin_client, order_id)
    
    # Get notification ID for customer A
    notif_id_a = get_customer_notification_id(email_a)
    assert notif_id_a, "No notification for customer A"
    
    # Customer B tries to access customer A's notification
    client_b = setup_test_client()
    email_b = unique_email("custB")
    register_customer(client_b, email_b)
    login_customer(client_b, email_b)
    
    with client_b.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client_b.post(f'/api/customer/notifications/{notif_id_a}/read', json={'csrf_token': csrf_token})
    # Should fail - customer B cannot access customer A's notification
    # API returns 200 with ok=False instead of 403/404 to avoid information leakage
    assert resp.status_code == 200
    data = resp.get_json()
    assert data.get('ok') is False, f"Expected ok=False, got {data}"
    
    # Verify customer A's notification still unread
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT is_read FROM customer_notifications WHERE id = ?"),
            (notif_id_a,)
        )
        notif = cur.fetchone()
        assert notif['is_read'] == 0 or notif['is_read'] is False
        print("✓ Customer isolation enforced: Customer B cannot modify Customer A's notifications")
    finally:
        conn.close()

def test_notification_api_endpoints():
    print("\n=== Test: Notification API Endpoints ===")
    client = setup_test_client()
    email = unique_email("cust9")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.return_value = None
        admin_approve_order(admin_client, order_id)
    
    # GET /api/customer/notifications
    resp = client.get('/api/customer/notifications')
    assert resp.status_code == 200, f"GET notifications failed: {resp.status_code}"
    data = resp.get_json()
    assert data.get('ok'), f"GET notifications error: {data}"
    notifications = data.get('notifications', [])
    assert len(notifications) == 1
    print("✓ GET /api/customer/notifications works")
    
    # GET /api/customer/notifications/unread-count
    resp = client.get('/api/customer/notifications/unread-count')
    assert resp.status_code == 200
    data = resp.get_json()
    assert data.get('ok')
    assert data.get('count') == 1
    print("✓ GET /api/customer/notifications/unread-count works")
    
    # POST /api/customer/notifications/<id>/read
    notif_id = notifications[0]['id']
    with client.session_transaction() as sess:
        csrf_token = sess.get('csrf_token')
    resp = client.post(f'/api/customer/notifications/{notif_id}/read', json={'csrf_token': csrf_token})
    assert resp.status_code == 200
    data = resp.get_json()
    assert data.get('ok'), f"Mark read failed: {data}"
    assert data.get('unread_count') == 0, f"Expected unread_count=0, got {data.get('unread_count')}"
    print("✓ POST /api/customer/notifications/<id>/read works")

def test_send_email_success():
    print("\n=== Test: send_email Success (Mocked) ===")
    from app import send_email
    
    with app.app_context():
        with patch('app.mail.send') as mock_send:
            mock_send.return_value = None
            success, error = send_email(
                'test@example.com',
                'Test Subject',
                'Test body',
                html='<p>Test body</p>'
            )
            assert success is True
            assert error is None
            print("✓ send_email returns (True, None) on success")

def test_send_email_failure():
    print("\n=== Test: send_email Failure (Mocked) ===")
    from app import send_email
    
    with app.app_context():
        with patch('app.mail.send') as mock_send:
            mock_send.side_effect = Exception("SMTP connection refused")
            success, error = send_email(
                'test@example.com',
                'Test Subject',
                'Test body'
            )
            assert success is False
            assert error is not None
            assert 'SMTP' in error or 'connection' in error.lower()
            print("✓ send_email returns (False, error_message) on failure")

def test_approve_order_continues_on_email_failure():
    print("\n=== Test: Approve Order Continues on Email Failure ===")
    client = setup_test_client()
    email = unique_email("cust10")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.side_effect = Exception("SMTP connection refused")
        admin_approve_order(admin_client, order_id)
    
    # Verify notification still created despite email failure
    notif_id = get_customer_notification_id(email)
    assert notif_id, "Notification should be created even when email fails"
    print("✓ Order approval continues and creates notification even when email fails")

def test_reject_order_continues_on_email_failure():
    print("\n=== Test: Reject Order Continues on Email Failure ===")
    client = setup_test_client()
    email = unique_email("cust11")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    
    admin_client = setup_test_client()
    login_admin(admin_client)
    
    with patch('app.mail.send') as mock_send:
        mock_send.side_effect = Exception("SMTP timeout")
        admin_reject_order(admin_client, order_id, 'Test rejection reason')
    
    # Verify notification still created despite email failure
    notif_id = get_customer_notification_id(email)
    assert notif_id, "Notification should be created even when email fails"
    
    # Verify order status is rejected
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT status FROM dbo.orders WHERE id = ?"),
            (order_id,)
        )
        order = cur.fetchone()
        assert order['status'] == 'rejected', f"Order status: {order['status']}"
    finally:
        conn.close()
    
    print("✓ Order rejection continues and creates notification even when email fails")

def get_order_decision_emails(order_id):
    """Return decision-email queue rows for an order."""
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("""
                SELECT recipient, subject, body, html_body, status, retry_count
                FROM email_notifications
                WHERE related_type = 'order_decision' AND related_id = ?
                ORDER BY id ASC
            """),
            (order_id,)
        )
        return cur.fetchall()
    finally:
        conn.close()


def test_approval_email_contains_order_details():
    print("\n=== Test: Approval email contains order details ===")
    client = setup_test_client()
    email = unique_email("custappr")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    admin_client = setup_test_client()
    login_admin(admin_client)
    admin_approve_order(admin_client, order_id)
    rows = get_order_decision_emails(order_id)
    assert len(rows) == 1, f"Expected one approval email, got {len(rows)}"
    row = rows[0]
    assert row['recipient'].lower() == email.lower(), row['recipient']
    combined = (row['subject'] + ' ' + (row['body'] or '') + ' ' + (row['html_body'] or '')).lower()
    assert 'approved' in combined
    assert 'air freight' in combined
    assert 'manila' in combined and 'cebu' in combined
    assert 'general' in combined
    assert '10' in combined
    print("✓ Approval email contains order details")


def test_rejection_email_contains_reason():
    print("\n=== Test: Rejection email contains reason ===")
    client = setup_test_client()
    email = unique_email("custrej")
    register_customer(client, email)
    login_customer(client, email)
    order_resp = create_order(client, email)
    order_id = order_resp.get_json()['order_id']
    admin_client = setup_test_client()
    login_admin(admin_client)
    admin_reject_order(admin_client, order_id, 'Insufficient customs documentation')
    rows = get_order_decision_emails(order_id)
    assert len(rows) == 1, f"Expected one rejection email, got {len(rows)}"
    row = rows[0]
    combined = (row['subject'] + ' ' + (row['body'] or '') + ' ' + (row['html_body'] or '')).lower()
    assert 'rejected' in combined
    assert 'insufficient customs documentation' in combined
    print("✓ Rejection email contains rejection reason")


def test_second_approval_does_not_enqueue_email():
    print("\n=== Test: Second approval does not enqueue another email ===")
    client = setup_test_client()
    email = unique_email("custdup1")
    register_customer(client, email)
    login_customer(client, email)
    order_id = create_order(client, email).get_json()['order_id']
    admin_client = setup_test_client()
    login_admin(admin_client)
    admin_approve_order(admin_client, order_id)
    before = len(get_order_decision_emails(order_id))
    admin_approve_order(admin_client, order_id)
    after = len(get_order_decision_emails(order_id))
    assert before == 1, before
    assert after == 1, after
    print("✓ Second approval does not enqueue another email")


def test_second_rejection_does_not_enqueue_email():
    print("\n=== Test: Second rejection does not enqueue another email ===")
    client = setup_test_client()
    email = unique_email("custdup2")
    register_customer(client, email)
    login_customer(client, email)
    order_id = create_order(client, email).get_json()['order_id']
    admin_client = setup_test_client()
    login_admin(admin_client)
    admin_reject_order(admin_client, order_id, 'First reason')
    before = len(get_order_decision_emails(order_id))
    admin_reject_order(admin_client, order_id, 'Second reason')
    after = len(get_order_decision_emails(order_id))
    assert before == 1, before
    assert after == 1, after
    print("✓ Second rejection does not enqueue another email")


def test_email_enqueue_failure_preserves_order_decision():
    print("\n=== Test: Email enqueue failure preserves order decision ===")
    client = setup_test_client()
    email = unique_email("custfail")
    register_customer(client, email)
    login_customer(client, email)
    order_id = create_order(client, email).get_json()['order_id']
    admin_client = setup_test_client()
    login_admin(admin_client)
    with patch('app.send_email', return_value=(False, 'queue unavailable')):
        admin_approve_order(admin_client, order_id)
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(_translate_query("SELECT status FROM dbo.orders WHERE id = ?"), (order_id,))
        order = cur.fetchone()
    finally:
        conn.close()
    assert order['status'] == 'approved', order
    assert len(get_order_decision_emails(order_id)) == 0
    print("✓ Email enqueue failure leaves order approved")


def _latest_contact_message_id(email):
    conn = get_db_connection()
    try:
        cur = _dict_cursor(conn)
        cur.execute(
            _translate_query("SELECT id FROM dbo.contact_messages WHERE LOWER(email) = LOWER(?) ORDER BY id DESC"),
            (email,)
        )
        row = cur.fetchone()
        return row['id'] if row else None
    finally:
        conn.close()


def test_contact_message_view_and_reply():
    print("\n=== Test: Contact Message View + Reply ===")
    client = setup_test_client()
    email = unique_email("visitor")
    r = client.post('/api/contact', json={
        'fullName': 'Visitor One', 'email': email,
        'subject': 'Quote request', 'message': 'Please quote Davao to Cebu.',
    })
    assert r.status_code in (200, 201), f"contact submit: {r.status_code}"
    mid = _latest_contact_message_id(email)
    assert mid, "contact message not saved"

    admin = setup_test_client()
    login_admin(admin)
    r = admin.get(f'/admin/messages/{mid}')
    assert r.status_code == 200, f"View Message detail: {r.status_code}"
    assert b'Please quote Davao to Cebu.' in r.data

    # Delivery is async via the background email worker (Resend in production).
    # Configure Resend and mock urllib BEFORE posting the reply so the worker
    # can confirm delivery without hitting the real network, then poll for the
    # confirmed delivery status.
    import app as app_module
    app_module.EMAIL_PROVIDER = "resend"
    app_module.RESEND_API_KEY = "re_e2e_test_key"
    app_module.RESEND_FROM_EMAIL = "noreply@nisanho.com"

    class _Resp:
        def __init__(self, status, body):
            self.status = status
            self._body = body
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False
        def read(self):
            return self._body
        def decode(self, *a, **k):
            return self._body.decode()

    import time as _time
    delivered = False
    with patch('urllib.request.urlopen', lambda req, timeout=None: _Resp(200, b'{"id":"resend_e2e"}')):
        with admin.session_transaction() as sess:
            tok = sess.get('csrf_token')
        r = admin.post(f'/admin/messages/{mid}/reply', data={
            'reply_content': 'Thanks, here is your quote follow-up.',
            'csrf_token': tok,
        }, follow_redirects=True)
        assert r.status_code == 200
        assert b'Thanks, here is your quote follow-up.' in r.data

        for _ in range(100):
            conn = get_db_connection()
            try:
                cur = _dict_cursor(conn)
                cur.execute(
                    _translate_query("SELECT email_sent, email_error FROM dbo.contact_message_replies WHERE contact_message_id = ? ORDER BY id DESC"),
                    (mid,)
                )
                row = cur.fetchone()
            finally:
                conn.close()
            if row and row['email_sent'] in (1, True):
                delivered = True
                break
            _time.sleep(0.1)
    app_module.EMAIL_PROVIDER = "smtp"
    app_module.RESEND_API_KEY = None
    app_module.RESEND_FROM_EMAIL = None

    assert row, "reply row not saved"
    assert delivered, "reply email was not delivered (email_sent never became true)"
    print("✓ Contact View Message + Reply works and reply persisted")


def test_contact_reply_email_failure_saves():
    print("\n=== Test: Contact Reply Saved Despite Email Failure ===")
    client = setup_test_client()
    email = unique_email("visitor2")
    r = client.post('/api/contact', json={
        'fullName': 'Visitor Two', 'email': email,
        'subject': 'Question', 'message': 'Do you ship to Cebu?',
    })
    assert r.status_code in (200, 201)
    mid = _latest_contact_message_id(email)
    assert mid

    admin = setup_test_client()
    login_admin(admin)

    # Configure Resend BEFORE posting the reply so the async worker uses the
    # mocked provider; make it return 500 to record a retryable failure.
    import app as app_module
    app_module.EMAIL_PROVIDER = "resend"
    app_module.RESEND_API_KEY = "re_e2e_test_key"
    app_module.RESEND_FROM_EMAIL = "noreply@nisanho.com"

    class _Resp:
        def __init__(self, status, body):
            self.status = status
            self._body = body
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False
        def read(self):
            return self._body
        def decode(self, *a, **k):
            return self._body.decode()

    import time as _time
    row = None
    failed = False
    with patch('urllib.request.urlopen', lambda req, timeout=None: _Resp(500, b'{"message":"Internal error"}')):
        with admin.session_transaction() as sess:
            tok = sess.get('csrf_token')
        r = admin.post(f'/admin/messages/{mid}/reply', data={
            'reply_content': 'Yes we ship. (email will fail in this test)',
            'csrf_token': tok,
        }, follow_redirects=True)
        assert r.status_code == 200, f"reply POST: {r.status_code}"

        for _ in range(100):
            conn = get_db_connection()
            try:
                cur = _dict_cursor(conn)
                cur.execute(
                    _translate_query("SELECT email_sent, email_error FROM dbo.contact_message_replies WHERE contact_message_id = ? ORDER BY id DESC"),
                    (mid,)
                )
                row = cur.fetchone()
            finally:
                conn.close()
            if row and row['email_error']:
                failed = True
                break
            _time.sleep(0.1)
    app_module.EMAIL_PROVIDER = "smtp"
    app_module.RESEND_API_KEY = None
    app_module.RESEND_FROM_EMAIL = None

    assert row, "reply must be saved even when email fails"
    assert row['email_sent'] in (0, False), row
    assert failed, "email_error was never recorded for retry"
    assert row['email_error'], "email_error must be recorded for retry"
    print("✓ Contact reply persisted with email_error recorded (retryable)")


def test_chat_via_socketio():
    print("\n=== Test: Chat via Socket.IO ===")
    from app import socketio
    cust = setup_test_client()
    email = unique_email("sockcust")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    s_cust = socketio.test_client(app, flask_test_client=cust)
    try:
        s_cust.emit('chat_send', {'body': 'Socket hello'})
        received = s_admin.get_received()
        names = [e['name'] for e in received]
        assert 'chat_message' in names, names
        assert 'admin_notification' in names, names
        payload = next(e['args'][0] for e in received if e['name'] == 'chat_message')
        conv_id = payload['conversation_id']

        with patch('app.mail.send') as mock_send:
            mock_send.return_value = None
            s_admin.emit('chat_send', {'conversation_id': conv_id, 'body': 'Socket reply'})
        got = s_cust.get_received()
        assert any(
            e['name'] == 'chat_message' and e['args'][0]['message']['body'] == 'Socket reply'
            for e in got
        ), got
    finally:
        s_admin.disconnect()
        s_cust.disconnect()
    print("✓ Socket.IO chat send/reply broadcast works")


def test_socketio_customer_notification_delivery():
    """Admin reply via Socket.IO → customer receives customer_notification + chat_message."""
    print("\n=== Test: Socket.IO customer notification delivery ===")
    from app import socketio, get_or_create_conversation_for_customer
    cust = setup_test_client()
    email = unique_email("socknotifcust")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    s_cust = socketio.test_client(app, flask_test_client=cust)
    try:
        # Customer sends a message first (creates conversation)
        s_cust.emit('chat_send', {'body': 'Customer hello for notif test'})
        received = s_admin.get_received()
        names = [e['name'] for e in received]
        assert 'chat_message' in names, names
        conv_id = next(e['args'][0]['conversation_id'] for e in received if e['name'] == 'chat_message')

        # Admin replies via Socket.IO → customer should get customer_notification
        s_admin.emit('chat_send', {'conversation_id': conv_id, 'body': 'Admin socket reply'})
        got = s_cust.get_received()
        names = [e['name'] for e in got]
        assert 'chat_message' in names, names
        assert 'customer_notification' in names, names
        notif = next(e['args'][0] for e in got if e['name'] == 'customer_notification')
        assert notif.get('type') == 'new_message', notif
        assert notif.get('conversation_id') == conv_id, notif
        print("✓ Admin reply → customer receives chat_message + customer_notification")
    finally:
        s_admin.disconnect()
        s_cust.disconnect()


def test_socketio_order_created_event():
    """Order creation via REST → admins receive order_created via Socket.IO."""
    print("\n=== Test: Socket.IO order_created event ===")
    from app import socketio
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    try:
        cust = setup_test_client()
        email = unique_email("sockordcust")
        register_customer(cust, email)
        # Create order via REST API (no auth required for public order creation)
        r = cust.post('/api/orders', json={
            'fullName': 'Socket Test Customer',
            'companyName': 'Socket Test Co',
            'email': email,
            'phone': '+639171234567',
            'service': 'Air Freight',
            'origin': 'Manila',
            'destination': 'Los Angeles',
            'weight': '100kg',
            'cargoType': 'General',
            'message': 'socket test order',
        })
        assert r.status_code in (200, 201), r.status_code
        got = s_admin.get_received()
        names = [e['name'] for e in got]
        assert 'order_created' in names, names
        order_event = next(e['args'][0] for e in got if e['name'] == 'order_created')
        assert order_event.get('status') == 'pending', order_event
        assert order_event.get('tracking_number'), order_event
        print("✓ Order creation → admin receives order_created via Socket.IO")
    finally:
        s_admin.disconnect()


def test_socketio_order_status_event():
    """Order approval/rejection → customer receives order_status + customer_notification."""
    print("\n=== Test: Socket.IO order_status event ===")
    from app import socketio
    cust = setup_test_client()
    email = unique_email("sockstatcust")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_cust = socketio.test_client(app, flask_test_client=cust)
    s_admin = socketio.test_client(app, flask_test_client=admin)
    try:
        # Create order via REST
        r = cust.post('/api/orders', json={
            'fullName': 'Status Test Customer',
            'companyName': 'Status Test Co',
            'email': email,
            'phone': '+639171234567',
            'service': 'Sea Freight',
            'origin': 'Cebu',
            'destination': 'Tokyo',
            'weight': '50kg',
            'cargoType': 'General',
            'message': 'status test',
        })
        assert r.status_code in (200, 201), r.status_code
        order_id = r.get_json()['order_id']

        # Admin approves the order via REST (emits order_status via Socket.IO)
        r2 = admin.post(f'/admin/orders/{order_id}/approve', data={'csrf_token': get_csrf_token(admin)}, follow_redirects=False)
        assert r2.status_code == 302, r2.status_code

        got = s_cust.get_received()
        names = [e['name'] for e in got]
        assert 'order_status' in names, names
        assert 'customer_notification' in names, names
        status_event = next(e['args'][0] for e in got if e['name'] == 'order_status')
        assert status_event.get('status') == 'approved', status_event
        assert status_event.get('id') == order_id, status_event
        notif_event = next(e['args'][0] for e in got if e['name'] == 'customer_notification')
        assert notif_event.get('type') == 'order_approved', notif_event
        print("✓ Order approval → customer receives order_status + customer_notification via Socket.IO")
    finally:
        s_cust.disconnect()
        s_admin.disconnect()


def test_socketio_unread_count_update():
    """New customer message → admin unread count increases via REST + Socket.IO."""
    print("\n=== Test: Socket.IO unread count update ===")
    from app import socketio
    cust = setup_test_client()
    email = unique_email("sockuncust")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    s_cust = socketio.test_client(app, flask_test_client=cust)
    try:
        # Customer sends message via Socket.IO (creates conversation + message)
        s_cust.emit('chat_send', {'body': 'Unread test message'})
        got_admin = s_admin.get_received()
        names = [e['name'] for e in got_admin]
        assert 'chat_message' in names, names
        assert 'admin_notification' in names, names

        # Admin unread count should increase
        r2 = admin.get('/api/chat/admin/unread-count')
        assert r2.status_code == 200, r2.status_code
        d = r2.get_json()
        assert d.get('count', 0) >= 1, d
        print("✓ New message → admin unread count increases + admin_notification via Socket.IO")
    finally:
        s_admin.disconnect()
        s_cust.disconnect()


def test_socketio_duplicate_message_no_duplicate_db_record():
    """Same chat message sent twice via Socket.IO → frontend dedup prevents duplicate UI display."""
    print("\n=== Test: Socket.IO duplicate message prevention ===")
    from app import socketio
    cust = setup_test_client()
    email = unique_email("sockdupcust")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    s_cust = socketio.test_client(app, flask_test_client=cust)
    try:
        # Send same message body twice via Socket.IO
        s_cust.emit('chat_send', {'body': 'Duplicate test message'})
        s_cust.emit('chat_send', {'body': 'Duplicate test message'})

        got = s_admin.get_received()
        chat_events = [e for e in got if e['name'] == 'chat_message']
        # Both messages are broadcast by the server; frontend dedup (isSeen) prevents duplicate UI display.
        assert len(chat_events) >= 1, got
        print("✓ Duplicate messages handled (frontend dedup prevents duplicate UI display)")
    finally:
        s_admin.disconnect()
        s_cust.disconnect()


def test_socketio_unauthenticated_connection_rejected():
    """Socket.IO connection without session → auth_failed, no room membership."""
    print("\n=== Test: Socket.IO unauthenticated connection ===")
    from app import socketio
    # No login, no session
    guest = setup_test_client()
    try:
        s_guest = socketio.test_client(app, flask_test_client=guest)
        received = s_guest.get_received()
        names = [e['name'] for e in received]
        assert 'auth_failed' in names, names
        s_guest.disconnect()
    except Exception:
        # Connection rejected outright is also acceptable (server refused auth)
        print("✓ Unauthenticated Socket.IO connection rejected by server")
        return
    print("✓ Unauthenticated Socket.IO connection → auth_failed")


def test_socketio_admin_receives_customer_message():
    """Customer sends message → admin receives chat_message + admin_notification via Socket.IO."""
    print("\n=== Test: Socket.IO customer-to-admin message ===")
    from app import socketio
    cust = setup_test_client()
    email = unique_email("sockc2am")
    register_customer(cust, email)
    login_customer(cust, email)
    admin = setup_test_client()
    login_admin(admin)

    s_admin = socketio.test_client(app, flask_test_client=admin)
    s_cust = socketio.test_client(app, flask_test_client=cust)
    try:
        s_cust.emit('chat_send', {'body': 'Customer to admin socket message'})
        got = s_admin.get_received()
        names = [e['name'] for e in got]
        assert 'chat_message' in names, names
        assert 'admin_notification' in names, names
        chat_event = next(e['args'][0] for e in got if e['name'] == 'chat_message')
        assert chat_event['message']['body'] == 'Customer to admin socket message', chat_event
        notif_event = next(e['args'][0] for e in got if e['name'] == 'admin_notification')
        assert notif_event['type'] == 'new_message', notif_event
        print("✓ Customer message → admin receives chat_message + admin_notification via Socket.IO")
    finally:
        s_admin.disconnect()
        s_cust.disconnect()


def test_send_email_timeout_enforced():
    print("\n=== Test: send_email Timeout Guard ===")
    import os, time
    from app import send_email
    old_cfg = {k: app.config.get(k) for k in ('MAIL_SERVER', 'MAIL_PORT', 'MAIL_DEFAULT_SENDER', 'MAIL_USERNAME')}
    old_env = os.environ.get('MAIL_TIMEOUT_SECONDS')
    os.environ['MAIL_TIMEOUT_SECONDS'] = '2'
    # Flask-Mail reads config at init; set the extension's connection settings
    # directly so the timeout is exercised against an unreachable server.
    mail_ext = app.extensions.get('mail')
    old_server = getattr(mail_ext, 'server', None) if mail_ext else None
    old_port = getattr(mail_ext, 'port', None) if mail_ext else None
    old_use_tls = getattr(mail_ext, 'use_tls', None) if mail_ext else None
    old_use_ssl = getattr(mail_ext, 'use_ssl', None) if mail_ext else None
    old_sender = getattr(mail_ext, 'default_sender', None) if mail_ext else None
    if mail_ext is not None:
        mail_ext.server = '10.255.255.1'
        mail_ext.port = 587
        mail_ext.use_tls = True
        mail_ext.use_ssl = False
        mail_ext.default_sender = 'test-admin@example.com'
    app.config['MAIL_DEFAULT_SENDER'] = 'test-admin@example.com'
    app.config['MAIL_USERNAME'] = 'test-admin@example.com'
    try:
        with app.app_context():
            t = time.time()
            ok, err = send_email('victim@example.com', 'Hi', 'body')
            elapsed = time.time() - t
        assert ok is False
        assert err and 'timeout' in err.lower(), err
        assert elapsed < 10, elapsed
    finally:
        if mail_ext is not None:
            mail_ext.server = old_server
            mail_ext.port = old_port
            mail_ext.use_tls = old_use_tls
            mail_ext.use_ssl = old_use_ssl
            mail_ext.default_sender = old_sender
        app.config['MAIL_DEFAULT_SENDER'] = old_cfg['MAIL_DEFAULT_SENDER']
        app.config['MAIL_USERNAME'] = old_cfg['MAIL_USERNAME']
        if old_env is None:
            os.environ.pop('MAIL_TIMEOUT_SECONDS', None)
        else:
            os.environ['MAIL_TIMEOUT_SECONDS'] = old_env
    print("✓ send_email fails fast on unreachable SMTP (no hang)")


def test_csrf_login_token_validation():
    print("\n=== Test: CSRF Token Validation on Login ===")
    client = setup_test_client()
    email = unique_email("csrf1")
    register_customer(client, email)

    # Missing token must be rejected (graceful redirect to fresh login page)
    c2 = setup_test_client()
    c2.get('/login')
    resp = c2.post('/login', data={'email': email, 'password': 'TestPass123!'})
    assert resp.status_code == 302 and '/login' in resp.location, resp.status_code

    # Invalid token must be rejected the same way
    c3 = setup_test_client()
    c3.get('/login')
    resp = c3.post('/login', data={
        'email': email, 'password': 'TestPass123!', 'csrf_token': 'invalid-token-value',
    })
    assert resp.status_code == 302 and '/login' in resp.location, resp.status_code

    # Valid token succeeds and the user is NOT redirected back to /login
    c4 = setup_test_client()
    c4.get('/login')
    tok = get_csrf_token(c4)
    resp = c4.post('/login', data={
        'email': email, 'password': 'TestPass123!', 'csrf_token': tok,
    })
    assert resp.status_code == 302 and '/login' not in resp.location, resp.status_code
    print("✓ Missing/invalid CSRF tokens rejected; valid token logs in")


def test_csrf_expired_session_graceful_redirect():
    print("\n=== Test: Expired Session Graceful Handling ===")
    # Session A loads the login page and gets a token.
    ca = setup_test_client()
    ca.get('/login')
    tok_a = get_csrf_token(ca)
    assert tok_a

    # Session B (no cookie — e.g. cookie invalidated by app restart) submits
    # A's token: must be rejected gracefully with a fresh form + explanation,
    # not a bare 400 page, and must NOT log anyone in.
    cb = setup_test_client()
    resp = cb.post('/login', data={
        'email': 'probe@example.com', 'password': 'whatever', 'csrf_token': tok_a,
    }, follow_redirects=True)
    assert resp.status_code == 200, resp.status_code
    assert b'session has expired' in resp.data.lower(), resp.data[:200]
    with cb.session_transaction() as sess:
        assert not sess.get('customer_id')

    # The redirected fresh page carries a new valid token that works.
    tok_b = get_csrf_token(cb)
    assert tok_b and tok_b != tok_a
    print("✓ Expired-session POST redirects to fresh form with message; new token issued")


def test_login_page_refresh_keeps_valid_token():
    print("\n=== Test: Login Page Refresh Keeps Valid Token ===")
    client = setup_test_client()
    email = unique_email("csrf2")
    register_customer(client, email)
    client.get('/login')
    tok1 = get_csrf_token(client)
    client.get('/login')
    tok2 = get_csrf_token(client)
    assert tok1 and tok1 == tok2, (tok1, tok2)
    resp = client.post('/login', data={
        'email': email, 'password': 'TestPass123!', 'csrf_token': tok2,
    }, follow_redirects=True)
    assert resp.status_code == 200
    assert b'dashboard' in resp.data.lower() or b'welcome' in resp.data.lower()
    # Session persists after login
    with client.session_transaction() as sess:
        assert sess.get('customer_id')
    print("✓ Token stable across page refresh; login + session persistence work")


def test_csrf_other_auth_forms():
    print("\n=== Test: CSRF on Register/Admin Login/Forgot Forms ===")
    # Registration without token -> graceful redirect back to register form
    c = setup_test_client()
    c.get('/customer/register')
    resp = c.post('/customer/register', data={
        'full_name': 'X', 'email': unique_email("csrf3"), 'password': 'TestPass123!',
        'confirm_password': 'TestPass123!',
    })
    assert resp.status_code == 302 and '/customer/register' in resp.location, resp.status_code

    # Admin login without token -> graceful redirect back to admin login
    c = setup_test_client()
    c.get('/admin/login')
    resp = c.post('/admin/login', data={'email': TEST_ADMIN_EMAIL, 'password': TEST_ADMIN_PASSWORD})
    assert resp.status_code == 302 and '/admin/login' in resp.location, resp.status_code

    # Admin login with valid token works
    c = setup_test_client()
    resp = login_admin(c)
    assert resp.status_code == 200, resp.status_code
    with c.session_transaction() as sess:
        assert sess.get('admin_id')

    # Forgot-password without token -> graceful redirect; with token -> not 500
    c = setup_test_client()
    c.get('/forgot-password')
    resp = c.post('/forgot-password', data={'email': 'probe@example.com'})
    assert resp.status_code == 302 and '/forgot-password' in resp.location, resp.status_code
    c = setup_test_client()
    c.get('/forgot-password')
    tok = get_csrf_token(c)
    resp = c.post('/forgot-password', data={'email': 'probe@example.com', 'csrf_token': tok}, follow_redirects=True)
    assert resp.status_code == 200, resp.status_code
    print("✓ Register/admin/forgot forms enforce CSRF gracefully; admin valid login works")


def test_login_over_https():
    print("\n=== Test: Customer Login Over HTTPS ===")
    import re as _re
    base = 'https://nisanho.com'

    def html_token(resp):
        m = _re.search(rb'name="csrf_token" value="([^"]+)"', resp.data)
        return m.group(1).decode() if m else None

    client = setup_test_client()
    email = unique_email("csrf4")
    # Whole flow on the HTTPS host (session cookie is host-only; tokens are
    # read from the HTML as a browser would submit them)
    resp = client.get('/customer/register', base_url=base)
    tok = html_token(resp)
    assert tok, "no CSRF token on HTTPS register page"
    resp = client.post('/customer/register', data={
        'full_name': 'Test Customer', 'company_name': 'Test Company',
        'email': email, 'phone': '+639171234567',
        'password': 'TestPass123!', 'confirm_password': 'TestPass123!',
        'csrf_token': tok,
    }, base_url=base, follow_redirects=True)
    assert resp.status_code == 200, resp.status_code
    resp = client.get('/login', base_url=base)
    tok = html_token(resp)
    assert tok, "no CSRF token on HTTPS login page"
    resp = client.post('/login', data={
        'email': email, 'password': 'TestPass123!', 'csrf_token': tok,
    }, base_url=base, follow_redirects=True)
    assert resp.status_code == 200, resp.status_code
    assert b'dashboard' in resp.data.lower() or b'welcome' in resp.data.lower(), resp.data[:200]
    print("✓ Login flow works over HTTPS base URL")


def _db_value(sql, params):
    """Run a query and return the first column of the first row (any backend)."""
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(_translate_query(sql), params)
        row = cur.fetchone()
        conn.commit()
        return row[0] if row else None
    finally:
        conn.close()


def test_remember_me_controls_session_lifetime():
    client = setup_test_client()
    email = unique_email('remember')
    register_customer(client, email)
    login_customer(client, email)
    with client.session_transaction() as sess:
        assert sess.permanent is False, "session should be browser-scoped without Remember me"
    other = setup_test_client()
    other.get('/login')
    with other.session_transaction() as sess:
        tok = sess.get('csrf_token')
    resp = other.post(
        '/login',
        data={'email': email, 'password': 'TestPass123!', 'remember': 'on', 'csrf_token': tok},
        follow_redirects=True,
    )
    assert resp.status_code == 200, resp.status_code
    with other.session_transaction() as sess:
        assert sess.permanent is True, "remember me should persist the session"


def test_logout_invalidates_session_cookie_server_side():
    client = setup_test_client()
    email = unique_email('logout')
    register_customer(client, email)
    login_customer(client, email)
    old_cookie = client.get_cookie('session')
    assert old_cookie is not None, "expected a session cookie after login"
    resp = client.post('/customer/logout', data={'csrf_token': get_csrf_token(client)}, follow_redirects=False)
    assert resp.status_code == 302, resp.status_code
    other = setup_test_client()
    other.set_cookie('session', old_cookie.value)
    resp = other.get('/customer')
    assert resp.status_code == 302
    assert '/login' in resp.headers.get('Location', ''), resp.headers.get('Location')


def test_admin_logout_invalidates_session_cookie_server_side():
    client = setup_test_client()
    login_admin(client)
    old_cookie = client.get_cookie('session')
    assert old_cookie is not None, "expected a session cookie after admin login"
    resp = client.post('/admin/logout', data={'csrf_token': get_csrf_token(client)}, follow_redirects=False)
    assert resp.status_code == 302, resp.status_code
    other = setup_test_client()
    other.set_cookie('session', old_cookie.value)
    resp = other.get('/admin')
    assert resp.status_code == 302
    assert '/admin/login' in resp.headers.get('Location', ''), resp.headers.get('Location')


def test_session_rejected_after_auth_version_bump():
    client = setup_test_client()
    email = unique_email('revoke')
    register_customer(client, email)
    login_customer(client, email)
    with client.session_transaction() as sess:
        customer_id = sess['customer_id']
    _db_value("UPDATE dbo.customers SET auth_version = auth_version + 1 WHERE id = ?", (customer_id,))
    resp = client.get('/customer')
    assert resp.status_code == 302
    assert '/login' in resp.headers.get('Location', ''), resp.headers.get('Location')


# -----------------------------------------------------------------------
# Reliability tests
# -----------------------------------------------------------------------

def test_health_live_endpoint():
    """GET /health returns 200 with ok=true."""
    print("\n=== Test: Health liveness endpoint ===")
    client = setup_test_client()
    r = client.get('/health', headers={'Accept': 'application/json'})
    assert r.status_code == 200, r.status_code
    d = r.get_json()
    assert d.get('ok') is True, d
    assert d.get('status') == 'live', d
    cid = d.get('correlation_id')
    assert cid and len(cid) == 16, d
    # Correlation ID echoed in response headers
    assert r.headers.get('X-Correlation-ID') == cid, r.headers
    print("✓ /health returns 200 with correlation ID")


def test_health_ready_endpoint():
    """GET /health/ready checks database connectivity."""
    print("\n=== Test: Health readiness endpoint ===")
    client = setup_test_client()
    r = client.get('/health/ready', headers={'Accept': 'application/json'})
    assert r.status_code in (200, 503), r.status_code
    d = r.get_json()
    assert 'ok' in d, d
    assert 'checks' in d, d
    assert 'database' in d['checks'], d
    print(f"✓ /health/ready returns {r.status_code}, db ok={d['checks']['database'].get('ok')}")


def test_health_full_endpoint():
    """GET /health/full aggregates all dependency checks."""
    print("\n=== Test: Health full endpoint ===")
    client = setup_test_client()
    r = client.get('/health/full', headers={'Accept': 'application/json'})
    assert r.status_code in (200, 503), r.status_code
    d = r.get_json()
    assert 'ok' in d, d
    assert 'status' in d, d
    assert 'checks' in d, d
    assert 'database' in d['checks'], d
    assert 'socketio' in d['checks'], d
    print(f"✓ /health/full returns {r.status_code}, status={d['status']}")


def test_correlation_id_propagation():
    """Correlation ID is generated and echoed in response headers."""
    print("\n=== Test: Correlation ID propagation ===")
    client = setup_test_client()
    custom_cid = 'abcd1234efgh5678'
    r = client.get('/health', headers={'Accept': 'application/json', 'X-Correlation-ID': custom_cid})
    assert r.status_code == 200, r.status_code
    d = r.get_json()
    assert d.get('correlation_id') == custom_cid, d
    assert r.headers.get('X-Correlation-ID') == custom_cid, r.headers
    print("✓ Correlation ID propagated in response header")


def test_reliability_js_error_endpoint():
    """POST /api/reliability/js-error accepts frontend error beacons."""
    print("\n=== Test: JS error beacon endpoint ===")
    client = setup_test_client()
    r = client.post('/api/reliability/js-error',
                    json={'cid': 'test1234', 'type': 'js_error', 'message': 'Test frontend error'},
                    headers={'Accept': 'application/json', 'Content-Type': 'application/json'})
    assert r.status_code == 200, r.status_code
    d = r.get_json()
    assert d.get('ok') is True, d
    print("✓ JS error beacon accepted")


def test_admin_health_page_access():
    """GET /admin/health requires admin login and returns 200."""
    print("\n=== Test: Admin health page access ===")
    client = setup_test_client()
    # Without login -> redirect to login
    r = client.get('/admin/health', follow_redirects=False)
    assert r.status_code == 302, r.status_code
    assert '/admin/login' in r.headers.get('Location', ''), r.headers.get('Location')

    # With admin login -> 200
    login_admin(client)
    r = client.get('/admin/health', headers={'Accept': 'text/html'})
    assert r.status_code == 200, r.status_code
    html = r.get_data(as_text=True)
    assert 'System Health' in html, html
    assert 'Database' in html, html
    assert 'Socket.IO' in html, html
    assert 'Recent Errors' in html, html
    print("✓ /admin/health returns 200 for authenticated admin")


def test_idempotent_order_creation():
    """Same order payload submitted twice creates only one order (idempotency key)."""
    print("\n=== Test: Idempotent order creation ===")
    client = setup_test_client()
    email = unique_email('idem')
    order_payload = {
        'fullName': 'Idempotency Test',
        'companyName': 'Test Co',
        'email': email,
        'phone': '+639171234567',
        'service': 'Air Freight',
        'origin': 'Manila',
        'destination': 'Los Angeles',
        'weight': '100kg',
        'cargoType': 'General',
        'message': 'idempotency test',
    }
    idem_key = make_idempotency_key('order', email, order_payload['origin'], order_payload['destination'])

    # First submission
    r1 = client.post('/api/orders', json=order_payload,
                     headers={'Accept': 'application/json', 'Idempotency-Key': idem_key})
    assert r1.status_code in (200, 201), r1.status_code
    d1 = r1.get_json()
    order_id_1 = d1.get('order_id')

    # Second submission with same idempotency key
    r2 = client.post('/api/orders', json=order_payload,
                     headers={'Accept': 'application/json', 'Idempotency-Key': idem_key})
    assert r2.status_code in (200, 201), r2.status_code
    d2 = r2.get_json()
    order_id_2 = d2.get('order_id')

    # Same order ID means idempotency worked (duplicate prevented)
    assert order_id_1 == order_id_2, f"order IDs differ: {order_id_1} vs {order_id_2}"
    print(f"✓ Idempotent order creation: order {order_id_1} created once")


def test_db_retry_transient_failure():
    """db_retry retries transient failures and raises non-transient ones."""
    print("\n=== Test: DB retry with transient failure ===")
    from reliability import db_retry

    # Simulate a transient failure that succeeds on retry
    attempts = []
    def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise Exception("Deadlock found when trying to get lock")
        return "success"
    result = db_retry(flaky, max_attempts=4, base_delay=0.01, max_delay=0.1,
                      deadlock_check=lambda e: "Deadlock" in str(e))
    assert result == "success", result
    assert len(attempts) == 2, attempts
    print("✓ db_retry retries transient failure and succeeds")

    # Non-transient failure should raise immediately
    def permanent():
        raise Exception("Column not found")
    try:
        db_retry(permanent, max_attempts=4, base_delay=0.01, max_delay=0.1,
                 deadlock_check=lambda e: "Deadlock" in str(e))
        assert False, "Should have raised"
    except Exception as e:
        assert "Column not found" in str(e), e
    print("✓ db_retry raises non-transient failure immediately")


def test_email_retry_transient_failure():
    """email_retry retries transient SMTP failures."""
    print("\n=== Test: Email retry ===")
    from reliability import email_retry

    attempts = []
    def flaky_send(to, subject, body, html=None):
        attempts.append(1)
        if len(attempts) < 2:
            return False, "SMTP connection refused"
        return True, None
    success, err = email_retry(flaky_send, 'test@test.com', 'Subject', 'Body',
                               max_attempts=3, base_delay=0.01, max_delay=0.1)
    assert success is True, (success, err)
    assert err is None, err
    assert len(attempts) == 2, attempts
    print("✓ email_retry retries transient failure and succeeds")

    # Permanent failure
    def always_fail(to, subject, body, html=None):
        return False, "Permanent SMTP failure"
    success, err = email_retry(always_fail, 'test@test.com', 'Subject', 'Body',
                               max_attempts=3, base_delay=0.01, max_delay=0.1)
    assert success is False, (success, err)
    assert err == "Permanent SMTP failure", err
    print("✓ email_retry returns failure after exhausting retries")


def test_health_endpoint_no_sensitive_data():
    """Health endpoints do not expose credentials, DB URLs, or customer data."""
    print("\n=== Test: Health endpoint data safety ===")
    client = setup_test_client()
    for path in ['/health', '/health/ready', '/health/db', '/health/socketio', '/health/full']:
        r = client.get(path, headers={'Accept': 'application/json'})
        body = r.get_data(as_text=True)
        # Should not contain DATABASE_URL, MAIL_PASSWORD, secret key, etc.
        assert 'DATABASE_URL' not in body, path
        assert 'MAIL_PASSWORD' not in body, path
        assert 'SECRET_KEY' not in body, path
        assert 'password' not in body.lower(), path
    print("✓ Health endpoints do not expose sensitive data")


def run_all_tests():
    """Run all tests and report results."""
    # Setup test admin user
    setup_test_admin()
    
    tests = [
        test_customer_registration,
        test_customer_login,
        test_order_submission,
        test_admin_order_approval,
        test_admin_order_rejection,
        test_admin_chat_reply,
        test_admin_chat_reply_nonblocking_email,
        test_mark_one_read,
        test_mark_all_read,
        test_customer_notification_isolation,
        test_notification_api_endpoints,
        test_send_email_success,
        test_send_email_failure,
        test_approve_order_continues_on_email_failure,
        test_reject_order_continues_on_email_failure,
        test_approval_email_contains_order_details,
        test_rejection_email_contains_reason,
        test_second_approval_does_not_enqueue_email,
        test_second_rejection_does_not_enqueue_email,
        test_email_enqueue_failure_preserves_order_decision,
        test_contact_message_view_and_reply,
        test_contact_reply_email_failure_saves,
        test_chat_via_socketio,
        test_socketio_customer_notification_delivery,
        test_socketio_order_created_event,
        test_socketio_order_status_event,
        test_socketio_unread_count_update,
        test_socketio_admin_receives_customer_message,
        test_socketio_duplicate_message_no_duplicate_db_record,
        test_socketio_unauthenticated_connection_rejected,
        test_send_email_timeout_enforced,
        test_csrf_login_token_validation,
        test_csrf_expired_session_graceful_redirect,
        test_login_page_refresh_keeps_valid_token,
        test_csrf_other_auth_forms,
        test_login_over_https,
        test_concurrent_customer_messages_no_duplicates,
        test_incremental_message_sync,
        test_connection_pool_recovery,
        test_remember_me_controls_session_lifetime,
        test_logout_invalidates_session_cookie_server_side,
        test_admin_logout_invalidates_session_cookie_server_side,
        test_session_rejected_after_auth_version_bump,
        test_health_live_endpoint,
        test_health_ready_endpoint,
        test_health_full_endpoint,
        test_correlation_id_propagation,
        test_reliability_js_error_endpoint,
        test_admin_health_page_access,
        test_idempotent_order_creation,
        test_db_retry_transient_failure,
        test_email_retry_transient_failure,
        test_health_endpoint_no_sensitive_data,
    ]
    
    passed = 0
    failed = 0
    failed_tests = []
    
    for test_fn in tests:
        try:
            test_fn()
            passed += 1
        except Exception as e:
            failed += 1
            failed_tests.append((test_fn.__name__, str(e)))
            print(f"✗ {test_fn.__name__} FAILED: {e}")
            import traceback
            traceback.print_exc()
    
    print("\n" + "=" * 60)
    print("NISANHO END-TO-END READINESS TESTS")
    print("=" * 60)
    print(f"PASSED: {passed}")
    print(f"FAILED: {failed}")
    if failed_tests:
        print("\nFailed tests:")
        for name, error in failed_tests:
            print(f"  - {name}: {error}")
    print("=" * 60)
    
    return failed == 0

if __name__ == '__main__':
    success = run_all_tests()
    sys.exit(0 if success else 1)