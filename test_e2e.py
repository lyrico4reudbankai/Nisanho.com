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

# Test utilities
TEST_ADMIN_EMAIL = 'test_admin@nisanho.com'
TEST_ADMIN_PASSWORD = 'TestAdminPass123!'

def setup_test_admin():
    """Create a test admin user if not exists."""
    conn = get_db_connection()
    try:
        cur = conn.cursor()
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
    resp = client.post('/api/orders', json={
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
        cur = conn.cursor()
        cur.execute(
            _translate_query("""
                SELECT id FROM customer_notifications
                WHERE customer_id = (SELECT id FROM dbo.customers WHERE email = ?)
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
        cur = conn.cursor()
        cur.execute(
            _translate_query("""
                SELECT id, is_read FROM customer_notifications
                WHERE customer_id = (SELECT id FROM dbo.customers WHERE email = ?)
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
        cur = conn.cursor()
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
        cur = conn.cursor()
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
        cur = conn.cursor()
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
        cur = conn.cursor()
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
        cur = conn.cursor()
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
        cur = conn.cursor()
        cur.execute(
            _translate_query("SELECT status FROM dbo.orders WHERE id = ?"),
            (order_id,)
        )
        order = cur.fetchone()
        assert order['status'] == 'rejected', f"Order status: {order['status']}"
    finally:
        conn.close()
    
    print("✓ Order rejection continues and creates notification even when email fails")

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
        test_mark_one_read,
        test_mark_all_read,
        test_customer_notification_isolation,
        test_notification_api_endpoints,
        test_send_email_success,
        test_send_email_failure,
        test_approve_order_continues_on_email_failure,
        test_reject_order_continues_on_email_failure,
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