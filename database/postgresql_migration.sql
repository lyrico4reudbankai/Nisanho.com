-- =====================================================================
-- Nisanho Logistics - PostgreSQL / Neon Migration Schema
-- =====================================================================
-- Run this script against your Neon PostgreSQL database to create all tables.
-- Safe to re-run: uses CREATE TABLE IF NOT EXISTS. Does not delete data.
-- =====================================================================

-- Customers table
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
);

-- Orders table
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
);

-- Admin users table
CREATE TABLE IF NOT EXISTS admin_users (
    id SERIAL PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    full_name TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    auth_version INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Admin audit log
CREATE TABLE IF NOT EXISTS admin_audit_log (
    id SERIAL PRIMARY KEY,
    admin_email TEXT NOT NULL,
    action TEXT NOT NULL,
    order_id INTEGER NULL,
    details TEXT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Contact messages
CREATE TABLE IF NOT EXISTS contact_messages (
    id SERIAL PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL,
    subject TEXT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Conversations
CREATE TABLE IF NOT EXISTS conversations (
    id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(id),
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_message_at TIMESTAMP NULL,
    UNIQUE(customer_id)
);

-- Chat messages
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
);

-- Admin notifications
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
);

-- Customer notifications
CREATE TABLE IF NOT EXISTS customer_notifications (
    id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(id),
    notification_type TEXT NOT NULL DEFAULT 'new_message',
    notification_content TEXT NOT NULL,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    read_at TIMESTAMP NULL
);

-- Email notification queue: durable queue for outbound emails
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
);

CREATE INDEX IF NOT EXISTS IX_email_notifications_status_retry ON email_notifications(status, next_retry_at);
CREATE INDEX IF NOT EXISTS IX_email_notifications_created ON email_notifications(created_at);

-- Indexes (safe to re-add)
CREATE INDEX IF NOT EXISTS IX_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS IX_orders_email ON orders(email);
CREATE INDEX IF NOT EXISTS IX_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS IX_orders_submission_date ON orders(submission_date DESC);
CREATE INDEX IF NOT EXISTS IX_customers_email ON customers(email);
CREATE INDEX IF NOT EXISTS IX_chat_messages_conversation_created ON chat_messages(conversation_id, created_at);
CREATE INDEX IF NOT EXISTS IX_chat_messages_unread ON chat_messages(conversation_id, is_read, sender_role);
CREATE INDEX IF NOT EXISTS IX_chat_messages_unread_global ON chat_messages(sender_role, is_read);
CREATE INDEX IF NOT EXISTS IX_chat_messages_conversation_id ON chat_messages(conversation_id, id);
CREATE INDEX IF NOT EXISTS IX_admin_notifications_admin_unread ON admin_notifications(admin_id, is_read);
CREATE INDEX IF NOT EXISTS IX_admin_notifications_created ON admin_notifications(created_at);
CREATE INDEX IF NOT EXISTS IX_customer_notifications_customer_unread ON customer_notifications(customer_id, is_read);
CREATE INDEX IF NOT EXISTS IX_customer_notifications_created ON customer_notifications(created_at);

-- Contact message replies (admin replies to public contact-form messages)
CREATE TABLE IF NOT EXISTS contact_message_replies (
    id SERIAL PRIMARY KEY,
    contact_message_id INTEGER NOT NULL REFERENCES contact_messages(id),
    admin_id INTEGER NOT NULL REFERENCES admin_users(id),
    reply_content TEXT NOT NULL,
    email_sent BOOLEAN NOT NULL DEFAULT FALSE,
    email_error TEXT NULL,
    email_sent_at TIMESTAMP NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS IX_contact_message_replies_contact ON contact_message_replies(contact_message_id);
CREATE INDEX IF NOT EXISTS IX_contact_message_replies_admin ON contact_message_replies(admin_id);
CREATE INDEX IF NOT EXISTS IX_contact_message_replies_created ON contact_message_replies(created_at);

-- Verify all tables exist
SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name;
