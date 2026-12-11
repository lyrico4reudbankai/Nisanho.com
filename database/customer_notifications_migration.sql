-- Customer Notifications Migration
-- Run this against the Neon PostgreSQL database to add customer notification support.
-- All statements use IF NOT EXISTS to be safe for re-runs.

CREATE TABLE IF NOT EXISTS customer_notifications (
    id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(id),
    notification_type VARCHAR(50) NOT NULL DEFAULT 'new_message',
    notification_content TEXT NOT NULL,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    read_at TIMESTAMP NULL
);

CREATE INDEX IF NOT EXISTS IX_customer_notifications_customer_unread ON customer_notifications(customer_id, is_read);
CREATE INDEX IF NOT EXISTS IX_customer_notifications_created ON customer_notifications(created_at);

-- Verify
SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name;
