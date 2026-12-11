-- Customer Notifications Migration (MariaDB / MySQL)
-- Run this against the deployed nisanho_db database to add customer notification support.
-- All statements use IF NOT EXISTS to be safe for re-runs.

CREATE TABLE IF NOT EXISTS customer_notifications (
    id INT AUTO_INCREMENT PRIMARY KEY,
    customer_id INT NOT NULL,
    notification_type VARCHAR(50) NOT NULL DEFAULT 'new_message',
    notification_content TEXT NOT NULL,
    is_read TINYINT(1) NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    read_at DATETIME NULL,
    CONSTRAINT FK_customer_notifications_customer FOREIGN KEY (customer_id) REFERENCES customers(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX IF NOT EXISTS IX_customer_notifications_customer_unread ON customer_notifications(customer_id, is_read);
CREATE INDEX IF NOT EXISTS IX_customer_notifications_created ON customer_notifications(created_at);

-- Verify
SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name;