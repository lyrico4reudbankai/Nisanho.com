-- Safe additive migration for admin notification system (MariaDB / MySQL)
-- Run against the deployed nisanho_db database. Does not delete or modify existing data.

CREATE TABLE IF NOT EXISTS admin_notifications (
    id INT AUTO_INCREMENT PRIMARY KEY,
    admin_id INT NOT NULL,
    customer_id INT NOT NULL,
    message_id INT NOT NULL,
    notification_type VARCHAR(50) NOT NULL DEFAULT 'new_message',
    notification_content TEXT NOT NULL,
    is_read TINYINT(1) NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    read_at DATETIME NULL,
    CONSTRAINT FK_admin_notifications_admin FOREIGN KEY (admin_id) REFERENCES admin_users(id),
    CONSTRAINT FK_admin_notifications_customer FOREIGN KEY (customer_id) REFERENCES customers(id),
    CONSTRAINT FK_admin_notifications_message FOREIGN KEY (message_id) REFERENCES chat_messages(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX IF NOT EXISTS IX_admin_notifications_admin_unread ON admin_notifications(admin_id, is_read);
CREATE INDEX IF NOT EXISTS IX_admin_notifications_created ON admin_notifications(created_at);
