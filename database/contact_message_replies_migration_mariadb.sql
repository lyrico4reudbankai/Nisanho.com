-- Contact Message Replies Migration (MariaDB / MySQL)
-- Run against the deployed nisanho_db database. Does not delete or modify existing data.
-- Adds admin reply functionality for customer contact messages.

CREATE TABLE IF NOT EXISTS contact_message_replies (
    id INT AUTO_INCREMENT PRIMARY KEY,
    contact_message_id INT NOT NULL,
    admin_id INT NOT NULL,
    reply_content TEXT NOT NULL,
    email_sent TINYINT(1) NOT NULL DEFAULT 0,
    email_error TEXT NULL,
    email_sent_at DATETIME NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT FK_contact_message_replies_contact FOREIGN KEY (contact_message_id) REFERENCES contact_messages(id),
    CONSTRAINT FK_contact_message_replies_admin FOREIGN KEY (admin_id) REFERENCES admin_users(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX IF NOT EXISTS IX_contact_message_replies_contact ON contact_message_replies(contact_message_id);
CREATE INDEX IF NOT EXISTS IX_contact_message_replies_admin ON contact_message_replies(admin_id);
CREATE INDEX IF NOT EXISTS IX_contact_message_replies_created ON contact_message_replies(created_at);

-- Verify
SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name;