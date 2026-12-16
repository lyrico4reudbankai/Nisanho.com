-- Contact Message Replies Migration (PostgreSQL / Neon)
-- Safe & additive: creates the table only if missing; never modifies existing data.
-- Fixes HTTP 500 on admin View Message / Reply (table was missing in PostgreSQL schema).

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
