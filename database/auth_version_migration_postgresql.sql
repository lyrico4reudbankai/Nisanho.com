-- auth_version migration (PostgreSQL / Neon)
-- Adds a per-account session version so logout and password changes can
-- invalidate existing session cookies server-side. Additive only: safe to
-- re-run, does not modify or delete existing data.
ALTER TABLE customers ADD COLUMN IF NOT EXISTS auth_version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE admin_users ADD COLUMN IF NOT EXISTS auth_version INTEGER NOT NULL DEFAULT 0;