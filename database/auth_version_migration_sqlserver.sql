-- auth_version migration (SQL Server)
-- Adds a per-account session version so logout and password changes can
-- invalidate existing session cookies server-side. Additive only: safe to
-- re-run, does not modify or delete existing data.
IF COL_LENGTH('dbo.customers', 'auth_version') IS NULL
    ALTER TABLE dbo.customers ADD auth_version INT NOT NULL DEFAULT 0;
GO
IF COL_LENGTH('dbo.admin_users', 'auth_version') IS NULL
    ALTER TABLE dbo.admin_users ADD auth_version INT NOT NULL DEFAULT 0;
GO