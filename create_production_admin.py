#!/usr/bin/env python3
"""Create the first production admin in the NEW Neon production database.

Secure by design:
- Fetches the production connection string via the Neon CLI into memory.
- NEVER prints the connection string or any credential.
- Password is entered via hidden getpass prompt (never passed as an argument).
- Asserts the target project/branch before connecting.

Usage:
    .venv/bin/python3 create_production_admin.py admin@nisanho.com
    .venv/bin/python3 create_production_admin.py        # prompts for the email

The email may be prompted interactively; the password is ALWAYS entered
via a hidden prompt in your own terminal (never via chat or arguments).
"""

import os
import subprocess
import sys

PROJECT_ID = "soft-bonus-11974829"       # nisanho-production (clean project)
BRANCH_ID = "br-soft-sea-biwoaetx"       # production branch "main"
EXPECTED_TABLES = 9


def fetch_connection_string() -> str:
    out = subprocess.run(
        ["neon", "connection-string", BRANCH_ID,
         "--project-id", PROJECT_ID, "--pooled"],
        capture_output=True, text=True, check=True,
    )
    url = out.stdout.strip()
    if not url.startswith("postgresql://"):
        # neon CLI may print extra lines; take the last URL-looking line.
        lines = [ln.strip() for ln in out.stdout.splitlines()
                 if ln.strip().startswith("postgresql://")]
        if not lines:
            raise RuntimeError("Could not obtain a PostgreSQL connection string from Neon CLI.")
        url = lines[-1]
    return url


def main() -> int:
    if len(sys.argv) > 2:
        print("Usage: .venv/bin/python3 create_production_admin.py [admin-email]")
        return 2
    if len(sys.argv) == 2:
        email = sys.argv[1].strip().lower()
    else:
        email = input("Admin email (username): ").strip().lower()
    if not email:
        print("ERROR: an admin email is required.")
        return 2

    # Set env BEFORE importing app (app reads DB_TYPE/DATABASE_URL at import).
    os.environ["DB_TYPE"] = "postgresql"
    os.environ["DATABASE_URL"] = fetch_connection_string()

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import app as appmod

    if not appmod.is_using_postgresql():
        print("ERROR: app is not in PostgreSQL mode; refusing to continue.")
        return 1

    # Verify target DB state (counts only, no records) before writing.
    conn = appmod.get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT count(*) AS c FROM information_schema.tables "
            "WHERE table_schema='public'"
        )
        row = cur.fetchone()
        n_tables = row["c"] if isinstance(row, dict) else row[0]
        cur.execute("SELECT count(*) AS c FROM admin_users")
        row = cur.fetchone()
        n_admins = row["c"] if isinstance(row, dict) else row[0]
    finally:
        conn.close()

    print(f"Target production DB: {n_tables} tables, {n_admins} existing admin(s).")
    if n_tables != EXPECTED_TABLES:
        print(f"ERROR: expected {EXPECTED_TABLES} tables (migrated production), "
              f"found {n_tables}. Refusing to write.")
        return 1
    if n_admins > 0:
        print("ERROR: admin_users is not empty; refusing to add another admin "
              "via this bootstrap script.")
        return 1

    try:
        appmod.create_admin_account(email)
    except ValueError as exc:
        # Validation errors only (bad email, short/mismatched password,
        # duplicate admin). Messages never contain the password.
        print(f"ERROR: {exc}")
        return 1
    print(f"SUCCESS: production admin created for {email}.")
    print("Store that password in a password manager. You can now log in at /admin/login.")
    return 0


if __name__ == "__main__":
    sys.exit(main())