#!/usr/bin/env python3
"""Create or update the Nisanho production administrator (Neon PostgreSQL).

Secure by design:
- Fetches the production connection string via the Neon CLI into memory.
- NEVER prints the connection string, the password, or its hash.
- Password is entered via hidden getpass prompts in YOUR terminal
  (never via chat, arguments, environment, or files).
- Requires >= 16 characters and a matching confirmation.
- Pinned to the production project/branch; refuses if the target
  database does not look like the migrated production schema.
- Create-or-update for the ONE given email only; touches no other data.

Usage (run in your own terminal):
    .venv/bin/python3 create_production_admin.py Bankai@nisanho.com
    .venv/bin/python3 create_production_admin.py        # prompts for email
"""

import getpass
import os
import subprocess
import sys

PROJECT_ID = "soft-bonus-11974829"       # nisanho-production (clean project)
BRANCH_ID = "br-soft-sea-biwoaetx"       # production branch "main"
EXPECTED_TABLES = 9
MIN_PASSWORD_LEN = 16


def fetch_connection_string() -> str:
    out = subprocess.run(
        ["neon", "connection-string", BRANCH_ID,
         "--project-id", PROJECT_ID, "--pooled"],
        capture_output=True, text=True, check=True,
    )
    url = out.stdout.strip()
    if not url.startswith("postgresql://"):
        lines = [ln.strip() for ln in out.stdout.splitlines()
                 if ln.strip().startswith("postgresql://")]
        if not lines:
            raise RuntimeError("Could not obtain a PostgreSQL connection string from Neon CLI.")
        url = lines[-1]
    return url


def password_error(pw: str) -> str | None:
    """Pure validator (unit-testable). Returns an error message or None."""
    if len(pw) < MIN_PASSWORD_LEN:
        return f"The password must be at least {MIN_PASSWORD_LEN} characters."
    return None


def prompt_new_password() -> str:
    """Hidden prompts in the user's terminal. Raises ValueError on failure."""
    pw = getpass.getpass(f"New administrator password (at least {MIN_PASSWORD_LEN} characters): ")
    err = password_error(pw)
    if err:
        raise ValueError(err)
    confirm = getpass.getpass("Confirm administrator password: ")
    if pw != confirm:
        raise ValueError("The passwords do not match.")
    return pw


def scrub(text: str, *secrets: str) -> str:
    """Remove any secret occurrence from a message before printing."""
    for s in secrets:
        if s:
            text = text.replace(s, "***")
    return text


def main() -> int:
    if len(sys.argv) > 2:
        print("Usage: .venv/bin/python3 create_production_admin.py [admin-email]")
        return 2
    if len(sys.argv) == 2:
        email_in = sys.argv[1]
    else:
        email_in = input("Admin email (username): ")

    db_url = fetch_connection_string()
    # Set env BEFORE importing app (app reads DB_TYPE/DATABASE_URL at import).
    os.environ["DB_TYPE"] = "postgresql"
    os.environ["DATABASE_URL"] = db_url

    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import app as appmod

    password = ""
    try:
        if not appmod.is_using_postgresql():
            print("ERROR: app is not in PostgreSQL mode; refusing to continue.")
            return 1

        email = appmod.clean_text(email_in, 200).lower()
        if not appmod.EMAIL_RE.fullmatch(email):
            print("ERROR: Enter a valid administrator email address.")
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
        finally:
            conn.close()
        if n_tables != EXPECTED_TABLES:
            print(f"ERROR: expected {EXPECTED_TABLES} tables (migrated production), "
                  f"found {n_tables}. Refusing to write.")
            return 1

        existing = appmod.get_admin_user(email)
        action = "updated" if existing else "created"

        # Hidden password entry in the user's terminal (never through chat).
        password = prompt_new_password()
        pw_hash = appmod.generate_password_hash(password)
        password = ""  # drop plaintext reference promptly

        conn = appmod.get_db_connection()
        try:
            cur = conn.cursor()
            if existing:
                cur.execute(
                    """
                    UPDATE admin_users
                    SET password_hash=%s, is_active=TRUE, updated_at=NOW()
                    WHERE LOWER(email)=LOWER(%s)
                    """,
                    (pw_hash, email),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO admin_users
                        (email, password_hash, full_name, is_active, created_at, updated_at)
                    VALUES (%s, %s, 'Administrator', TRUE, NOW(), NOW())
                    """,
                    (email, pw_hash),
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        # Verify without exposing anything sensitive.
        after = appmod.get_admin_user(email)
        if not after:
            print("ERROR: verification failed; admin row not found after write.")
            return 1
        is_active = after["is_active"] if isinstance(after, dict) else after[3]
        print(f"SUCCESS: production admin {action} for {email} "
              f"(is_active={bool(is_active)}).")
        print("Store that password in a password manager. Login: /admin/login")
        return 0
    except ValueError as exc:
        # Validation errors only; messages never contain the password.
        print(f"ERROR: {scrub(str(exc), db_url, password)}")
        return 1
    except Exception as exc:  # keep output free of credentials
        print(f"ERROR: {type(exc).__name__}: {scrub(str(exc), db_url, password)}")
        return 1


if __name__ == "__main__":
    sys.exit(main())