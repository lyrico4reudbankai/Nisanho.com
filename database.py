"""Database connection module for MariaDB using PyMySQL and python-dotenv."""

import os
import logging

from dotenv import load_dotenv
import pymysql

load_dotenv()

logger = logging.getLogger(__name__)


def get_mariadb_connection():
    """
    Create and return a reusable MariaDB database connection using environment variables.

    Supports both new DB_* variables and legacy MARIADB_* variables.
    DB_* variables take precedence if set.

    Environment variables (new):
        DB_HOST     - Database host (default: 127.0.0.1)
        DB_PORT     - Database port (default: 3306)
        DB_USER     - Database username
        DB_PASSWORD - Database password
        DB_NAME     - Database name

    Environment variables (legacy):
        MARIADB_HOST, MARIADB_PORT, MARIADB_USERNAME,
        MARIADB_PASSWORD, MARIADB_DATABASE

    Returns:
        pymysql.connections.Connection: An active MariaDB connection object.

    Raises:
        RuntimeError: If required credentials are missing.
        pymysql.MySQLError: If the connection fails.
    """
    host = os.getenv("DB_HOST", os.getenv("MARIADB_HOST", "127.0.0.1"))
    port = int(os.getenv("DB_PORT", os.getenv("MARIADB_PORT", "3306")))
    database = os.getenv("DB_NAME", os.getenv("MARIADB_DATABASE"))
    username = os.getenv("DB_USER", os.getenv("MARIADB_USERNAME"))
    password = os.getenv("DB_PASSWORD", os.getenv("MARIADB_PASSWORD"))

    if not database:
        raise RuntimeError(
            "DB_NAME (or MARIADB_DATABASE) is not set. "
            "Please configure it in your .env file."
        )
    if not username:
        raise RuntimeError(
            "DB_USER (or MARIADB_USERNAME) is not set. "
            "Please configure it in your .env file."
        )
    if not password:
        raise RuntimeError(
            "DB_PASSWORD (or MARIADB_PASSWORD) is not set. "
            "Please configure it in your .env file."
        )

    try:
        conn = pymysql.connect(
            host=host,
            port=port,
            database=database,
            user=username,
            password=password,
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=False,
            connect_timeout=int(os.getenv("SQL_CONNECTION_TIMEOUT", "10")),
        )
        return conn
    except pymysql.MySQLError as err:
        logger.error(f"MariaDB connection failed: {err}")
        raise


def test_connection():
    """
    Test the MariaDB connection by executing SELECT VERSION().

    Returns:
        tuple: (success: bool, version: str|None, error: str|None)
    """
    conn = None
    try:
        conn = get_mariadb_connection()
        with conn.cursor() as cursor:
            cursor.execute("SELECT VERSION() AS version")
            row = cursor.fetchone()
            version = row["version"] if row else None
        return True, version, None
    except RuntimeError as err:
        return False, None, str(err)
    except pymysql.MySQLError as err:
        return False, None, str(err)
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    success, version, error = test_connection()
    if success:
        print(f"[SUCCESS] Connected to MariaDB version: {version}")
    else:
        print(f"[FAILED] Could not connect to MariaDB: {error}")