"""Test script to verify MariaDB connection using PyMySQL and python-dotenv."""

import os
import sys
import logging

from dotenv import load_dotenv
import pymysql

# Load environment variables from .env file
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


def test_connection():
    """
    Test the MariaDB connection by executing SELECT VERSION().

    Returns:
        bool: True if connection successful, False otherwise.
    """
    conn = None
    try:
        host = os.getenv("MARIADB_HOST", "127.0.0.1")
        port = int(os.getenv("MARIADB_PORT", "3306"))
        database = os.getenv("MARIADB_DATABASE", "school_db")
        username = os.getenv("MARIADB_USERNAME", "workbench")
        password = os.getenv("MARIADB_PASSWORD")

        if not password:
            logger.error("MARIADB_PASSWORD is not set in .env file")
            return False

        logger.info(f"Connecting to MariaDB at {host}:{port}/{database} as {username}...")
        conn = pymysql.connect(
            host=host,
            port=port,
            database=database,
            user=username,
            password=password,
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=False,
            connect_timeout=10,
        )

        with conn.cursor() as cursor:
            cursor.execute("SELECT VERSION() AS version")
            row = cursor.fetchone()
            version = row["version"] if row else "unknown"
            logger.info(f"[SUCCESS] Connected to MariaDB version: {version}")

            # Also list tables in the database
            cursor.execute("SHOW TABLES")
            tables = cursor.fetchall()
            if tables:
                # Get the actual database name from the connection
                db_name = database
                table_names = [list(t.values())[0] for t in tables]
                logger.info(f"Tables in {db_name}: {table_names}")
            else:
                logger.info(f"No tables found in {database} (database is empty)")

        return True

    except pymysql.MySQLError as err:
        logger.error(f"[FAILED] MariaDB connection error: {err}")
        return False
    except Exception as err:
        logger.error(f"[FAILED] Unexpected error: {err}")
        return False
    finally:
        if conn:
            conn.close()
            logger.debug("Database connection closed.")


if __name__ == "__main__":
    success = test_connection()
    if success:
        print("\n" + "=" * 50)
        print("DATABASE CONNECTION TEST: PASSED")
        print("=" * 50)
        sys.exit(0)
    else:
        print("\n" + "=" * 50)
        print("DATABASE CONNECTION TEST: FAILED")
        print("=" * 50)
        sys.exit(1)