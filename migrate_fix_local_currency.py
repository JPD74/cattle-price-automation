#!/usr/bin/env python3
"""
Migration: Fix local_currency for pre-2025 historical AR and AU records.
backfill_historical.py:137 hardcoded the string literal "USD" instead of
using the `currency` variable (which was 'ARS' for AR and 'AUD' for AU).
This migration patches the data in-place. Idempotent.
"""
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ.get("DATABASE_URL")


def migrate():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        print("[1/2] Fixing AR historical records (USD -> ARS)...")
        cur.execute("""
            UPDATE cattle_prices
            SET local_currency = 'ARS'
            WHERE country = 'AR'
              AND data_source LIKE '%Historical%'
              AND local_currency = 'USD'
        """)
        ar_count = cur.rowcount
        conn.commit()
        print(f"  Updated {ar_count} AR records.")

        print("[2/2] Fixing AU historical records (USD -> AUD)...")
        cur.execute("""
            UPDATE cattle_prices
            SET local_currency = 'AUD'
            WHERE country = 'AU'
              AND data_source LIKE '%Historical%'
              AND local_currency = 'USD'
        """)
        au_count = cur.rowcount
        conn.commit()
        print(f"  Updated {au_count} AU records.")

        print("\nCurrency label migration complete!")

    except Exception as e:
        conn.rollback()
        print(f"Migration failed: {e}")
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    migrate()
