#!/usr/bin/env python3
"""
Migration: Phase 1A Schema Robustness
- Adds composite unique index on cattle_prices to prevent duplicates
- Checks for existing duplicates before adding constraint
- Idempotent: safe to run multiple times
"""
import os
import psycopg2

DATABASE_URL = os.environ.get("DATABASE_URL")


def migrate():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        print("[1/2] Checking for existing duplicates in cattle_prices...")
        cur.execute("""
            SELECT country, livestock_class, COALESCE(region, ''), timestamp::date, data_source, COUNT(*)
            FROM cattle_prices
            GROUP BY country, livestock_class, COALESCE(region, ''), timestamp::date, data_source
            HAVING COUNT(*) > 1
            ORDER BY timestamp::date DESC
        """)
        duplicates = cur.fetchall()
        if duplicates:
            print(f"  WARNING: Found {len(duplicates)} duplicate sets")
            for row in duplicates:
                print(f"    {row[0]} | {row[1]} | {row[2]} | {row[3]} | {row[4]} | {row[5]} rows")
            print("  Please deduplicate manually before running this migration.")
            print("  Migration aborted to avoid data loss.")
            return
        else:
            print("  No duplicates found. Safe to proceed.")

        print("[2/2] Adding composite unique index...")
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_cattle_prices_composite
            ON cattle_prices (country, livestock_class, COALESCE(region, ''), timestamp, data_source)
        """)
        conn.commit()
        print("  Composite unique index created successfully.")

        print("\nPhase 1A migration complete!")

    except Exception as e:
        conn.rollback()
        print(f"Migration failed: {e}")
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    migrate()
