#!/usr/bin/env python3
"""
Migration: Add pricing_unit column and correct Bezerro price data.
- Adds pricing_unit VARCHAR(20) DEFAULT 'per_kg' (idempotent via IF NOT EXISTS)
- Corrects Bezerro rows where price was stored as per_head_usd / 15 (arroba):
  CEPEA publishes Bezerro per head, not per arroba.
  Correction factor: multiply by 15 / 220 to get true per-kg value.
  Only corrects rows where price_per_kg_usd > 10 (clearly inflated).
- Sets pricing_unit = 'per_head' on corrected Bezerro rows as metadata.
"""
import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.environ.get("DATABASE_URL")

ARROBA_KG = 15.0
NELORE_CALF_KG = 220.0
CORRECTION_FACTOR = ARROBA_KG / NELORE_CALF_KG  # 0.06818...


def migrate():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        print("[1/2] Adding pricing_unit column (if not exists)...")
        cur.execute("""
            ALTER TABLE cattle_prices
            ADD COLUMN IF NOT EXISTS pricing_unit VARCHAR(20) DEFAULT 'per_kg'
        """)
        conn.commit()
        print("  Done.")

        print("[2/2] Correcting Bezerro price_per_kg_usd and price_per_kg_local...")
        cur.execute("""
            UPDATE cattle_prices
            SET price_per_kg_usd   = price_per_kg_usd   * %s,
                price_per_kg_local = price_per_kg_local * %s,
                pricing_unit = 'per_head'
            WHERE country = 'BR'
              AND livestock_class ILIKE '%%ezerro%%'
              AND pricing_unit != 'per_head'
              AND price_per_kg_usd > 10
        """, (CORRECTION_FACTOR, CORRECTION_FACTOR))
        updated = cur.rowcount
        conn.commit()
        print(f"  Corrected {updated} Bezerro rows (factor {CORRECTION_FACTOR:.5f}).")

        print("\npricing_unit migration complete!")

    except Exception as e:
        conn.rollback()
        print(f"Migration failed: {e}")
        raise
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    migrate()
