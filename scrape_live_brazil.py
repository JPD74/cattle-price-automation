#!/usr/bin/env python3
"""
Live Brazil cattle price scraper - CEPEA/ESALQ
Scrapes the Brazilian (Portuguese) CEPEA indicator pages.
Extracts both BRL and USD prices per arroba (15 kg) from the same table.
Sources: cepea.org.br/br/indicador/boi-gordo.aspx (Fed Cattle)
         cepea.org.br/br/indicador/bezerro.aspx    (Calf)
"""
import os
import re
import psycopg
import requests
from datetime import datetime
from bs4 import BeautifulSoup

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

ARROBA_KG = 15.0
NELORE_CALF_KG = 220.0


def parse_brazilian_number(text):
    """Parse Brazilian number format: '3.420,24' -> 3420.24"""
    text = text.strip().replace("R$", "").replace("US$", "").replace("$", "")
    # Remove thousand separator (.) then replace decimal separator (,) with .
    text = text.replace(".", "").replace(",", ".")
    try:
        return float(text)
    except ValueError:
        return None


def scrape_indicator(slug, class_name, weight_category, divisor=ARROBA_KG, pricing_unit="per_kg"):
    """
    Scrape a single CEPEA indicator page.
    slug: e.g. 'boi-gordo' or 'bezerro'
    class_name: e.g. 'Boi Gordo (Fed Cattle)' or 'Bezerro (Calf)'
    Returns list of record dicts.
    """
    urls = [
        f"https://cepea.org.br/br/indicador/{slug}.aspx",
    ]

    r = None
    for url in urls:
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            if r.status_code == 200:
                print(f"  Fetched {slug}: {url}")
                break
            else:
                print(f"  {url} status {r.status_code}")
                r = None
        except Exception as e:
            print(f"  {url} failed: {e}")
            r = None

    if not r or r.status_code != 200:
        print(f"  Failed to fetch {slug}")
        return []

    soup = BeautifulSoup(r.text, "html.parser")

    # Find the spot price table
    table = soup.find("table", {"id": "imagenet-indicador1"})
    if not table:
        # Fallback: any table with Valor R$ or Valor US$
        for t in soup.find_all("table"):
            txt = t.get_text()
            if "Valor R$" in txt or "Valor US$" in txt:
                table = t
                break

    if not table:
        print(f"  No price table found for {slug}")
        return []

    rows = table.find_all("tr")
    records = []

    for row in rows[1:]:  # Skip header
        cells = row.find_all("td")
        if len(cells) >= 5:
            try:
                date_text = cells[0].get_text(strip=True)
                brl_text = cells[1].get_text(strip=True)
                usd_text = cells[4].get_text(strip=True)

                # Parse date DD/MM/YYYY
                try:
                    price_date = datetime.strptime(date_text, "%d/%m/%Y").strftime("%Y-%m-%d")
                except ValueError:
                    continue

                brl_arroba = parse_brazilian_number(brl_text)
                usd_arroba = parse_brazilian_number(usd_text)

                if brl_arroba is None or usd_arroba is None:
                    continue

                brl_kg = round(brl_arroba / divisor, 4)
                usd_kg = round(usd_arroba / divisor, 4)

                records.append({
                    "date": price_date,
                    "class_name": class_name,
                    "weight_category": weight_category,
                    "brl_per_arroba": brl_arroba,
                    "usd_per_arroba": usd_arroba,
                    "brl_per_kg": brl_kg,
                    "usd_per_kg": usd_kg,
                    "pricing_unit": pricing_unit,
                })
            except (ValueError, IndexError):
                continue

    print(f"  Scraped {len(records)} rows for {slug}")
    return records


def upload_to_database(records):
    if not records:
        print("No records to upload")
        return

    db_url = os.environ.get("DATABASE_URL")
    if not db_url:
        print("ERROR: DATABASE_URL not set")
        return

    try:
        conn = psycopg.connect(db_url, sslmode="disable")
        cur = conn.cursor()
        uploaded = 0
        skipped = 0

        # Only upload the latest record per class
        # records are already ordered by date desc from the table
        latest_by_class = {}
        for r in records:
            cls = r["class_name"]
            if cls not in latest_by_class:
                latest_by_class[cls] = r

        for livestock_class, rec in latest_by_class.items():
            region = "Sao Paulo"  # CEPEA indicators are São Paulo state

            try:
                cur.execute("""
                    INSERT INTO cattle_prices
                    (country, region, livestock_class, weight_category,
                     price_per_kg_local, price_per_kg_usd, local_currency,
                     data_source, timestamp, pricing_unit)
                    VALUES ('BR', %s, %s, %s, %s, %s, 'BRL',
                            'CEPEA/ESALQ', %s, %s)
                    ON CONFLICT DO NOTHING
                """, (region, livestock_class, rec["weight_category"],
                      rec["brl_per_kg"], rec["usd_per_kg"], rec["date"],
                      rec["pricing_unit"]))

                if cur.rowcount > 0:
                    uploaded += 1
                    print(f"  {livestock_class} ({region}): BRL {rec['brl_per_kg']}/kg = USD {rec['usd_per_kg']}/kg")
                else:
                    skipped += 1
            except Exception as e:
                print(f"  DB error for {livestock_class}: {e}")

        conn.commit()
        print(f"BR LIVE: {uploaded} uploaded, {skipped} skipped")
        cur.close()
        conn.close()
    except Exception as e:
        print(f"ERROR: {e}")


if __name__ == "__main__":
    print("=" * 50)
    print("BRAZIL LIVE SCRAPER - CEPEA/ESALQ")
    print("Source: cepea.org.br/br/indicador/")
    print("=" * 50)

    all_records = []

    # Boi Gordo (Fed Cattle)
    all_records += scrape_indicator("boi-gordo", "Boi Gordo (Fed Cattle)", "450-550kg")

    # Bezerro (Calf)
    all_records += scrape_indicator(
        "bezerro", "Bezerro (Calf)", "200-280kg",
        divisor=NELORE_CALF_KG, pricing_unit="per_head"
    )

    upload_to_database(all_records)
