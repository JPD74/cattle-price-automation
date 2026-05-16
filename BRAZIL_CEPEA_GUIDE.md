# Brazil CEPEA Cattle Price Scraping Guide

> **Scope**: Phase 1A — Production-ready documentation for the CEPEA/ESALQ Brazil feed.
> **Canonical source**: `cepea.org.br/br/indicador/` (Portuguese site, **not** the English `/en/indicator/` pages).

---

## 1. Data Sources

| Indicator | URL Slug | Status | What It Contains |
|---|---|---|---|
| **Boi Gordo** (Fed Cattle) | `cepea.org.br/br/indicador/boi-gordo.aspx` | Active | 15 daily rows of spot price data |
| **Bezerro** (Calf) | `cepea.org.br/br/indicador/bezerro.aspx` | Active | 15 daily rows of spot price data |
| Vaca Gorda | `.../vaca-gorda.aspx` | Empty template | No data tables — **not scrapable** |
| Novilho | `.../novilho.aspx` | Empty template | No data tables — **not scrapable** |

**Important**: Use the bare domain `cepea.org.br`. The `www.` subdomain returns **HTTP 403 / Cloudflare challenge**.

---

## 2. Table Structure

The spot price table is identified by ID `#imagenet-indicador1`. Fallback: any `<table>` containing the text `Valor R$` or `Valor US$`.

| Column | Header | Content | Format |
|---|---|---|---|
| 0 | *(date)* | Observation date | `DD/MM/YYYY` |
| 1 | `Valor R$*` | Price in BRL per **arroba** | Brazilian number: `3.420,24` |
| 2 | `Var./Dia` | Daily variation | Percentage |
| 3 | `Var./Mês` | Monthly variation | Percentage |
| 4 | `Valor US$*` | Price in USD per **arroba** | Brazilian number: `67,24` |

**Note**: `*` indicates "Valor à vista por arroba de 15 kg, sem Funrural" (cash price per 15 kg arroba, excluding Funrural tax).

---

## 3. Unit Conversions

### Source unit
- **1 arroba** = **15 kg** of carcass weight
- Prices are quoted **per arroba**, not per kg

### Conversion to per-kg price
```
price_per_kg = price_per_arroba / 15
```

**Example**:
- BRL: R$ 347.25/arroba → R$ 347.25 / 15 = **R$ 23.15/kg**
- USD: $67.24/arroba → $67.24 / 15 = **$4.48/kg**

### Why no FX conversion is needed for USD
The Portuguese site already displays both BRL and USD side-by-side in the same table. The USD value is extracted directly from Column 4. This eliminates FX-rate inconsistency for the Brazil feed.

**Stored fields**:
- `price_per_kg_local` = BRL/kg (from Column 1)
- `price_per_kg_usd` = USD/kg (from Column 4)
- `local_currency` = `'BRL'`

---

## 4. Number Formatting

Brazil uses the opposite convention from English:
- `.` = thousands separator
- `,` = decimal separator

**Parsing rule** (as implemented in `scrape_live_brazil.py:parse_brazilian_number`):
1. Strip whitespace and currency symbols (`R$`, `US$`, `$`)
2. Remove all `.` characters
3. Replace `,` with `.`
4. Parse as float

**Examples**:
| Raw text | Parsed value |
|---|---|
| `3.420,24` | `3420.24` |
| `347,25` | `347.25` |
| `R$ 67,24` | `67.24` |

---

## 5. Scraping Configuration

### Headers
Use **minimal headers only**:
```python
HEADERS = {
    "User-Agent": "Mozilla/5.0 ...",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}
```

**Do NOT include**:
- `Sec-Fetch-*` headers
- `Accept-Encoding: br` (Brotli)
- Cookie/session pre-fetch

These trigger Cloudflare bot detection on the CEPEA domain.

### Request pattern
```python
r = requests.get(url, headers=HEADERS, timeout=30)
```

- Direct GET works reliably — no session or cookie jar needed
- Pages return clean HTML — no JavaScript rendering required

### Anti-scraping status
- Bare domain (`cepea.org.br`) is accessible with minimal headers
- `www.cepea.org.br` returns 403/Cloudflare challenge
- No evidence of rate limiting or CAPTCHA on the bare domain
- **Recommendation**: keep requests polite, do not rotate User-Agents aggressively

---

## 6. Database Insertion

### Deduplication
Use `INSERT ... ON CONFLICT DO NOTHING` against the composite unique index:
```sql
CREATE UNIQUE INDEX idx_cattle_prices_composite
ON cattle_prices (country, livestock_class, COALESCE(region, ''), timestamp, data_source);
```

### Insert pattern
```python
cur.execute("""
    INSERT INTO cattle_prices
    (country, region, livestock_class, weight_category,
     price_per_kg_local, price_per_kg_usd, local_currency,
     data_source, timestamp)
    VALUES ('BR', %s, %s, %s, %s, %s, 'BRL', 'CEPEA/ESALQ', %s)
    ON CONFLICT DO NOTHING
""", (region, livestock_class, weight_category,
      brl_per_kg, usd_per_kg, price_date))
```

**Region**: Currently hardcoded as `'Sao Paulo'` because the CEPEA indicator pages publish São Paulo state spot prices.

**Weight categories**:
- Boi Gordo: `'450-550kg'`
- Bezerro: `'200-280kg'`

---

## 7. Verification Checklist

After running the scraper:

- [ ] `boi-gordo` page returns 200 with 15 rows
- [ ] `bezerro` page returns 200 with 15 rows
- [ ] Both BRL and USD values parse without `None`
- [ ] `price_per_kg_local` is roughly 20–25 BRL/kg (sanity check)
- [ ] `price_per_kg_usd` is roughly 4–5 USD/kg (sanity check)
- [ ] Running twice produces 0 new inserts, 2 skipped (dedup works)
- [ ] No duplicate rows in DB for same `(country, class, region, date, source)`

---

## 8. Known Limitations

| Limitation | Detail |
|---|---|
| Only 2 indicators | Vaca Gorda and Novilho pages exist but return empty templates. No price tables. |
| Single region | Both indicators publish São Paulo state prices only. No regional breakdown via web scraping. |
| Cloudflare risk | If CEPEA changes DNS/Cloudflare config, the bare domain could also become blocked. |
| Static weight categories | Weight ranges are hardcoded assumptions. CEPEA does not publish per-head weight data on the indicator pages. |

---

*Last updated: 2026-05-06 (Phase 1A)*
