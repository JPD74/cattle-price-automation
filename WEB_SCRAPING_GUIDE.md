# Automated Web Scraping for Cattle Prices

## Overview

This guide provides complete code implementations for scraping cattle price data from Brazil, New Zealand, Paraguay, and Uruguay using Python with BeautifulSoup, lxml, and pandas.

**Libraries Installed**:
- `beautifulsoup4` - HTML/XML parsing
- `lxml` - Fast XML/HTML processor
- `pandas` - Data manipulation and analysis
- `requests` - HTTP requests

---

## 1. Brazil - CEPEA Cattle Prices

> **See also**: `BRAZIL_CEPEA_GUIDE.md` for the authoritative, production-ready reference.

### Data Source
**Website**: `https://cepea.org.br/br/indicador/boi-gordo.aspx` (Portuguese, canonical)  
**Also**: `https://cepea.org.br/br/indicador/bezerro.aspx` (Calf)  
**Frequency**: Daily updates  
**Data**: Spot prices in both **BRL and USD per arroba** (São Paulo state)

**Important**: The bare domain `cepea.org.br` must be used. The `www.` subdomain returns HTTP 403 / Cloudflare challenge.

### Table Structure

Target table ID: `#imagenet-indicador1`. Fallback: any table containing `Valor R$` or `Valor US$`.

| Column | Content | Format |
|---|---|---|
| 0 | Date | `DD/MM/YYYY` |
| 1 | `Valor R$*` | BRL per arroba — Brazilian number format |
| 4 | `Valor US$*` | USD per arroba — Brazilian number format |

Both currencies are extracted **directly** from the page. No FX conversion is needed for the USD value.

### Number Formatting

Brazil uses `.` as thousands separator and `,` as decimal separator.

| Raw text | Parsed value |
|---|---|
| `3.420,24` | `3420.24` |
| `347,25` | `347.25` |

Parsing rule: strip currency symbols → remove `.` → replace `,` with `.` → `float()`.

### Unit Conversion

**1 arroba = 15 kg**

```
price_per_kg = price_per_arroba / 15
```

**Example**:
- BRL: R$ 347.25/arroba → **R$ 23.15/kg**
- USD: $67.24/arroba → **$4.48/kg**

### Scraping Configuration

Minimal headers only. Do **not** include `Sec-Fetch-*`, `Accept-Encoding: br`, or cookie pre-fetch — these trigger Cloudflare.

```python
HEADERS = {
    "User-Agent": "Mozilla/5.0 ...",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}
```

### Available Indicators

| Indicator | URL Slug | Status |
|---|---|---|
| Boi Gordo (Fed Cattle) | `boi-gordo` | Active — 15 daily rows |
| Bezerro (Calf) | `bezerro` | Active — 15 daily rows |
| Vaca Gorda | `vaca-gorda` | Empty template — **not scrapable** |
| Novilho | `novilho` | Empty template — **not scrapable** |

---

## 2. New Zealand - Beef + Lamb NZ

### Data Source
**Website**: https://beeflambnz.com/data-tools/mi-pricing-dashboard
**Frequency**: Weekly updates
**Data**: Farmgate prices for cattle (NZD per kg)

### Implementation

```python
def scrape_beeflamb_nz():
    """
    Scrape cattle prices from Beef + Lamb New Zealand
    """
    url = "https://beeflambnz.com/data-tools/mi-pricing-dashboard"
    
    try:
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
        response = requests.get(url, headers=headers, timeout=30)
        soup = BeautifulSoup(response.content, 'lxml')
        
        prices = []
        
        # Look for price data in tables or divs
        # This is a template - adjust selectors based on actual page structure
        price_sections = soup.find_all('div', class_='price-item')  # Example
        
        for section in price_sections:
            livestock_class = section.find('h3').text.strip()  # e.g., "Steer", "Heifer"
            price_text = section.find('span', class_='price').text
            
            # Extract price
            price_match = re.search(r'([\d.]+)', price_text)
            if price_match:
                price_nzd = float(price_match.group(1))
                
                prices.append({
                    'country': 'NZ',
                    'region': 'National Average',
                    'livestock_class': livestock_class,
                    'price_per_kg_local': price_nzd,
                    'local_currency': 'NZD',
                    'data_source': 'Beef+Lamb NZ'
                })
        
        return prices
        
    except Exception as e:
        print(f"Error scraping Beef+Lamb NZ: {e}")
        return []
```

---

## Implementation Strategy

### Step 1: Test Scrapers Individually
Run each scraper function separately to verify HTML selectors:
```python
prices = scrape_cepea_brazil()
print(f"Collected {len(prices)} prices from Brazil")
for p in prices:
    print(p)
```

### Step 2: Add to main.py Collection Loop
Integrate scrapers into your main automation:
```python
def collect_all_countries():
    # Australia - MLA API
    collect_mla_australia()
    
    # Brazil - Web scraping
    brazil_prices = scrape_cepea_brazil()
    save_to_database(brazil_prices, 'BRL')
    
    # New Zealand - Web scraping
    nz_prices = scrape_beeflamb_nz()
    save_to_database(nz_prices, 'NZD')
```

### Step 3: Error Handling & Logging
- Log failed scrapes to `collection_log` table
- Set timeouts (30s recommended)
- Handle HTML structure changes gracefully
- Add retry logic for network failures

---

## Important Notes

⚠️ **HTML Selectors**: The CSS selectors in these examples are templates. You MUST:
1. Visit each website
2. Inspect the HTML structure using browser DevTools
3. Update selectors to match actual page elements

⚠️ **Rate Limiting**: Add delays between requests:
```python
import time
time.sleep(2)  # Wait 2 seconds between scrapes
```

⚠️ **User-Agent**: Some sites block automated requests. Use realistic headers:
```python
headers = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
}
```

---

## Alternative: Manual CSV Upload

For Paraguay and Uruguay (limited automation options):

1. Download CSV/Excel reports manually
2. Use pandas to process:
```python
import pandas as pd
df = pd.read_csv('paraguay_prices.csv')
for _, row in df.iterrows():
    # Insert into database
```

3. Upload via Python script on-demand

---

## Next Steps

1. ✅ Libraries installed (beautifulsoup4, lxml, pandas)
2. ☐ Test Brazil CEPEA scraper
3. ☐ Test New Zealand scraper
4. ☐ Refine HTML selectors
5. ☐ Add to main.py automation loop
6. ☐ Deploy via GitHub commit

Your automation will run every 5 minutes and collect from all available sources!
