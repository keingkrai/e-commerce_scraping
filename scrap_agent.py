"""
scrap_agent.py — E-Commerce Scraper Agent
══════════════════════════════════════════════════════════════════════

Auto-loads shop / brand URLs from a central memory JSON file
(D:\\workspace\\memory\\test_financial.json) and runs the correct
scraping pipeline for each platform.

Supported platforms  (from the JSON memory file):
  • Shopee   → SHOPEE_LINK   : list of shop URLs      → action 2 (+3)
  • Lazada   → LAZADA_LINK   : list of shop URLs      → action 2 (+3)
  • Watsons  → WATSONS_LINK  : list of brand URLs     → action 2 (+3)
                                  (put "ALL" in the list = every brand on Watsons'
                                  brand list; in manual action 2 pick option 2)
  • Konvy    → KONVY_LINK    : list of brand/keywords → action 1 (full detail in one pass)
                                  (put "ALL" in the list = every brand on Konvy's brand
                                  index; in manual action 1 pick option 2)
  • Pinduoduo → PINDUODUO_LINK : list of keywords     → action 1 (listing only;
                                  needs a logged-in session — run action 0 first;
                                  whole categories via action 6 and whole shops
                                  via action 2 in manual mode)
  • Taobao    → TAOBAO_LINK    : list of keywords     → action 1 (search data incl.
                                  sales; needs a logged-in session — action 0 first).
                                  Product details = action 3 in manual mode, best
                                  sellers only, ~40 pages/day (spans several days)
  • Superdrug → SUPERDRUG_LINK : brand/category URLs or brand names → action 2 (+3)
                                  (UK; listing already has price/EAN/rating/stock —
                                  action 3 adds ingredients etc., action 4 reviews)
  • Tesco     → TESCO_LINK     : keywords or search/category URLs → action 1 (+3)
                                  (UK; Akamai-protected — paced slowly, stops if blocked)
  • Amazon UK → AMAZON_UK_LINK : keywords or search URLs → action 1 (+3)
                                  (run action 0 once first to set a UK delivery postcode;
                                  reviews = only those shown on the product page;
                                  a whole category's top products via action 6)
  • MULTY Beauty → MULTYBEAUTY_LINK : "ALL" (whole store), brand names or brand URLs
                                  → action 2 (+3). Plain JSON API, no browser or login.
                                  Manual mode also has keyword search (1), categories
                                  ranked by best sellers (6) and reviews (4, rare)
  • Lemon8 (manual mode only): posts from the TH feed tabs (บิวตี้, แฟชั่น, …)
                                  → action 6; full post detail (views, saves, hashtags,
                                  text read from images) → action 3; comments + replies
                                  → action 4; brand / keyword buzz (hashtag views, recent
                                  posts, keyword page) from names or brand_master.xlsx
                                  → action 1. Plain HTTP, no browser or login
  • TikTok Top Ads (manual mode only): TikTok Creative Center top auction ads
                                  for a country / period / industry → action 7;
                                  top 100 trending hashtags → action 8;
                                  top 100 trending videos → action 9
                                  (all need a logged-in session — action 0 first)
  • PChome 24h (TW), Namshi (UAE) and Trendyol (TR) (manual mode only): plain HTTP,
                                  no login, robots.txt read and obeyed (Namshi tells automated
                                  clients from people: its pages open in a real Chrome window,
                                  and on the developer's PC it still refused after 1–2 pages).
                                  PChome: keyword search (1), brands (2), details (3),
                                  reviews (4, ≤10 per product). Namshi: brands (2), details (3),
                                  categories (6; ALL = the whole storefront, many hours,
                                  resumable). Trendyol: brand-category pages (2), details (3),
                                  reviews (4, ≤20 per product), categories (6; BEAUTY /
                                  ALL = sweep many categories). Namshi and Trendyol
                                  have no keyword search (their robots.txt disallows it)
  • Noon (UAE, manual mode only): plain HTTP like the three above; brands (2),
                                  details (3), reviews (4, ≤5 per product),
                                  categories (6). No keyword search (robots.txt)
                                  and no sales figures

STEPS IN THE PIPELINE
──────────────────────
For Shopee / Lazada:
  Action 2  — Collect Shop Products   (all products from a shop URL)
  Action 3  — Collect Product Details (specs + description per URL)

For Watsons:
  Action 2  — Collect Brand Products  (all products from brand URL,
               includes product details & description in one pass)

For Konvy:
  Action 1  — Search by Brand/Keyword (full product detail in one pass;
               reviews need a separate action 4 pass using product_id)

After all platforms are scraped the collected files are ready to be
passed into product_agent.py (options 1-5) to clean names, identify
product info, and build the Omnichannel Master.

USAGE
──────
python scrap_agent.py
  → interactive menu; choose Auto (A) to load from JSON, or Manual (M)
    to enter URLs at the keyboard as before.
"""

import asyncio
import json
import re
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

# ── Platform scrapers ─────────────────────────────────────────────────────────
from scrapers import cloak_shopee_AI_bot as shopee
from scrapers import cloak_lazada         as lazada
from scrapers import cloak_watsons        as watsons
from scrapers import cloak_konvy          as konvy
from scrapers import cloak_pinduoduo      as pinduoduo
from scrapers import cloak_taobao         as taobao
from scrapers import cloak_superdrug      as superdrug
from scrapers import cloak_tesco          as tesco
from scrapers import cloak_amazon_uk      as amazon_uk
from scrapers import cloak_tiktok_topads  as tiktok_topads
from scrapers import cloak_tiktok_hashtags as tiktok_hashtags
from scrapers import cloak_tiktok_videos  as tiktok_videos
from scrapers import cloak_multybeauty    as multybeauty
from scrapers import cloak_lemon8         as lemon8
from scrapers import cloak_pchome         as pchome
from scrapers import cloak_namshi         as namshi
from scrapers import cloak_trendyol       as trendyol
from scrapers import cloak_noon           as noon

# ════════════════════════════════════════════════════════════════════════════════
# Config
# ════════════════════════════════════════════════════════════════════════════════

MEMORY_FILE = Path(r"D:\workspace\memory\test_financial.json")

COMBINED_OUTPUT_DIR = "./data/combined_output"
Path(COMBINED_OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

TZ_THAI = timezone(timedelta(hours=7))

# Keys inside the JSON memory file that hold shop / brand URLs
PLATFORM_URL_KEYS: Dict[str, str] = {
    "shopee":  "SHOPEE_LINK",
    "lazada":  "LAZADA_LINK",
    "watsons": "WATSONS_LINK",
    "konvy":   "KONVY_LINK",
    "pinduoduo": "PINDUODUO_LINK",
    "taobao":  "TAOBAO_LINK",
    "superdrug": "SUPERDRUG_LINK",
    "tesco":   "TESCO_LINK",
    "amazon_uk": "AMAZON_UK_LINK",
    "multybeauty": "MULTYBEAUTY_LINK",
}

# ════════════════════════════════════════════════════════════════════════════════
# Step catalogue  (mirrors original scrap_agent.py)
# ════════════════════════════════════════════════════════════════════════════════

STEPS = {
    0: {
        "name": "Create / Refresh Session",
        "desc": (
            "Login to platform and save browser session\n"
            "      Amazon UK: no login — sets a UK delivery postcode (UK prices/stock)\n"
            "      TikTok Top Ads: any TikTok account (signed out only 3 ads show)"
        ),
        "emoji": "🔐",
        "platforms": ["shopee", "lazada", "pinduoduo", "taobao", "amazon_uk", "tiktok_topads"],
    },
    1: {
        "name": "Search by Keyword",
        "desc": (
            "Scrape product listings from search results\n"
            "      Konvy: keyword = brand/title text; full detail\n"
            "             (brand/price/product_id) included in one pass;\n"
            "             option 2 = EVERY brand on the brand index (resumable)\n"
            "      Taobao: search results incl. sales (X人付款) — details via action 3\n"
            "      Tesco: keywords, or pasted search / category (/browse/…) URLs —\n"
            "             price, Clubcard price, GTIN, rating, aisle (48 per page)\n"
            "      Amazon UK: keywords or search URLs — price, rating, 'bought in past\n"
            "             month', sponsored (keep pages low: default 3)\n"
            "      MULTY Beauty: keywords match product titles (mostly English)\n"
            "      PChome 24h: keywords (Chinese or English) — price, rating, review count,\n"
            "             best sellers first; up to 2,000 products per keyword; no sold count\n"
            "      Lemon8: brand / keyword buzz — #hashtag all-time views + posts in the last\n"
            "             N days, the site's keyword page (search or AI page with total\n"
            "             reads), posts found; names typed or brand_master.xlsx (~10 s/brand)"
        ),
        "emoji": "🔍",
        "platforms": ["shopee", "lazada", "watsons", "konvy", "pinduoduo", "taobao", "tesco", "amazon_uk",
                      "multybeauty", "lemon8", "pchome"],
    },
    2: {
        "name": "Collect Shop / Brand Products",
        "desc": (
            "Shopee/Lazada: scrape all products from a shop URL\n"
            "      Watsons: scrape all products from brand URL(s), or option 2 = EVERY\n"
            "               brand on the brand list (~755; resumable, details optional)\n"
            "               (includes details + description in one pass)\n"
            "      Pinduoduo: products from mall_id(s) or shop link(s); uses the saved\n"
            "                 session (run action 0 first if it has expired)\n"
            "      Superdrug: brand/category URL(s) or brand name(s) — price, EAN,\n"
            "                 rating, review count, stock in one pass (fast)\n"
            "      MULTY Beauty: ALL = whole store (~2,700 products, under a minute),\n"
            "                 or brand names / brand URLs — price, discount, sold count\n"
            "      PChome 24h: brand names — searched as keywords (no brand filter exists);\n"
            "                 column title_mentions_target marks rows whose title has the brand\n"
            "      Namshi: brand pages, e.g. skin1004 or men-beauty/clinique, or a namshi.com URL —\n"
            "                 price, rating, 'N+ sold recently', 500 products max per page\n"
            "      Trendyol: brand-in-category pages (…-x-b<id>-c<id>, copied from the site)\n"
            "                 — price, rating, orders ('3000+'), best-seller rank\n"
            "      Noon: brand codes like cerave / skin1004, or brand page URLs — price,\n"
            "                 rating, category best-seller rank; up to 2,500 per brand"
        ),
        "emoji": "🛍️",
        "platforms": ["shopee", "lazada", "watsons", "pinduoduo", "superdrug", "multybeauty",
                      "pchome", "namshi", "trendyol", "noon"],
    },
    3: {
        "name": "Collect Product Details",
        "desc": (
            "Get specs and description for products (requires product URLs)\n"
            "      [Watsons/Konvy already collect details in action 1 —\n"
            "       this is only for a standalone re-scrape]\n"
            "      Superdrug: ingredients, how to use, features, stock level, images\n"
            "      Tesco: ingredients, pack size, how to use, marketing copy, images\n"
            "      Amazon UK: BSR, bullets, ingredients, rating histogram, details tables\n"
            "      Taobao: brand, net content, origin, SPF, 备案号, SKUs/prices — best\n"
            "              sellers from a search file only, ~40 pages/day, resumes daily\n"
            "      MULTY Beauty: sub-category, description, every shade/size with its\n"
            "              price and stock, images (~1.5 s per product)\n"
            "      Lemon8: per post — full text, hashtags, publish time, views, likes,\n"
            "              saves, comment count, text read from the images (brand names),\n"
            "              author followers (~2 s per post; post URLs/ids or a feed file)\n"
            "      PChome 24h: brand, description, specs, rating, review count, stock, images\n"
            "      Namshi: brand, SKU, price, rating summary, 'N+ sold recently', description\n"
            "      Trendyol: seller, barcode, rating + review count, orders in the last 3 days,\n"
            "              baskets / favourites / page views (rounded), category path, attributes\n"
            "      Noon: sellers and their ratings, specifications, description, images"
        ),
        "emoji": "📝",
        "platforms": ["shopee", "lazada", "konvy", "pinduoduo", "taobao", "superdrug", "tesco", "amazon_uk",
                      "multybeauty", "lemon8", "pchome", "namshi", "trendyol", "noon"],
    },
    4: {
        "name": "Collect Reviews — With Comments",
        "desc": (
            "Shopee: scrape reviews with text comments (fast, up to ~3 000)\n"
            "      Lazada: standard review scraper\n"
            "      Watsons: scrape all customer feedback (paginated)\n"
            "      Konvy: scrape reviews via internal API (needs product_id\n"
            "             from a prior action 1/3 detail scrape)\n"
            "      Pinduoduo: scrape reviews by scrolling (capped per product)\n"
            "      Superdrug: PowerReviews, newest first (capped per product)\n"
            "      Tesco: clicks 'Show more reviews', 10 per click (capped per product)\n"
            "      Amazon UK: only the reviews on the product page (~8–13, no sign-in)\n"
            "      MULTY Beauty: reviews are rare — products with no rating are skipped\n"
            "      Lemon8: post comments + replies (text, likes, time, commenter, whether\n"
            "              the post's author answered) — 2 per call, capped per post;\n"
            "              after action 3, posts with 0 comments are skipped\n"
            "      PChome 24h: the reviews on the product page (at most 10 per product)\n"
            "      Trendyol: the first reviews in the product page's data (at most 20, Turkish)\n"
            "      Noon: the reviews on the product page (at most 5 per product)"
        ),
        "emoji": "💬",
        "platforms": ["shopee", "lazada", "watsons", "konvy", "pinduoduo", "superdrug", "tesco", "amazon_uk",
                      "multybeauty", "lemon8", "pchome", "trendyol", "noon"],
    },
    5: {
        "name": "Collect Reviews — By Stars",
        "desc": "Scrape all reviews grouped by star rating (slower, more complete) [Shopee/Lazada only]",
        "emoji": "⭐",
        "platforms": ["shopee", "lazada"],
    },
    6: {
        "name": "Collect Category Products",
        "desc": (
            "Scrape listings from the site's own category pages [Pinduoduo / Amazon UK /\n"
            "      MULTY Beauty / Lemon8 feed tabs]\n"
            "      Pinduoduo: 美妆 = every sub-category, 美妆/面膜 = one sub-category\n"
            "      Amazon UK: paste a category URL — top products of it and every\n"
            "                 sub-category (Best Sellers top 100 + search pages)\n"
            "      MULTY Beauty: ALL = every sub-category, เมคอัพ = a category,\n"
            "                 เมคอัพ/ปาก = one sub-category — ranked by best sellers\n"
            "      Lemon8: posts from feed tabs (default บิวตี้) — the feed is an\n"
            "                 endless recommended stream, so you set how many posts (likes,\n"
            "                 author, text preview; add action 3 for views/saves/hashtags)\n"
            "      Namshi: category codes like women-beauty-skincare (or URLs) — 500 products\n"
            "                 per listing, so sub-categories are followed too; ALL = the whole\n"
            "                 storefront (hundreds of thousands of products, many hours, resumable)\n"
            "      Trendyol: presets kozmetik / cilt-bakimi, slugs like cilt-bakimi-x-c85, or\n"
            "                 category URLs — 36 per page, ~5,000 readable per category (138 pages);\n"
            "                 BEAUTY / ALL = sweep many categories from the site's sitemap, big ones\n"
            "                 split into brand pages (hours to weeks, resumable)\n"
            "      Noon: presets skincare / makeup / …, category paths or URLs — 50 per page,\n"
            "                 2,500 per listing, so sub-categories of bigger ones are read too"
        ),
        "emoji": "📂",
        "platforms": ["pinduoduo", "amazon_uk", "multybeauty", "lemon8", "namshi", "trendyol", "noon"],
    },
    7: {
        "name": "Collect Top Ads",
        "desc": (
            "TikTok Creative Center → Top Ads: every ad in the list for a country /\n"
            "      period (7, 30, 180 days), optionally per industry — title, brand,\n"
            "      industry, objective, likes, CTR rank, budget level, video/cover links\n"
            "      (TH: ~60 ads for 30 days, 400 for 180 days)"
        ),
        "emoji": "📣",
        "platforms": ["tiktok_topads"],
    },
    8: {
        "name": "Collect Trending Hashtags",
        "desc": (
            "TikTok Trends → Hashtag: top 100 hashtags for a country / period (7, 30,\n"
            "      90 days), optionally per industry — posts, views, daily popularity\n"
            "      curve, top 3 creators (uses the same login as Top Ads)"
        ),
        "emoji": "#️⃣",
        "platforms": ["tiktok_topads"],
    },
    9: {
        "name": "Collect Trending Videos",
        "desc": (
            "TikTok Trends → Video: top 100 videos for US / JP / VN / TH / ID, 7 or 30\n"
            "      days, by views / engagement / 6s views, optionally per content\n"
            "      category — creator, followers, title, views, engagement, TikTok link"
        ),
        "emoji": "🎬",
        "platforms": ["tiktok_topads"],
    },
}


# ════════════════════════════════════════════════════════════════════════════════
# Memory-file helpers
# ════════════════════════════════════════════════════════════════════════════════

def load_memory_file(path: Path = MEMORY_FILE) -> Optional[dict]:
    """
    Load the JSON memory file.  Returns None and prints a warning on failure.
    Accepts a raw path override for testing.
    """
    if not path.exists():
        print(f"⚠️  Memory file not found: {path}")
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        print(f"✅ Memory file loaded: {path}")
        return data
    except Exception as exc:
        print(f"❌ Could not parse memory file: {exc}")
        return None


def extract_urls_for_platform(data: dict, platform: str) -> List[str]:
    """
    Pull the list of URLs for *platform* from the memory dict.

    The JSON value may be:
      • a list of strings  → used as-is
      • a single string    → wrapped in a list
      • missing / null     → empty list
    """
    key = PLATFORM_URL_KEYS.get(platform, "")
    raw = data.get(key)
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(u).strip() for u in raw if u]
    if isinstance(raw, str) and raw.strip():
        return [raw.strip()]
    return []


def _build_watsons_brand_map(urls: List[str]) -> Dict[str, str]:
    """
    Convert a list of Watsons brand URLs into the brand_map dict that
    run_brand_url() expects: { brand_name: brand_url }.

    The brand name is inferred from the last meaningful URL path segment
    (e.g. ".../innisfree" → "innisfree").  Users can override at runtime.
    """
    brand_map: Dict[str, str] = {}
    for url in urls:
        parts = [p for p in url.rstrip("/").split("/") if p and "http" not in p]
        name = parts[-1].replace("-", " ").title() if parts else url
        brand_map[name] = url
    return brand_map


# ════════════════════════════════════════════════════════════════════════════════
# General helpers  (carried over from original scrap_agent.py)
# ════════════════════════════════════════════════════════════════════════════════

def print_header(title: str) -> None:
    print(f"\n{'='*60}")
    print(f"{title.center(60)}")
    print(f"{'='*60}")


def safe_input(prompt: str, default: str = "") -> str:
    """input() that falls back to `default` instead of crashing when stdin hits EOF
    (e.g. no interactive terminal attached)."""
    try:
        return input(prompt)
    except EOFError:
        print(f"\n⚠️  No input available (EOF) — using default: '{default}'")
        return default


def get_list_input(prompt_text: str) -> List[str]:
    print(f"\n{prompt_text}")
    print("(Enter multiple items separated by commas)")
    user_input = safe_input(">> ").strip()
    if not user_input:
        return []
    return [item.strip() for item in user_input.split(",") if item.strip()]


def load_df_from_file(file_path: str) -> Optional[pd.DataFrame]:
    path = Path(file_path.strip().strip('"').strip("'"))
    if not path.exists():
        print(f"❌ File not found: {path}")
        return None
    try:
        df = (
            pd.read_excel(path)
            if path.suffix.lower() in (".xlsx", ".xls")
            else pd.read_csv(path)
        )
    except Exception as exc:
        print(f"❌ Failed to read '{path}': {exc}")
        return None
    if "product_url" not in df.columns:
        print(f"❌ '{path.name}' has no 'product_url' column.  Found: {df.columns.tolist()}")
        return None
    if df.empty:
        print(f"❌ '{path.name}' is empty.")
        return None
    print(f"✅ Loaded {len(df):,} row(s) from '{path.name}'")
    return df


def get_product_urls_or_file(prompt_text: str):
    print(f"\n{prompt_text}")
    print("How do you want to provide product URLs?")
    print("  1. Paste URL(s) directly (comma separated)")
    print("  2. Load from a file path (.xlsx / .xls / .csv with a 'product_url' column)")
    choice = safe_input("Enter choice (1 or 2) [default: 1]: ", default="1").strip()

    if choice == "2":
        while True:
            file_path = safe_input("Enter full path to file: ").strip()
            if not file_path:
                print("❌ No path entered. Falling back to manual URL entry.")
                break
            df_loaded = load_df_from_file(file_path)
            if df_loaded is not None:
                urls = df_loaded["product_url"].dropna().unique().tolist()
                return urls, df_loaded
            retry = safe_input("Try another path? (y/n) [default: y]: ", default="y").strip().lower()
            if retry in ("n", "no"):
                break

    urls = get_list_input("Enter product URL(s):")
    return urls, None


def get_brand_map_input() -> dict:
    print("\nEnter Watsons brand name(s) and URL(s).")
    print('Format per line:  "BrandName | https://www.watsons.co.th/en/all-brands/list/…"')
    print("Enter a blank line when done.\n")
    brand_map: Dict[str, str] = {}
    while True:
        entry = safe_input(">> ").strip()
        if not entry:
            break
        if "|" not in entry:
            print("⚠️  Skipping — expected format:  BrandName | URL")
            continue
        name, url = entry.split("|", 1)
        name, url = name.strip(), url.strip()
        if name and url:
            brand_map[name] = url
    return brand_map


def _ask_int(prompt: str, default: int, lo: int, hi: int) -> int:
    """Whole number between lo and hi; Enter or anything else keeps the default."""
    raw = safe_input(f"{prompt} [default: {default}]: ").strip()
    if raw.isdigit() and lo <= int(raw) <= hi:
        return int(raw)
    if raw:
        print(f"   ↳ not a number from {lo} to {hi} — using {default}")
    return default


def _ask_periods(choices) -> List[int]:
    """Periods in days, picked from `choices` (comma separated).
    Enter or ALL = every one (the default)."""
    shown = ", ".join(str(p) for p in choices)
    raw = safe_input(
        f"Period(s) in days — {shown}, comma separated, or ALL [default: ALL]: ",
        default="ALL",
    ).strip()
    if not raw or raw.upper() == "ALL":
        return list(choices)
    numbers = [int(p) for p in re.findall(r"\d+", raw)]
    ignored = [p for p in numbers if p not in choices]
    if ignored:
        print(f"   ↳ ignored, not offered by the site: {', '.join(map(str, ignored))}")
    picked = list(dict.fromkeys(p for p in numbers if p in choices))
    if not picked:
        print("   ↳ no valid period — using ALL")
    return picked or list(choices)


def _is_all_brands_request(urls: List[str]) -> bool:
    """WATSONS_LINK / KONVY_LINK containing ALL (or *) means: every brand on that site's brand list."""
    return any(u.strip().upper() in ("ALL", "*") for u in urls)


async def _run_konvy_all_brands() -> Optional[pd.DataFrame]:
    """Ask the all-brands options, then run konvy.run_all_brands()."""
    print("\nKonvy ALL-brands mode: reads Konvy's brand list (brand.php, ~1,200 brands), then pages through")
    print("each brand's own page (konvy.com/brand/<name>/, 40 products a page) and checks the count against")
    print("the number Konvy prints there. Progress is saved after every brand, so it can be stopped and")
    print("continued. Listing only is quick; with full details it is one page load per product (days).")

    detail = safe_input(
        "\nCollect full product details too? (y/n) [default: y]\n"
        "  n = brand + product name + URL only (much faster; details later via action 3): ",
        default="y",
    ).strip().lower() not in ("n", "no")

    only = get_list_input("Only these brand names (Enter = every brand):")
    max_brands = _ask_int("Brands to scrape in this run (0 = all remaining)", 0, 0, 5000) or None

    brands_file = safe_input(
        "\nBrand list file (.csv/.xlsx with a 'name' column, optional 'slug') — Enter = read Konvy's brand index: "
    ).strip().strip('"') or None

    resume = False
    saved = konvy.all_brands_checkpoint_summary(detail)
    if saved:
        print(f"\n💾 Earlier run from {saved['last_collected']}: {saved['brands_done']:,} brand(s) done, "
              f"{saved['products']:,} product(s)")
        resume = safe_input(
            "Continue from it and skip those brands? (y/n) [default: y]: ", default="y"
        ).strip().lower() in ("", "y", "yes")

    return await konvy.run_all_brands(
        detail=detail, only=only or None, max_brands=max_brands, resume=resume,
        brands_file=brands_file,
    )


async def _run_watsons_all_brands() -> Optional[pd.DataFrame]:
    """Ask the all-brands options, then run watsons.run_all_brands()."""
    print("\nWatsons ALL-brands mode: walks Watsons' whole brand list (~755 brands), one brand page")
    print("after another; every page (brand pages and product pages) is ~10 s apart (robots.txt")
    print("Crawl-delay 10). Progress is saved after every brand, so it can be stopped and continued —")
    print("a full run with details spans several days. If Watsons blocks, it pauses 15/30/60 min and")
    print("carries on by itself. robots.txt also asks for visits 04:00–08:45 UTC (11:00–15:45 Thai time).")

    detail = safe_input(
        "\nCollect full product details too? (y/n) [default: y]\n"
        "  n = brand + product name + URL only (much faster; details later via action 3): ",
        default="y",
    ).strip().lower() not in ("n", "no")

    only = get_list_input("Only these brand names (Enter = every brand):")
    max_brands = _ask_int("Brands to scrape in this run (0 = all remaining)", 0, 0, 5000) or None

    resume = False
    saved = watsons.all_brands_checkpoint_summary(detail)
    if saved:
        print(f"\n💾 Earlier run from {saved['last_collected']}: {saved['brands_done']:,} brand(s) done, "
              f"{saved['products']:,} product(s)")
        resume = safe_input(
            "Continue from it and skip those brands? (y/n) [default: y]: ", default="y"
        ).strip().lower() in ("", "y", "yes")

    return await watsons.run_all_brands(
        detail=detail, only=only or None, max_brands=max_brands, resume=resume,
    )


async def _run_namshi_whole_site() -> Optional[pd.DataFrame]:
    """Ask the whole-site options, then run namshi.run_whole_site()."""
    print("\nNamshi WHOLE-SITE mode: every product of the UAE storefront, read from the public listing pages.")
    print("⚠️  Namshi's front end tells automated clients from people. Pages are loaded in a real Chrome window")
    print("(Playwright; it must stay open — minimising is fine, closing it stops the run) and nothing is disguised.")
    print("In the last test on the developer's PC (2026-12-14) it served only the first page or two and then refused")
    print("the session, so a long run could not get through; the run stops after a few unanswered pages and keeps")
    print("what it has. It may work on another network.")
    print("It is big — women-clothing alone shows ~159,000 products, kids ~65,000, home ~23,000 — at ~60 per")
    print("page, ~1.8 MB per page, 3–5 s apart: expect MANY hours (likely over a day) and several GB of traffic")
    print("for everything. Every listing is saved as soon as it is read, so you can stop (Ctrl+C) and continue.")
    print("A listing the site counts above ~10,000 is split into sub-categories, then brands; whatever still")
    print("cannot be read in full is listed in the coverage file. Price / sales tags are as of each page's moment.")
    if safe_input("\nTry anyway? (y/n) [default: n]: ", default="n").strip().lower() not in ("y", "yes"):
        print("   Cancelled — nothing was collected.")
        return None
    print(f"Departments: {', '.join(namshi.SITE_SEEDS)}")
    only = get_list_input("Only these departments (e.g. women-beauty , men-beauty; Enter = all):")

    verify = safe_input(
        "\nAfterwards check every brand on the brand index for products the category split missed? (y/n) [default: y]\n"
        "  (about 1,600 extra requests ≈ 2 hours; any brand with a gap is read in full): ",
        default="y",
    ).strip().lower() in ("", "y", "yes")

    resume = False
    saved = namshi.site_checkpoint_summary()
    if saved:
        print(f"\n💾 Earlier whole-site run from {saved['last_collected']}: {saved['listings_done']:,} listing(s) done, "
              f"{saved['products']:,} product(s)")
        resume = safe_input(
            "Continue from it and skip those listings? (y/n) [default: y]: ", default="y"
        ).strip().lower() in ("", "y", "yes")

    return await namshi.run_whole_site(seeds=only or None, verify_brands=verify, resume=resume)


async def _run_trendyol_sweep(default_scope: List[str]) -> Optional[pd.DataFrame]:
    """Ask the sweep options, show what the scope matches, then run trendyol.run_whole_site()."""
    print("\nTrendyol SWEEP mode: many categories in one go, chosen from Trendyol's own sitemap of ~3,700 categories.")
    print("It is NOT the whole catalogue (tens of millions of products): the site lets a category be read only to its")
    print("138th page (~5,000 products). A category showing more is also read as its brand-in-category pages.")
    print("Pages are 36 products, 3–6 s apart — a beauty sweep takes many hours, ALL takes weeks; every finished")
    print("category is saved, so you can stop (Ctrl+C) and continue. Trendyol's terms are reported to forbid automated")
    print("extraction without written consent (not read by this tool) — check them before using the data.")
    print("\nScope:  BEAUTY = beauty / personal-care words in the category names (makyaj, cilt-bakim, sac-bakim, parfum, …)")
    print("        ALL    = every category        or words / slugs / ids, e.g.  sampuan , makyaj-x-c100 , 100")
    scope = get_list_input(f"Scope [Enter = {', '.join(default_scope)}]:") or list(default_scope)

    matched = await trendyol.list_site_categories(scope)
    if not matched:
        print("❌ Nothing matched (or the category sitemap could not be read).")
        return None
    print(f"\n{len(matched):,} categor(ies) match {', '.join(scope)}; the first ones:")
    for slug, cid in matched[:30]:
        print(f"   {cid:>7}  {slug}")
    if len(matched) > 30:
        print(f"   … and {len(matched) - 30:,} more (the full list is saved when the run starts)")
    if safe_input(f"\nSweep these {len(matched):,} categories? (y/n) [default: n]: ", default="n").strip().lower() not in ("y", "yes"):
        print("   Cancelled — nothing was collected.")
        return None

    split = safe_input(
        "Read a category that shows more than 4,968 products as its brand-in-category pages too? (y/n) [default: y]\n"
        "  (downloads ~100 MB of sitemaps once; many more pages, but reaches beyond the first ~5,000): ",
        default="y",
    ).strip().lower() in ("", "y", "yes")

    resume = False
    saved = trendyol.site_checkpoint_summary()
    if saved:
        print(f"\n💾 Earlier sweep from {saved['last_collected']}: {saved['listings_done']:,} categor(ies) done, "
              f"{saved['products']:,} product(s)")
        resume = safe_input(
            "Continue from it and skip those categories? (y/n) [default: y]: ", default="y"
        ).strip().lower() in ("", "y", "yes")

    return await trendyol.run_whole_site(scope, split_by_brand=split, resume=resume)


def _ask_resume(scraper, site: str, kind: str) -> bool:
    """Offer to continue a Superdrug/Tesco listing/detail/review run from its checkpoint."""
    saved = scraper.checkpoint_summary(kind)
    if not saved:
        return False
    what = (f"keyword(s): {', '.join(saved['keywords'])}" if kind == "listing" and saved.get("keywords")
            else f"{saved['products']:,} product(s)")
    print(f"\n💾 {site} {kind} checkpoint from {saved['last_collected']}: {saved['rows']:,} rows for {what}")
    skip = "keywords" if kind == "listing" else "products"
    answer = safe_input(f"Continue from it and skip those {skip}? (y/n) [default: y]: ", default="y")
    return answer.strip().lower() in ("", "y", "yes")


def _make_timestamp() -> str:
    return datetime.now(TZ_THAI).strftime("%Y%m%d_%H%M")


def _slugify(text: str, max_len: int = 30) -> str:
    text = re.sub(r"[^\w\s-]", "", text, flags=re.UNICODE)
    text = re.sub(r"[\s_-]+", "_", text).strip("_")
    return text[:max_len]


def _build_filename(platform: str, actions: List[int], context_label: str = "") -> str:
    action_tag = "act" + "".join(str(a) for a in sorted(actions))
    parts = [platform, action_tag]
    if context_label:
        parts.append(_slugify(context_label))
    parts.append(_make_timestamp())
    return "_".join(parts)


def _label_from_brand_map(brand_map: dict) -> str:
    names = list(brand_map.keys())
    if len(names) == 1:
        return names[0]
    if len(names) <= 3:
        return "_".join(names)
    return f"{names[0]}_and_{len(names)-1}_more"


def _label_from_urls(urls: List[str]) -> str:
    if not urls:
        return ""
    parts = [p for p in urls[0].rstrip("/").split("/") if p and "http" not in p]
    fragment = parts[-1] if parts else urls[0]
    return _slugify(fragment)


def _label_from_keywords(keywords: List[str]) -> str:
    return _slugify("_".join(keywords[:2])) if keywords else ""


def _label_from_multybeauty(targets: List[str]) -> str:
    """'ALL' → 'all_products'; '…/brand/1028/Canmake' → 'Canmake'; a brand name is used as-is."""
    if _is_all_brands_request(targets):
        return "all_products"
    names = []
    for t in targets[:2]:
        match = re.search(r"/brand/\d+/([^/?#]+)", t)
        names.append(match.group(1) if match else t)
    return _label_from_keywords(names)


def _ask_multybeauty_detail_count(df_list: pd.DataFrame) -> pd.DataFrame:
    """For a big MULTY listing, ask how many products to open — highest sold_count first."""
    df_unique = df_list.drop_duplicates("product_url")
    if "sold_count" in df_unique.columns:
        df_unique = df_unique.sort_values("sold_count", ascending=False, na_position="last", kind="mergesort")
    total = len(df_unique)
    if total <= 300:
        return df_unique
    minutes = total * 1.5 / 60
    print(f"\nDetails take ~1.5 s per product — all {total:,} ≈ {minutes:.0f} min "
          "(stoppable; resume with action 3 later).")
    n_open = _ask_int("Open details for how many (best sellers first, 0 = skip)", total, 0, total)
    return df_unique.head(n_open)


def _label_from_targets(targets: List[str]) -> str:
    """Short file label from category / brand targets or URLs (last path segment of the first two)."""
    names = []
    for t in targets[:2]:
        parts = [p for p in re.split(r"[/?#]", t.strip()) if p and "http" not in p and "." not in p]
        names.append(parts[-1] if parts else t)
    return _label_from_keywords(names)


def _ask_detail_count(df_list: pd.DataFrame, site: str, seconds_each: float, ask_above: int = 100) -> pd.DataFrame:
    """For a big listing, ask how many product pages to open — in listing order (PChome: the chosen
    sort, Namshi / Trendyol: category rank), one row per product URL."""
    df_unique = df_list.drop_duplicates("product_url") if "product_url" in df_list.columns else df_list
    total = len(df_unique)
    if total <= ask_above:
        return df_unique
    print(f"\n{site} product pages take ~{seconds_each:g} s each — all {total:,} ≈ {total * seconds_each / 60:.0f} min "
          "(stoppable; resume with action 3 later).")
    n_open = _ask_int("Open details for how many (top of the list first, 0 = skip)", total, 0, total)
    return df_unique.head(n_open)


def _ask_pchome_options() -> tuple:
    """(max products per keyword, sort key) for PChome searches."""
    print("\nPChome returns at most 2,000 products per keyword (20 per page, ~2 s per page).")
    limit = _ask_int("Max products per keyword (0 = everything the site gives)", 200, 0, 2000)
    keys = list(pchome.SORTS)
    print("Sort:  " + "   ".join(f"[{i}] {pchome.SORTS[k][1]}" for i, k in enumerate(keys, 1)))
    pick = _ask_int("Choose sort", keys.index(pchome.DEFAULT_SORT) + 1, 1, len(keys))
    return (limit or None), keys[pick - 1]


def _ask_lemon8_resume(kind: str) -> bool:
    """Offer to continue a Lemon8 feed / detail run from its checkpoint."""
    saved = lemon8.checkpoint_summary(kind)
    if not saved:
        return False
    if kind == "feed":
        what = ", ".join(f"{feed} {n:,}" for feed, n in (saved.get("feeds") or {}).items())
        print(f"\n💾 Lemon8 feed checkpoint from {saved['last_collected']}: {saved['rows']:,} post rows ({what})")
        question = "Keep those posts and top each feed up to the new limit? (y/n) [default: y]: "
    elif kind == "scan":
        print(f"\n💾 Lemon8 keyword-scan checkpoint from {saved['last_collected']}: "
              f"{saved.get('brands', saved['rows']):,} brand(s) / keyword(s) done")
        question = "Continue from it and skip those brands? (y/n) [default: y]: "
    else:
        rows = f"{saved['rows']:,} comment rows from " if kind == "comment" else ""
        print(f"\n💾 Lemon8 {kind} checkpoint from {saved['last_collected']}: {rows}{saved['posts']:,} post(s)")
        question = "Continue from it and skip those posts? (y/n) [default: y]: "
    return safe_input(question, default="y").strip().lower() in ("", "y", "yes")


def _ask_lemon8_post_count(df_posts: pd.DataFrame, task: str, seconds_each: float,
                           ask_above: int, sort_cols=("likes",)) -> pd.DataFrame:
    """For a big Lemon8 post list, ask how many posts to open — sorted by the first of
    sort_cols the file has (most commented / most liked first)."""
    df_unique = df_posts.drop_duplicates("post_id") if "post_id" in df_posts.columns else df_posts
    col = next((c for c in sort_cols if c in df_unique.columns), None)
    if col:
        df_unique = df_unique.sort_values(col, ascending=False, na_position="last", kind="mergesort")
    total = len(df_unique)
    if total <= ask_above:
        return df_unique
    minutes = total * seconds_each / 60
    order = f"most {col.replace('comments', 'commented').replace('likes', 'liked')} first" if col else "in file order"
    print(f"\n{task} take ~{seconds_each:g} s per post — all {total:,} ≈ {minutes:.0f} min "
          "(stoppable; resume later).")
    n_open = _ask_int(f"How many posts ({order}, 0 = skip)", total, 0, total)
    return df_unique.head(n_open)


def _get_lemon8_posts_input() -> Optional[pd.DataFrame]:
    """Lemon8 posts for action 3 typed in, or read from a file with a post_url / post_id column."""
    print("\nLemon8 posts: paste post URLs / ids, or give a file (.xlsx/.csv) with a")
    print("post_url, product_url or post_id column (e.g. a lemon8_feed_*.xlsx from action 6).")
    print("  1. Paste URL(s) / id(s) (comma separated)")
    print("  2. Load from a file")
    if safe_input("Enter choice (1 or 2) [default: 1]: ", default="1").strip() == "2":
        path = Path(safe_input("Enter full path to file: ").strip().strip('"').strip("'"))
        if not path.exists():
            print(f"❌ File not found: {path}")
            return None
        try:
            converters = {c: str for c in ("post_id", "author_id")}
            df = (pd.read_excel(path, converters=converters) if path.suffix.lower() in (".xlsx", ".xls")
                  else pd.read_csv(path, dtype=converters))
        except Exception as exc:
            print(f"❌ Failed to read '{path}': {exc}")
            return None
        if not {"post_url", "product_url", "post_id"} & set(df.columns):
            print(f"❌ '{path.name}' has no post_url / product_url / post_id column. Found: {df.columns.tolist()}")
            return None
        print(f"✅ Loaded {len(df):,} row(s) from '{path.name}'")
        return df
    urls = get_list_input("Enter Lemon8 post URL(s) / id(s):")
    return pd.DataFrame({"post_url": urls}) if urls else None


def _label_from_superdrug(targets: List[str]) -> str:
    """'…/cerave/b/403790' → 'cerave'; a brand name is used as-is."""
    names = []
    for t in targets[:2]:
        match = re.search(r"/([^/]+)/(?:b|c)/", t)
        names.append(match.group(1) if match else t)
    return _label_from_keywords(names)


# ════════════════════════════════════════════════════════════════════════════════
# Combined-output writer  (unchanged from original)
# ════════════════════════════════════════════════════════════════════════════════

def _save_combined_excel(
    platform: str,
    selected_actions: List[int],
    context_label: str,
    df_shop:   Optional[pd.DataFrame],
    df_detail: Optional[pd.DataFrame],
    df_review: Optional[pd.DataFrame],
    key: str = "product_url",
) -> None:
    """key = the column that joins the listing and detail sheets (Lemon8: post_id)."""
    has_shop   = df_shop   is not None and not df_shop.empty
    has_detail = df_detail is not None and not df_detail.empty
    has_review = df_review is not None and not df_review.empty

    if not any([has_shop, has_detail, has_review]):
        print("ℹ️  No DataFrames available — skipping combined output.")
        return
    if sum([has_shop, has_detail, has_review]) < 2:
        print("ℹ️  Only one data source collected — no combined file needed.")
        return

    base     = _build_filename(platform, selected_actions, context_label)
    out_path = Path(COMBINED_OUTPUT_DIR) / f"{base}_COMBINED.xlsx"
    sheets: Dict[str, pd.DataFrame] = {}

    if has_shop:   sheets["shop_products"]  = df_shop.copy()
    if has_detail: sheets["product_detail"] = df_detail.copy()
    if has_review: sheets["reviews"]        = df_review.copy()

    if has_shop and has_detail and key in df_shop.columns and key in df_detail.columns:
        detail_cols = [c for c in df_detail.columns if c not in df_shop.columns or c == key]
        sheets["final_products"] = pd.merge(
            df_shop, df_detail[detail_cols], on=key, how="left", suffixes=("", "_detail"),
        )
    elif has_detail and not has_shop:
        sheets["final_products"] = df_detail.copy()

    if has_review:
        df_rev = df_review.copy()
        name_source = None
        if has_shop   and "product_url" in df_shop.columns   and "product_name" in df_shop.columns:
            name_source = df_shop[["product_url", "product_name"]].drop_duplicates("product_url")
        elif has_detail and "product_url" in df_detail.columns and "product_name" in df_detail.columns:
            name_source = df_detail[["product_url", "product_name"]].drop_duplicates("product_url")

        if name_source is not None and "product_url" in df_rev.columns:
            if "product_name" not in df_rev.columns:
                df_rev = pd.merge(
                    df_rev,
                    name_source.rename(columns={"product_name": "product_name_mapped"}),
                    on="product_url", how="left",
                )
                df_rev.insert(1, "product_name", df_rev.pop("product_name_mapped"))
            else:
                df_rev = pd.merge(
                    df_rev,
                    name_source.rename(columns={"product_name": "_pn_fill"}),
                    on="product_url", how="left",
                )
                mask = df_rev["product_name"].isna() | (df_rev["product_name"].str.strip() == "")
                df_rev.loc[mask, "product_name"] = df_rev.loc[mask, "_pn_fill"]
                df_rev.drop(columns=["_pn_fill"], inplace=True)
        sheets["final_reviews"] = df_rev

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        for sheet_name, df_s in sheets.items():
            df_s.to_excel(writer, sheet_name=sheet_name, index=False)

    print("\n" + "=" * 60)
    print("📦 COMBINED OUTPUT SAVED")
    print(f"📁 File  : {out_path}")
    print(f"📋 Sheets: {list(sheets.keys())}")
    for name, df_s in sheets.items():
        print(f"   • {name:<20} {len(df_s):>6,} rows  |  {df_s.shape[1]} cols")
    print("=" * 60)


# ════════════════════════════════════════════════════════════════════════════════
# NEW: Auto-pipeline  — reads JSON memory file and runs actions 2 (+3)
# ════════════════════════════════════════════════════════════════════════════════

async def run_auto_pipeline(memory_path: Path = MEMORY_FILE) -> None:
    """
    Automatically scrape all platforms whose URLs are defined in the
    memory JSON file.

    Pipeline per platform:
      Shopee / Lazada  → action 2 (shop products)  then action 3 (details)
      Watsons          → action 2 (brand products + details in one pass)

    Each platform runs independently; a failure on one platform does not
    stop the others.
    """
    print_header("🤖 Auto-Pipeline  (Memory File Mode)")

    data = load_memory_file(memory_path)
    if data is None:
        print("❌ Cannot proceed without memory file.  Falling back to manual mode.\n")
        await run_manual_pipeline()
        return

    # ── Show what URLs were found ─────────────────────────────────────────────
    print("\n📋 URLs found in memory file:")
    platform_urls: Dict[str, List[str]] = {}
    for platform in PLATFORM_URL_KEYS:
        urls = extract_urls_for_platform(data, platform)
        platform_urls[platform] = urls
        key = PLATFORM_URL_KEYS[platform]
        status = f"{len(urls)} URL(s)" if urls else "— not found / empty"
        print(f"   {platform.capitalize():<10}  [{key}]  {status}")
        for u in urls:
            print(f"               {u}")

    active = [p for p, urls in platform_urls.items() if urls]
    if not active:
        print("\n⚠️  No URLs found for any platform.  Nothing to scrape.")
        return

    print(f"\n▶  Will scrape: {', '.join(p.capitalize() for p in active)}")
    confirm = safe_input("\nProceed? (y/n) [default: y]: ", default="y").strip().lower()
    if confirm in ("n", "no"):
        print("Aborted.")
        return

    # ── Shopee ────────────────────────────────────────────────────────────────
    if "shopee" in active:
        print_header("🟧 Shopee — Action 2: Shop Products")
        shop_urls = platform_urls["shopee"]
        context_label = _label_from_urls(shop_urls)
        df_shop: Optional[pd.DataFrame] = None
        df_detail: Optional[pd.DataFrame] = None

        try:
            df_shop = await shopee.run_shop_products(shop_urls)
        except Exception as exc:
            print(f"❌ Shopee action 2 error: {exc}")

        if df_shop is not None and not df_shop.empty and "product_url" in df_shop.columns:
            product_urls = df_shop["product_url"].dropna().unique().tolist()
            print(f"\n✅ {len(product_urls)} product URL(s) collected from Shopee shops.")
            print_header("🟧 Shopee — Action 3: Product Details")
            try:
                df_detail = await shopee.run_product_detail(product_urls)
            except Exception as exc:
                print(f"❌ Shopee action 3 error: {exc}")

        _save_combined_excel(
            platform="shopee",
            selected_actions=[2, 3],
            context_label=context_label,
            df_shop=df_shop,
            df_detail=df_detail,
            df_review=None,
        )

    # ── Lazada ────────────────────────────────────────────────────────────────
    if "lazada" in active:
        print_header("🟦 Lazada — Action 2: Shop Products")
        shop_urls = platform_urls["lazada"]
        context_label = _label_from_urls(shop_urls)
        df_shop_lz: Optional[pd.DataFrame] = None
        df_detail_lz: Optional[pd.DataFrame] = None

        try:
            df_shop_lz = await lazada.run_product_by_shop(shop_urls)
        except Exception as exc:
            print(f"❌ Lazada action 2 error: {exc}")

        if df_shop_lz is not None and not df_shop_lz.empty:
            print(f"\n✅ {len(df_shop_lz):,} product(s) collected from Lazada shops.")
            print_header("🟦 Lazada — Action 3: Product Details")
            try:
                df_detail_lz = await lazada.run_product_detail(df_product=df_shop_lz)
            except Exception as exc:
                print(f"❌ Lazada action 3 error: {exc}")

        _save_combined_excel(
            platform="lazada",
            selected_actions=[2, 3],
            context_label=context_label,
            df_shop=df_shop_lz,
            df_detail=df_detail_lz,
            df_review=None,
        )

    # ── Watsons ───────────────────────────────────────────────────────────────
    if "watsons" in active:
        df_watsons: Optional[pd.DataFrame] = None

        if _is_all_brands_request(platform_urls["watsons"]):
            # WATSONS_LINK = ["ALL"] → every brand on Watsons' brand list
            print_header("🟩 Watsons — ALL brands")
            try:
                df_watsons = await _run_watsons_all_brands()
            except Exception as exc:
                print(f"❌ Watsons all-brands error: {exc}")
        else:
            print_header("🟩 Watsons — Action 2: Brand Products + Details")
            brand_map = _build_watsons_brand_map(platform_urls["watsons"])

            print("\n  Brand map inferred from URLs:")
            for name, url in brand_map.items():
                print(f"    • {name:<30} {url}")

            # Allow the user to rename brands before scraping
            edit = safe_input("\n  Edit brand names? (y/n) [default: n]: ", default="n").strip().lower()
            if edit in ("y", "yes"):
                new_map: Dict[str, str] = {}
                for name, url in brand_map.items():
                    new_name = safe_input(f"    Rename '{name}' (leave blank to keep): ").strip()
                    new_map[new_name if new_name else name] = url
                brand_map = new_map

            context_label = _label_from_brand_map(brand_map)

            try:
                # Watsons action 2 (run_brand_url) already collects full product
                # details + description in a single pass — no separate action 3 needed.
                df_watsons = await watsons.run_brand_url(brand_map)
            except Exception as exc:
                print(f"❌ Watsons action 2 error: {exc}")

        if df_watsons is not None and not df_watsons.empty:
            print(f"\n✅ {len(df_watsons):,} product(s) collected from Watsons.")
        else:
            print("\n⚠️  No Watsons products were collected.")

    # ── Konvy ─────────────────────────────────────────────────────────────────
    if "konvy" in active:
        print_header("🩷 Konvy — Search by Brand/Keyword (full detail)")
        keywords = platform_urls["konvy"]
        df_konvy: Optional[pd.DataFrame] = None

        try:
            if _is_all_brands_request(keywords):
                # KONVY_LINK = ["ALL"] → every brand on Konvy's brand index
                df_konvy = await _run_konvy_all_brands()
            else:
                # Konvy's search already scrapes full product detail (brand,
                # price, product_id, …) in a single pass — no separate action
                # needed here. Reviews (action 4) need product_id and are only
                # available via the manual pipeline for now.
                df_konvy = await konvy.run_search_keyword(keywords)
        except Exception as exc:
            print(f"❌ Konvy error: {exc}")

        if df_konvy is not None and not df_konvy.empty:
            print(f"\n✅ {len(df_konvy):,} product(s) collected from Konvy.")
        else:
            print("\n⚠️  No Konvy products were collected.")

    # ── Pinduoduo ─────────────────────────────────────────────────────────────
    if "pinduoduo" in active:
        print_header("🟥 Pinduoduo — Search by Keyword (listing only)")
        df_pinduoduo: Optional[pd.DataFrame] = None

        try:
            df_pinduoduo = await pinduoduo.run_search_keyword(platform_urls["pinduoduo"])
        except Exception as exc:
            print(f"❌ Pinduoduo error: {exc}")

        if df_pinduoduo is not None and not df_pinduoduo.empty:
            print(f"\n✅ {len(df_pinduoduo):,} product(s) collected from Pinduoduo.")
        else:
            print("\n⚠️  No Pinduoduo products were collected.")

    # ── Taobao ────────────────────────────────────────────────────────────────
    if "taobao" in active:
        print_header("🟠 Taobao — Search by Keyword (incl. sales)")
        df_taobao: Optional[pd.DataFrame] = None

        try:
            df_taobao = await taobao.run_search_keyword(platform_urls["taobao"])
        except Exception as exc:
            print(f"❌ Taobao error: {exc}")

        if df_taobao is not None and not df_taobao.empty:
            print(f"\n✅ {len(df_taobao):,} product(s) collected from Taobao.")
        else:
            print("\n⚠️  No Taobao products were collected.")

    # ── Superdrug ─────────────────────────────────────────────────────────────
    if "superdrug" in active:
        print_header("🟪 Superdrug — Action 2: Brand / Category Products")
        targets = platform_urls["superdrug"]
        context_label = _label_from_superdrug(targets)
        df_shop_sd: Optional[pd.DataFrame] = None
        df_detail_sd: Optional[pd.DataFrame] = None

        try:
            df_shop_sd = await superdrug.run_brand_products(targets)
        except Exception as exc:
            print(f"❌ Superdrug action 2 error: {exc}")

        if df_shop_sd is not None and not df_shop_sd.empty:
            print(f"\n✅ {len(df_shop_sd):,} product(s) collected from Superdrug.")
            print_header("🟪 Superdrug — Action 3: Product Details")
            try:
                df_detail_sd = await superdrug.run_product_detail(df_product=df_shop_sd)
            except Exception as exc:
                print(f"❌ Superdrug action 3 error: {exc}")
        else:
            print("\n⚠️  No Superdrug products were collected.")

        _save_combined_excel(
            platform="superdrug",
            selected_actions=[2, 3],
            context_label=context_label,
            df_shop=df_shop_sd,
            df_detail=df_detail_sd,
            df_review=None,
        )

    # ── Tesco ─────────────────────────────────────────────────────────────────
    if "tesco" in active:
        print_header("🔵 Tesco — Action 1: Search / Category Listing")
        entries = platform_urls["tesco"]
        context_label = _label_from_keywords([tesco._listing_url(e, 1)[0] for e in entries])
        df_list_ts: Optional[pd.DataFrame] = None
        df_detail_ts: Optional[pd.DataFrame] = None

        try:
            df_list_ts = await tesco.run_search_keyword(entries)
        except Exception as exc:
            print(f"❌ Tesco action 1 error: {exc}")

        if df_list_ts is not None and not df_list_ts.empty:
            print(f"\n✅ {len(df_list_ts):,} product(s) collected from Tesco.")
            print_header("🔵 Tesco — Action 3: Product Details")
            try:
                df_detail_ts = await tesco.run_product_detail(df_product=df_list_ts)
            except Exception as exc:
                print(f"❌ Tesco action 3 error: {exc}")
        else:
            print("\n⚠️  No Tesco products were collected.")

        _save_combined_excel(
            platform="tesco",
            selected_actions=[1, 3],
            context_label=context_label,
            df_shop=df_list_ts,
            df_detail=df_detail_ts,
            df_review=None,
        )

    # ── Amazon UK ─────────────────────────────────────────────────────────────
    if "amazon_uk" in active:
        print_header("🟨 Amazon UK — Action 1: Search")
        entries = platform_urls["amazon_uk"]
        context_label = _label_from_keywords([amazon_uk._search_url(e, 1)[0] for e in entries])
        df_list_az: Optional[pd.DataFrame] = None
        df_detail_az: Optional[pd.DataFrame] = None

        try:
            df_list_az = await amazon_uk.run_search_keyword(entries)
        except Exception as exc:
            print(f"❌ Amazon UK action 1 error: {exc}")

        if df_list_az is not None and not df_list_az.empty:
            print(f"\n✅ {len(df_list_az):,} product(s) collected from Amazon UK.")
            print_header("🟨 Amazon UK — Action 3: Product Details")
            try:
                df_detail_az = await amazon_uk.run_product_detail(df_product=df_list_az)
            except Exception as exc:
                print(f"❌ Amazon UK action 3 error: {exc}")
        else:
            print("\n⚠️  No Amazon UK products were collected.")

        _save_combined_excel(
            platform="amazon_uk",
            selected_actions=[1, 3],
            context_label=context_label,
            df_shop=df_list_az,
            df_detail=df_detail_az,
            df_review=None,
        )

    # ── MULTY Beauty ──────────────────────────────────────────────────────────
    if "multybeauty" in active:
        print_header("🧡 MULTY Beauty — Action 2: Brand / Whole-Store Products")
        entries = platform_urls["multybeauty"]
        context_label = _label_from_multybeauty(entries)
        df_list_mb: Optional[pd.DataFrame] = None
        df_detail_mb: Optional[pd.DataFrame] = None

        try:
            df_list_mb = await multybeauty.run_brand_products(entries)
        except Exception as exc:
            print(f"❌ MULTY Beauty action 2 error: {exc}")

        if df_list_mb is not None and not df_list_mb.empty:
            print(f"\n✅ {len(df_list_mb):,} product(s) collected from MULTY Beauty.")
            df_for_detail = _ask_multybeauty_detail_count(df_list_mb)
            if not df_for_detail.empty:
                print_header("🧡 MULTY Beauty — Action 3: Product Details")
                try:
                    df_detail_mb = await multybeauty.run_product_detail(df_product=df_for_detail)
                except Exception as exc:
                    print(f"❌ MULTY Beauty action 3 error: {exc}")
        else:
            print("\n⚠️  No MULTY Beauty products were collected.")

        _save_combined_excel(
            platform="multybeauty",
            selected_actions=[2, 3],
            context_label=context_label,
            df_shop=df_list_mb,
            df_detail=df_detail_mb,
            df_review=None,
        )

    print_header("✅ Auto-Pipeline Complete")
    print(
        "\nNext steps in product_agent.py:\n"
        "  [2]  Identify Product Information  (AI insight columns)\n"
        "  [3]  Find Winning Products\n"
        "  [4]  Find Product Segment\n"
        "  [5]  Combine Platforms  (Omnichannel Master)\n"
    )


# ════════════════════════════════════════════════════════════════════════════════
# Platform menu — grouped by zone / country
# ════════════════════════════════════════════════════════════════════════════════
# The numbers are the original menu numbers and never change when a platform is
# added or moved (notes, README and muscle memory refer to them); only the zone
# a platform is listed under changes.  Add a new platform here and nowhere else.
# Each entry: (menu number, platform key used by STEPS, label shown, short note).

PLATFORM_MENU: List[Tuple[str, List[Tuple[int, str, str, str]]]] = [
    ("THAILAND  (TH)", [
        (1,  "shopee",        "Shopee 🟧",        ""),
        (2,  "lazada",        "Lazada 🟦",        ""),
        (3,  "watsons",       "Watsons 🟩",       ""),
        (4,  "konvy",         "Konvy 🩷",         ""),
        (11, "multybeauty",   "MULTY Beauty 🧡",  "multybeauty.com"),
        (12, "lemon8",        "Lemon8 🍋",        "lemon8-app.com — beauty posts, not a shop"),
    ]),
    ("GREATER CHINA  (CN / TW)", [
        (5,  "pinduoduo",     "Pinduoduo 🟥",     "CN"),
        (6,  "taobao",        "Taobao 🟠",        "CN"),
        (13, "pchome",        "PChome 24h 🟧",    "TW, 24h.pchome.com.tw — no login, keyword search"),
    ]),
    ("UNITED KINGDOM  (UK)", [
        (7,  "superdrug",     "Superdrug 🟪",     ""),
        (8,  "tesco",         "Tesco 🔵",         ""),
        (9,  "amazon_uk",     "Amazon UK 🟨",     "run action 0 once first"),
    ]),
    ("MIDDLE EAST & TURKEY  (AE / TR)", [
        (14, "namshi",        "Namshi 🟫",        "UAE, namshi.com — categories / brands, no search"),
        (15, "trendyol",      "Trendyol 🟠",      "TR, trendyol.com — categories / brand pages, no search"),
        (16, "noon",          "Noon 🟡",          "UAE, noon.com — categories / brands, no search"),
    ]),
    ("SOCIAL / TRENDS  (country is chosen inside, default TH)", [
        (10, "tiktok_topads", "TikTok Top Ads / Hashtags / Videos 🎵", "run action 0 once first"),
    ]),
]


def _ask_platform() -> Optional[str]:
    """Print the zone-grouped platform menu and return the chosen platform key
    (None for an invalid choice)."""
    by_number = {str(num): key for _, items in PLATFORM_MENU for num, key, _, _ in items}
    numbers = sorted(int(n) for n in by_number)

    print("\nSelect Platform:")
    for zone, items in PLATFORM_MENU:
        print(f"\n  ── {zone} ──")
        for num, _key, label, note in sorted(items):
            print(f"   {num:>2}. {label}" + (f"  ({note})" if note else ""))

    choice = safe_input(f"\nEnter choice ({numbers[0]}-{numbers[-1]}): ").strip()
    return by_number.get(choice)


# ════════════════════════════════════════════════════════════════════════════════
# Manual pipeline  (original interactive flow, preserved intact)
# ════════════════════════════════════════════════════════════════════════════════

async def run_manual_pipeline() -> None:
    print_header("🤖 E-Commerce Scraper Agent  (Manual Mode)")

    # ── 1. Select Platform ────────────────────────────────────────────────────
    platform = _ask_platform()

    if not platform:
        print("❌ Invalid platform choice. Exiting.")
        return

    # ── 2. Select Action(s) ───────────────────────────────────────────────────
    print_header("📋 Available Actions")
    available_steps = {k: v for k, v in STEPS.items() if platform in v["platforms"]}

    for key, step in available_steps.items():
        print(f"[{key}] {step['emoji']} {step['name']}")
        print(f"    └ {step['desc']}")

    action_str = safe_input("\nEnter action number(s) separated by commas (e.g., 2,3): ").strip()
    selected_actions: List[int] = []
    for part in action_str.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            action = int(part)
            if action not in available_steps:
                print(f"⚠️  Skipping invalid / unsupported action: {part}")
                continue
            if action not in selected_actions:
                selected_actions.append(action)
        except ValueError:
            print(f"⚠️  Skipping non-numeric input: '{part}'")

    if not selected_actions:
        print("❌ No valid actions selected. Exiting.")
        return

    # ── 3. Execute Actions Sequentially ──────────────────────────────────────
    collected_df: Optional[pd.DataFrame] = None
    df_shop:      Optional[pd.DataFrame] = None
    df_detail:    Optional[pd.DataFrame] = None
    df_review:    Optional[pd.DataFrame] = None
    context_label: str = ""

    for action in selected_actions:
        print_header(f"🚀 Running: [{action}] {STEPS[action]['name']} on {platform.title()}")

        # ── Action 0 : Session ────────────────────────────────────────────────
        if action == 0:
            if platform == "shopee":
                await shopee.create_shopee_session()
            elif platform == "lazada":
                await lazada.create_lazada_session()
            elif platform == "pinduoduo":
                await pinduoduo.create_pinduoduo_session()
            elif platform == "taobao":
                await taobao.create_taobao_session()
            elif platform == "amazon_uk":
                await amazon_uk.create_amazon_session()
            elif platform == "tiktok_topads":
                await tiktok_topads.create_tiktok_session()

        # ── Action 1 : Brand / keyword scan (Lemon8) ──────────────────────────
        elif action == 1 and platform == "lemon8":
            print("\nLemon8 brand / keyword scan: for each name it tries the hashtag (#name, lower case,")
            print("no spaces) and opens the site's keyword page. Type names comma separated — use |")
            print("for one brand's other names, e.g.  mistine|มิสทีน , srichand|ศรีจันทร์ , กันแดด")
            print("— or give a file (.xlsx/.csv): brand_master.xlsx uses keyword_en / keyword_th / aliases.")
            default_file = Path("brand_master.xlsx")
            hint = f" [Enter = {default_file}]" if default_file.exists() else ""
            raw = safe_input(f"Names or file path{hint}: ").strip().strip('"').strip("'")
            brands_file, keywords = None, []
            if not raw and default_file.exists():
                brands_file = str(default_file)
            elif raw.lower().endswith((".xlsx", ".xls", ".csv")):
                if not Path(raw).exists():
                    print(f"❌ File not found: {raw}. Skipping.")
                    continue
                brands_file = raw
            else:
                keywords = [k.strip() for k in raw.split(",") if k.strip()]
            if not brands_file and not keywords:
                print("❌ No names given. Skipping.")
                continue
            days = _ask_int("Hashtag posts from the last how many days", lemon8.DEFAULT_SCAN_DAYS, 1, 3650)
            max_brands = (_ask_int("Brands in this run (0 = all remaining)", 0, 0, 100000) or None
                          if brands_file else None)
            resume = _ask_lemon8_resume("scan")
            collected_df = await lemon8.run_keyword_scan(
                keywords=keywords, brands_file=brands_file, days=days,
                max_brands=max_brands, resume=resume,
            )
            df_shop = collected_df
            if not context_label:
                context_label = Path(brands_file).stem if brands_file else _label_from_keywords(keywords)

        # ── Action 1 : Search by Keyword ──────────────────────────────────────
        elif action == 1:
            if platform == "tesco":
                print("\nTesco: type keywords, or paste search / category URLs, e.g.")
                print("  cerave , https://www.tesco.com/shop/en-GB/browse/health-and-beauty/face-skincare/all")
            elif platform == "amazon_uk":
                print("\nAmazon UK: type keywords, or paste amazon.co.uk search URLs (filters are kept).")
            elif platform == "multybeauty":
                print("\nMULTY Beauty: keywords match product titles, which are mostly English")
                print("  (e.g. sunscreen , cushion , serum). For a whole brand use action 2 instead.")
            elif platform == "pchome":
                print("\nPChome 24h: keywords work best in Chinese, e.g.  精華液 , 防曬 , 面膜 , 理膚寶水")
                print("  (robots.txt is read first; the site shows no sold count, only price / rating / review count).")
            konvy_all_brands = False
            if platform == "konvy":
                print("\nKonvy:  [1] specific brands / keywords")
                print("        [2] ALL brands on Konvy's brand index (resumable)")
                konvy_all_brands = safe_input("Choose (1/2) [default: 1]: ", default="1").strip() == "2"

            keywords = (
                [] if konvy_all_brands
                else [k.strip() for k in safe_input("Enter keywords (comma separated): ").split(",") if k.strip()]
            )
            if not context_label:
                context_label = "all_brands" if konvy_all_brands else _label_from_keywords(keywords)

            df_search: Optional[pd.DataFrame] = None
            if platform == "shopee":
                df_search = await shopee.run_search_keyword(keywords)
            elif platform == "lazada":
                df_search = await lazada.run_search_keyword(keywords)
            elif platform == "watsons":
                # Watsons' search already scrapes full product detail (brand,
                # price, sold, rating, reviews, …) per listing in one pass —
                # unlike Shopee/Lazada, there's no separate detail step to offer.
                df_search = await watsons.run_search_keyword(keywords)
                collected_df = df_search
            elif platform == "konvy":
                # Konvy's search (keyword = brand/title text) also scrapes
                # full detail per listing in one pass — same reasoning as Watsons.
                df_search = (
                    await _run_konvy_all_brands() if konvy_all_brands
                    else await konvy.run_search_keyword(keywords)
                )
                collected_df = df_search
            elif platform == "pinduoduo":
                # Kept so a later action 3/4 inherits the listing's price and
                # sales columns — product pages can mask the price.
                df_search = await pinduoduo.run_search_keyword(keywords)
                collected_df = df_search
            elif platform == "taobao":
                default_pages = taobao.DEFAULT_MAX_PAGES_PER_KEYWORD
                pages_str = safe_input(
                    f"Max pages per keyword (48 items each) [default: {default_pages}, "
                    "0 = all, up to 100 — large runs get rate-limited]: "
                ).strip()
                max_pages = (int(pages_str) or None) if pages_str.isdigit() else default_pages
                sort_by_sales = safe_input(
                    "Sort by sales volume? (y/n) [default: n]: ", default="n"
                ).strip().lower() in ("y", "yes")

                resume = False
                saved = taobao.search_checkpoint_summary()
                if saved:
                    print(f"\n💾 Checkpoint from {saved['last_collected']}: {saved['rows']:,} rows for "
                          f"{', '.join(saved['keywords'])}")
                    answer = safe_input(
                        "Continue from it and skip those keywords? (y/n) [default: y]: ", default="y"
                    ).strip().lower()
                    resume = answer in ("", "y", "yes")

                df_search = await taobao.run_search_keyword(
                    keywords, max_pages_per_keyword=max_pages,
                    sort_by_sales=sort_by_sales, resume=resume,
                )
                collected_df = df_search
                df_shop = df_search   # so the combined file can join search + detail
            elif platform == "tesco":
                default_pages = tesco.DEFAULT_MAX_PAGES_PER_KEYWORD
                pages_str = safe_input(
                    f"Max pages per keyword/URL (48 items each) [default: {default_pages}, 0 = all]: "
                ).strip()
                max_pages = (int(pages_str) or None) if pages_str.isdigit() else default_pages
                resume = _ask_resume(tesco, "Tesco", "listing")
                df_search = await tesco.run_search_keyword(
                    keywords, max_pages_per_keyword=max_pages, resume=resume,
                )
                collected_df = df_search
                df_shop = df_search   # so the combined file can join listing + detail
            elif platform == "amazon_uk":
                default_pages = amazon_uk.DEFAULT_MAX_PAGES_PER_KEYWORD
                pages_str = safe_input(
                    f"Max pages per keyword [default: {default_pages}, 0 = all (up to "
                    f"{amazon_uk.MAX_PAGES_HARD}) — keep it low]: "
                ).strip()
                max_pages = (int(pages_str) or None) if pages_str.isdigit() else default_pages
                resume = _ask_resume(amazon_uk, "Amazon UK", "listing")
                df_search = await amazon_uk.run_search_keyword(
                    keywords, max_pages_per_keyword=max_pages, resume=resume,
                )
                collected_df = df_search
                df_shop = df_search
            elif platform == "multybeauty":
                resume = _ask_resume(multybeauty, "MULTY Beauty", "listing")
                df_search = await multybeauty.run_search_keyword(keywords, resume=resume)
                collected_df = df_search
                df_shop = df_search
            elif platform == "pchome":
                limit, sort_key = _ask_pchome_options()
                resume = _ask_resume(pchome, "PChome", "listing")
                df_search = await pchome.run_search_keyword(
                    keywords, max_products_per_keyword=limit, sort=sort_key, resume=resume)
                collected_df = df_search
                df_shop = df_search

            product_urls: List[str] = (
                df_search["product_url"].dropna().unique().tolist()
                if df_search is not None and not df_search.empty and "product_url" in df_search.columns
                else []
            )

            if product_urls and platform == "konvy" and "sale_price" not in df_search.columns:
                print(f"\n✅ {len(product_urls)} product(s) found — listing only (no price/product_id yet); "
                      "run action 3 with this file for details.")
            elif product_urls and platform in ("watsons", "konvy"):
                print(f"\n✅ {len(product_urls)} product(s) found — full detail already included (brand/price/…).")
            elif product_urls and platform == "taobao":
                print(f"\n✅ {len(product_urls)} product(s) found — "
                      + ("details for the best sellers follow in action 3." if 3 in selected_actions
                         else "for product details run action 3 with this search file."))
            elif product_urls and platform in ("tesco", "amazon_uk", "multybeauty", "pchome") and 3 in selected_actions:
                print(f"\n✅ {len(product_urls)} product(s) found — details follow in action 3.")
            elif product_urls:
                print(f"\n✅ {len(product_urls)} product(s) found.")
                want = safe_input("Also scrape detailed description? (y/n) [default: y]: ", default="y").strip().lower()
                if want in ("y", "yes", ""):
                    if platform == "shopee":
                        df_detail = await shopee.run_product_detail(product_urls)
                    elif platform == "lazada":
                        df_detail = await lazada.run_product_detail(product_urls=product_urls)
                    elif platform == "pinduoduo":
                        df_detail = await pinduoduo.run_product_detail(df_product=df_search)
                    elif platform == "tesco":
                        df_detail = await tesco.run_product_detail(df_product=df_search)
                    elif platform == "amazon_uk":
                        df_detail = await amazon_uk.run_product_detail(df_product=df_search)
                    elif platform == "multybeauty":
                        df_detail = await multybeauty.run_product_detail(
                            df_product=_ask_multybeauty_detail_count(df_search))
                    elif platform == "pchome":
                        df_detail = await pchome.run_product_detail(
                            df_product=_ask_detail_count(df_search, "PChome", 2.5))

        # ── Action 2 : Shop / Brand Products ──────────────────────────────────
        elif action == 2:
            if platform == "watsons":
                print("\nWatsons:  [1] specific brands (name | URL)")
                print("          [2] ALL brands on Watsons' brand list (~755, resumable)")
                scope = safe_input("Choose (1/2) [default: 1]: ", default="1").strip()
                if scope == "2":
                    collected_df = await _run_watsons_all_brands()
                    if collected_df is None or collected_df.empty:
                        print("❌ No Watsons products collected. Skipping.")
                        continue
                    if not context_label:
                        context_label = "all_brands"
                    df_shop = collected_df
                else:
                    brand_map = get_brand_map_input()
                    if not brand_map:
                        print("❌ No brand entries provided. Skipping.")
                        continue
                    if not context_label:
                        context_label = _label_from_brand_map(brand_map)
                    collected_df = await watsons.run_brand_url(brand_map)
                    df_shop = collected_df
            elif platform == "pinduoduo":
                shops = get_list_input("Enter mall_id(s) or full shop link(s), copied whole from the address bar:")
                if not shops:
                    print("❌ No shops provided. Skipping.")
                    continue
                default_limit = pinduoduo.DEFAULT_MAX_PRODUCTS_PER_SHOP
                limit_str = safe_input(
                    f"Max products per shop [default: {default_limit}, "
                    "0 = no limit — large runs get rate-limited]: "
                ).strip()
                limit = (int(limit_str) or None) if limit_str.isdigit() else default_limit

                resume = False
                saved = pinduoduo.shop_checkpoint_summary()
                if saved:
                    print(f"\n💾 Checkpoint from {saved['last_collected']}: {saved['rows']:,} rows in "
                          f"{len(saved['shops'])} shop(s): {', '.join(saved['shops'])}")
                    answer = safe_input(
                        "Continue from it and skip those shops? (y/n) [default: y]: ", default="y"
                    ).strip().lower()
                    resume = answer in ("", "y", "yes")

                collected_df = await pinduoduo.run_shop_products(
                    shops, max_products_per_shop=limit, resume=resume
                )
                df_shop = collected_df
                if not context_label and not collected_df.empty:
                    context_label = _label_from_keywords(collected_df["shop_key"].astype(str).unique().tolist())
            elif platform == "superdrug":
                print("\nPaste Superdrug brand/category URL(s), or type brand name(s) as on the A–Z page.")
                print("  e.g. https://www.superdrug.com/cerave/b/403790 , "
                      "https://www.superdrug.com/skin/korean-japanese-beauty/c/k-beauty , L'Oreal Paris")
                targets = get_list_input("Brand / category URL(s) or brand name(s):")
                if not targets:
                    print("❌ No brands / categories provided. Skipping.")
                    continue
                limit_str = safe_input(
                    "Max products per brand/category [default: 0 = all]: ", default="0"
                ).strip()
                limit = (int(limit_str) or None) if limit_str.isdigit() else None
                if not context_label:
                    context_label = _label_from_superdrug(targets)
                collected_df = await superdrug.run_brand_products(targets, max_products_per_target=limit)
                df_shop = collected_df
            elif platform == "multybeauty":
                print("\nMULTY Beauty: type ALL for the whole store (~2,700 products, under a minute),")
                print("or brand names / brand URLs, e.g.  Canmake , cosrx , "
                      "https://www.multybeauty.com/brand/1761/Srichand")
                print("(a name also matches the site's duplicate entries: cosrx → CosRx + CosRx_C)")
                targets = get_list_input("ALL, or brand name(s) / URL(s):")
                if not targets:
                    print("❌ No brands provided. Skipping.")
                    continue
                if not context_label:
                    context_label = _label_from_multybeauty(targets)
                resume = _ask_resume(multybeauty, "MULTY Beauty", "listing")
                collected_df = await multybeauty.run_brand_products(targets, resume=resume)
                df_shop = collected_df
            elif platform == "pchome":
                print("\nPChome 24h: type brand name(s) — Chinese or English, e.g.  理膚寶水 , CeraVe , 薇姿")
                print("The site has no brand filter, so each name is searched like a keyword; the column")
                print("title_mentions_target is True where the product title / description carries it.")
                targets = get_list_input("Brand name(s):")
                if not targets:
                    print("❌ No brands provided. Skipping.")
                    continue
                limit, sort_key = _ask_pchome_options()
                if not context_label:
                    context_label = _label_from_keywords(targets)
                resume = _ask_resume(pchome, "PChome", "listing")
                collected_df = await pchome.run_brand_products(
                    targets, max_products_per_target=limit, sort=sort_key, resume=resume)
                df_shop = collected_df
            elif platform == "namshi":
                print("\nNamshi: paste brand page URL(s) or type the path after /uae-en/, e.g.")
                print("  skin1004 , men-beauty/clinique")
                print("(copy it from the site's own brand filter / brand page; search is not used —")
                print(" robots.txt disallows it. A page lists 500 products at most.)")
                targets = get_list_input("Brand page URL(s) / path(s):")
                if not targets:
                    print("❌ No brand pages provided. Skipping.")
                    continue
                limit = _ask_int("Max products per page (0 = all, up to 500)", 0, 0, 500)
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(namshi, "Namshi", "listing")
                collected_df = await namshi.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            elif platform == "trendyol":
                print("\nTrendyol: brand pages inside a category — open the brand in Trendyol's category page")
                print("and paste its URL or slug, e.g.  lumenascent-kadin-parfum-x-b175307-g1-c86")
                print("(…-x-b<brand id>-c<category id>). Search is not used — robots.txt disallows it.")
                targets = get_list_input("Brand-category slug(s) / URL(s):")
                if not targets:
                    print("❌ No brand pages provided. Skipping.")
                    continue
                limit = _ask_int("Max products per page target (0 = until the listing ends)", 0, 0, 100000)
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(trendyol, "Trendyol", "listing")
                collected_df = await trendyol.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            elif platform == "noon":
                print("\nNoon: brand codes (cerave, skin1004, la_roche_posay) or brand page URLs. For one")
                print("department only use category-path/brand, e.g. beauty/skin-care-16813/cerave")
                print("(search is not used — robots.txt disallows it).")
                targets = get_list_input("Brand(s) / brand URL(s):")
                if not targets:
                    print("❌ No brands provided. Skipping.")
                    continue
                limit = _ask_int("Max products per brand (0 = all, up to 2,500)", 0, 0, 2500)
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(noon, "Noon", "listing")
                collected_df = await noon.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            else:
                shop_urls = get_list_input("Enter shop URL(s):")
                if not shop_urls:
                    print("❌ No shop URLs provided. Skipping.")
                    continue
                if not context_label:
                    context_label = _label_from_urls(shop_urls)
                if platform == "shopee":
                    collected_df = await shopee.run_shop_products(shop_urls)
                else:
                    collected_df = await lazada.run_product_by_shop(shop_urls)
                df_shop = collected_df

        # ── Action 6 : Category Products (Amazon UK) ──────────────────────────
        elif action == 6 and platform == "amazon_uk":
            print("\nAmazon UK: paste a category URL from amazon.co.uk — a /b?node=… page, a search URL")
            print("with rh=n:…, or a Best Sellers page — or just the node number.")
            print("This collects the TOP of the category and each sub-category, not every product.")
            start = safe_input("Category URL / node: ").strip().strip('"')
            if not start:
                print("❌ No category given. Skipping.")
                continue
            depth = _ask_int("Sub-category levels to follow", amazon_uk.CATEGORY_MAX_DEPTH, 0, 6)
            print("\nEvery-product mode pages through each lowest sub-category to the end and splits big")
            print("ones by price (£0–3, £3–5, …) so Amazon's ~7-page limit doesn't cut them off.")
            print("Far more pages: plan on many runs. Items with no price (unavailable) are still missed.")
            every = safe_input("Collect EVERY product? (y/n) [default: n]: ", default="n").strip().lower() in ("y", "yes")
            pages = amazon_uk.CATEGORY_PAGES_PER_NODE
            if not every:
                pages = _ask_int("Search pages per lowest sub-category (~48 items each)",
                                 amazon_uk.CATEGORY_PAGES_PER_NODE, 1, amazon_uk.MAX_PAGES_HARD)
            bs_pages = _ask_int("Best Sellers pages per category (50 each, 0 = skip)",
                                amazon_uk.CATEGORY_BESTSELLER_PAGES, 0, 2)
            budget = _ask_int("Page loads this run (0 = no limit — long runs get blocked)",
                              amazon_uk.CATEGORY_PAGES_PER_RUN, 0, 100000)

            resume = False
            saved = amazon_uk.category_checkpoint_summary()
            if saved:
                print(f"\n💾 Checkpoint from {saved['last_collected']}: '{saved['root_name']}' (node "
                      f"{saved['root_node']}) — {saved['visited']}/{saved['categories']} categories opened, "
                      f"{saved['products']:,} products")
                answer = safe_input("Continue from it if it is the same category? (y/n) [default: y]: ",
                                    default="y").strip().lower()
                resume = answer in ("", "y", "yes")

            collected_df = await amazon_uk.run_category_crawl(
                start, max_depth=depth, pages_per_node=pages, bestseller_pages=bs_pages,
                page_budget=budget or None, resume=resume, exhaustive=every,
            )
            df_shop = collected_df
            if not context_label and not collected_df.empty:
                context_label = _label_from_keywords([str(collected_df["best_rank_category"].iloc[0]).split(" > ")[0]])

        # ── Action 6 : Category Products (MULTY Beauty) ───────────────────────
        elif action == 6 and platform == "multybeauty":
            print("\nMULTY Beauty categories (category: sub-categories):")
            print(await multybeauty.category_menu_text())
            print("\nEnter = ALL (every sub-category), or e.g.  เมคอัพ  (a whole category),")
            print("เมคอัพ/ปาก  (one sub-category), เมคอัพ/*  (each sub-category of it), or category URLs.")
            categories = get_list_input("Categories [Enter = ALL]:") or ["ALL"]
            limit = _ask_int("Max products per (sub-)category (0 = all)", 0, 0, 100000)
            resume = _ask_resume(multybeauty, "MULTY Beauty", "listing")
            collected_df = await multybeauty.run_category_products(
                categories, max_products_per_target=limit or None, resume=resume,
            )
            df_shop = collected_df
            if not context_label:
                context_label = _label_from_keywords(categories)

        # ── Action 6 : Feed posts (Lemon8) ────────────────────────────────────
        elif action == 6 and platform == "lemon8":
            print("\nLemon8 feed tabs (slug  Thai name):")
            print(lemon8.feed_menu_text())
            print("\nEnter = บิวตี้ (beauty), or slugs / Thai names / feed URLs, or ALL (every tab except")
            print("สำหรับคุณ). Note: สกินแคร์ is nearly empty on the web — skincare posts are inside บิวตี้.")
            feeds = get_list_input("Feeds [Enter = beauty]:") or list(lemon8.DEFAULT_FEEDS)
            print("\nThe feed is an endless recommended stream (different posts every time), so set how")
            print("many posts to collect per feed — ~2 s per 10 posts (500 ≈ 2 min).")
            limit = _ask_int("Posts per feed", lemon8.DEFAULT_MAX_POSTS_PER_FEED, 1, 100000)
            resume = _ask_lemon8_resume("feed")
            collected_df = await lemon8.run_feed_posts(feeds, max_posts_per_feed=limit, resume=resume)
            df_shop = collected_df
            if not context_label:
                context_label = _label_from_keywords(feeds)

        # ── Action 6 : Category Products (Namshi) ─────────────────────────────
        elif action == 6 and platform == "namshi":
            print("\nNamshi categories: the code after /uae-en/ in the address bar, e.g.")
            print("  women-beauty-skincare , women-beauty-makeup , men-beauty — or the full URL.")
            print("Each listing reads its first 9 pages (500 products), so each category's sub-categories are")
            print("opened too (2 levels, 40 pages at most per category) and every product keeps its deepest category.")
            print("Type ALL for the WHOLE storefront (every department; many hours, resumable).")
            categories = get_list_input("Category code(s) / URL(s) / ALL:")
            if not categories:
                print("❌ No categories provided. Skipping.")
                continue
            if _is_all_brands_request(categories):
                collected_df = await _run_namshi_whole_site()
                if collected_df is None or collected_df.empty:
                    print("❌ No Namshi products collected. Skipping.")
                    continue
                if not context_label:
                    context_label = "whole_site"
                df_shop = collected_df
            else:
                expand = safe_input("Follow sub-categories? (y/n) [default: y]: ", default="y").strip().lower() in ("", "y", "yes")
                limit = _ask_int("Max products per category (0 = all)", 0, 0, 100000)
                if not context_label:
                    context_label = _label_from_targets(categories)
                resume = _ask_resume(namshi, "Namshi", "listing")
                collected_df = await namshi.run_category_products(
                    categories, max_products_per_target=limit or None, expand=expand, resume=resume)
                df_shop = collected_df

        # ── Action 6 : Category Products (Trendyol) ───────────────────────────
        elif action == 6 and platform == "trendyol":
            print(f"\nTrendyol categories — presets: {', '.join(trendyol.CATEGORY_PRESETS)}  (kozmetik = all beauty,")
            print("cilt-bakimi = skincare), or a slug / URL like cilt-bakimi-x-c85 copied from the site.")
            print("Listings run 36 products per page in the site's default order (the 'rank' column keeps it);")
            print("'kozmetik' alone counts ~376,000 items (the page says 100.000+), but the site only lets a category be read to page 138 (~5,000),")
            print("so set a limit if you want fewer (~4 s per page).")
            print("Type BEAUTY (beauty / personal-care categories) or ALL (every category) to SWEEP many categories at once.")
            categories = get_list_input("Category preset(s) / slug(s) / URL(s) / BEAUTY / ALL [Enter = cilt-bakimi]:") or ["cilt-bakimi"]
            sweep = [c for c in categories if c.strip().upper() in ("BEAUTY", "ALL", "*")]
            if sweep:
                collected_df = await _run_trendyol_sweep(["ALL"] if any(c.strip().upper() in ("ALL", "*") for c in sweep) else ["BEAUTY"])
                if collected_df is None or collected_df.empty:
                    print("❌ No Trendyol products collected. Skipping.")
                    continue
                if not context_label:
                    context_label = "sweep"
                df_shop = collected_df
            else:
                limit = _ask_int("Max products per category (0 = until the listing ends)", 360, 0, 1000000)
                if not context_label:
                    context_label = _label_from_targets(categories)
                resume = _ask_resume(trendyol, "Trendyol", "listing")
                collected_df = await trendyol.run_category_products(
                    categories, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df

        # ── Action 6 : Category Products (Noon) ───────────────────────────────
        elif action == 6 and platform == "noon":
            print(f"\nNoon categories — presets: {', '.join(noon.CATEGORY_PRESETS)}  (beauty = the whole")
            print("department), or the path after /uae-en/ (beauty/skin-care-16813/moisturizers) or a URL.")
            print("One listing shows 2,500 products at most, so sub-categories of bigger ones are read too —")
            print("set a limit unless you want a long run (~5 s per 50 products). No sales figures here.")
            categories = get_list_input("Category preset(s) / path(s) / URL(s) [Enter = skincare]:") or ["skincare"]
            limit = _ask_int("Max products per category (0 = all)", 500, 0, 1000000)
            if not context_label:
                context_label = _label_from_targets(categories)
            resume = _ask_resume(noon, "Noon", "listing")
            collected_df = await noon.run_category_products(
                categories, max_products_per_target=limit or None, resume=resume)
            df_shop = collected_df

        # ── Action 6 : Category Products (Pinduoduo) ──────────────────────────
        elif action == 6:
            print("\nPress Enter to pick from Pinduoduo's current category list, or type")
            print("Chinese names (美妆 = every sub-category, 美妆/面膜 = one) or paste URLs.")
            categories = get_list_input("Category name(s) / URL(s) [Enter = pick from list]:")
            default_limit = pinduoduo.DEFAULT_MAX_PRODUCTS_PER_CATEGORY
            limit_str = safe_input(
                f"Max products per sub-category [default: {default_limit}, "
                "0 = no limit — large runs get rate-limited]: "
            ).strip()
            limit = (int(limit_str) or None) if limit_str.isdigit() else default_limit

            resume = False
            saved = pinduoduo.category_checkpoint_summary()
            if saved:
                print(f"\n💾 Checkpoint from {saved['last_collected']}: {saved['rows']:,} rows in "
                      f"{', '.join(saved['categories'])}")
                answer = safe_input(
                    "Continue from it and skip those categories? (y/n) [default: y]: ", default="y"
                ).strip().lower()
                resume = answer in ("", "y", "yes")

            collected_df = await pinduoduo.run_category_products(
                categories,
                max_products_per_category=limit,
                ask=lambda prompt: asyncio.to_thread(safe_input, prompt),
                resume=resume,
            )
            df_shop = collected_df
            if not context_label and not collected_df.empty:
                context_label = _label_from_keywords(collected_df["category_l2"].unique().tolist())

        # ── Action 7 : TikTok Top Ads ─────────────────────────────────────────
        elif action == 7:
            default_country = tiktok_topads.DEFAULT_COUNTRY
            country = safe_input(f"Country code [default: {default_country}]: ",
                                 default=default_country).strip().upper() or default_country
            periods = _ask_periods(tiktok_topads.PERIODS)
            orders = list(tiktok_topads.SORT_OPTIONS)
            print("\nSort order (sets the rank column):")
            for i, key in enumerate(orders, 1):
                print(f"  [{i}] {tiktok_topads.SORT_OPTIONS[key]}")
            order_by = orders[_ask_int("Choose", 1, 1, len(orders)) - 1]
            print("\nIndustries: Enter = all industries in one list, or English names / ids from the")
            print("site's filter, comma separated, e.g.  Beauty & Personal Care , Haircare")
            industries = [s.strip() for s in safe_input("Industries: ").split(",") if s.strip()]
            max_items = _ask_int("Max ads per list (0 = all)", 0, 0, 100000)

            collected_df = await tiktok_topads.run_top_ads(
                country=country, periods=periods, industries=industries, order_by=order_by,
                max_items_per_list=max_items or None,
                ask=lambda prompt: asyncio.to_thread(safe_input, prompt),
            )
            if not context_label:
                context_label = _label_from_keywords([country] + industries)

        # ── Action 8 : TikTok trending hashtags ───────────────────────────────
        elif action == 8:
            default_country = tiktok_hashtags.DEFAULT_COUNTRY
            country = safe_input(f"Country code [default: {default_country}]: ",
                                 default=default_country).strip().upper() or default_country
            periods = _ask_periods(tiktok_hashtags.PERIODS)
            print("\nIndustries: Enter = all industries, or names / ids, comma separated:")
            print("  " + ", ".join(tiktok_hashtags.INDUSTRIES.values()))
            industries = [s.strip() for s in safe_input("Industries: ").split(",") if s.strip()]
            max_items = _ask_int("Max hashtags per list (0 = all 100)", 0, 0, 100)

            collected_df = await tiktok_hashtags.run_trending_hashtags(
                country=country, periods=periods, industries=industries,
                max_items_per_list=max_items or None,
                ask=lambda prompt: asyncio.to_thread(safe_input, prompt),
            )
            if not context_label:
                context_label = _label_from_keywords([country] + industries)

        # ── Action 9 : TikTok trending videos ─────────────────────────────────
        elif action == 9:
            countries = tiktok_videos.COUNTRIES
            country = safe_input(
                f"Country code — {', '.join(countries)} [default: {tiktok_videos.DEFAULT_COUNTRY}]: ",
                default=tiktok_videos.DEFAULT_COUNTRY,
            ).strip().upper() or tiktok_videos.DEFAULT_COUNTRY
            if country not in countries:
                print(f"❌ The video page only covers {', '.join(countries)}. Skipping.")
                continue
            periods = _ask_periods(tiktok_videos.PERIODS)
            sort_keys = list(tiktok_videos.SORTS)
            print("\nSort order (sets the rank column):")
            for i, key in enumerate(sort_keys, 1):
                print(f"  [{i}] {tiktok_videos.SORTS[key][1]}")
            raw = safe_input("Choose, comma separated, or ALL [default: 1]: ", default="1").strip()
            if raw.upper() == "ALL":
                sorts = sort_keys
            else:
                picks = [int(p) for p in re.findall(r"\d+", raw) if 1 <= int(p) <= len(sort_keys)]
                sorts = list(dict.fromkeys(sort_keys[p - 1] for p in picks)) or [sort_keys[0]]
            print("\nContent categories: Enter = all, or names / ids, comma separated:")
            print("  " + ", ".join(tiktok_videos.CATEGORIES.values()))
            categories = [s.strip() for s in safe_input("Categories: ").split(",") if s.strip()]
            max_items = _ask_int("Max videos per list (0 = all 100)", 0, 0, 100)

            collected_df = await tiktok_videos.run_trending_videos(
                country=country, periods=periods, sorts=sorts, categories=categories,
                max_items_per_list=max_items or None,
                ask=lambda prompt: asyncio.to_thread(safe_input, prompt),
            )
            if not context_label:
                context_label = _label_from_keywords([country] + categories)

        # ── Action 3 : Post detail (Lemon8) ───────────────────────────────────
        elif action == 3 and platform == "lemon8":
            source_df = collected_df
            if source_df is not None and not source_df.empty and "post_id" in source_df.columns:
                print(f"🔗 Using the {source_df['post_id'].nunique():,} post(s) from the previous step …")
            else:
                source_df = _get_lemon8_posts_input()
                if source_df is None or source_df.empty:
                    print("❌ No Lemon8 posts provided. Skipping.")
                    continue
                collected_df = source_df
                if not context_label:
                    context_label = "posts"
            df_for_detail = _ask_lemon8_post_count(source_df, "Post details", 2, 300)
            if df_for_detail.empty:
                print("ℹ️  0 posts picked — skipping details.")
                continue
            resume = _ask_lemon8_resume("detail")
            df_detail = await lemon8.run_post_detail(df_posts=df_for_detail, resume=resume)

        # ── Action 4 : Comments (Lemon8) ──────────────────────────────────────
        elif action == 4 and platform == "lemon8":
            # Prefer the detail file (comment counts → posts with 0 comments are skipped).
            source_df = next((d for d in (df_detail, collected_df)
                              if d is not None and not d.empty and "post_id" in d.columns), None)
            if source_df is not None:
                print(f"🔗 Using the {source_df['post_id'].nunique():,} post(s) from the previous step …")
            else:
                source_df = _get_lemon8_posts_input()
                if source_df is None or source_df.empty:
                    print("❌ No Lemon8 posts provided. Skipping.")
                    continue
                collected_df = source_df
                if not context_label:
                    context_label = "posts"
            print("\nLemon8 gives 2 comments per call (~1.5 s), plus one call per comment that has replies.")
            df_for_comments = _ask_lemon8_post_count(source_df, "Comments", 20, 50,
                                                     sort_cols=("comments", "likes"))
            if df_for_comments.empty:
                print("ℹ️  0 posts picked — skipping comments.")
                continue
            cap = _ask_int("Max comment + reply rows per post (0 = all)",
                           lemon8.DEFAULT_MAX_COMMENTS_PER_POST, 0, 100000)
            replies = safe_input("Include replies to comments? (y/n) [default: y]: ",
                                 default="y").strip().lower() not in ("n", "no")
            resume = _ask_lemon8_resume("comment")
            df_review = await lemon8.run_post_comments(
                df_posts=df_for_comments, max_comments_per_post=cap or None,
                include_replies=replies, resume=resume,
            )

        # ── Actions 3 / 4 / 5 ────────────────────────────────────────────────
        elif action in (3, 4, 5):
            product_urls = []
            if (
                collected_df is not None
                and not collected_df.empty
                and "product_url" in collected_df.columns
            ):
                product_urls = collected_df["product_url"].dropna().unique().tolist()
                print(f"🔗 Auto-feeding {len(product_urls)} URL(s) from previous step …")
            else:
                prompt = "Enter product URL(s):" if action == 3 else "Enter product URL(s) for reviews:"
                product_urls, df_loaded = get_product_urls_or_file(prompt)
                if df_loaded is not None:
                    collected_df = df_loaded
                if not context_label:
                    context_label = _label_from_urls(product_urls)

            if not product_urls:
                print("❌ No product URLs provided. Skipping.")
                continue

            if action == 3:
                if platform == "shopee":
                    df_detail = await shopee.run_product_detail(product_urls)
                elif platform == "lazada":
                    df_detail = (
                        await lazada.run_product_detail(df_product=collected_df)
                        if collected_df is not None and not collected_df.empty
                        else await lazada.run_product_detail(product_urls=product_urls)
                    )
                    collected_df = df_detail
                elif platform == "watsons":
                    result = await watsons.run_product_detail(product_urls=product_urls, df_product=collected_df)
                    collected_df = result
                    df_detail = result
                elif platform == "konvy":
                    result = await konvy.run_product_detail(product_urls=product_urls, df_product=collected_df)
                    collected_df = result
                    df_detail = result
                elif platform == "pinduoduo":
                    df_detail = await pinduoduo.run_product_detail(product_urls=product_urls, df_product=collected_df)
                elif platform == "taobao":
                    coverage = taobao.DEFAULT_SALES_COVERAGE
                    if collected_df is not None and not collected_df.empty and "sold_count" in collected_df.columns:
                        default_pct = int(taobao.DEFAULT_SALES_COVERAGE * 100)
                        pct_str = safe_input(
                            "Open product pages for the best sellers making up what % of sales? "
                            f"[default: {default_pct}, 100 = every item]: "
                        ).strip()
                        pct = int(pct_str) if pct_str.isdigit() and 0 < int(pct_str) <= 100 else default_pct
                        coverage = None if pct >= 100 else pct / 100
                        picked = len(taobao.select_best_sellers(collected_df, coverage))
                        limit = taobao.DAILY_DETAIL_LIMIT
                        print(f"   → {picked:,} item(s)" + (
                            f"; budget {limit} pages/day ({taobao.detail_quota_left()} left today) "
                            f"→ about {-(-picked // limit)} day(s) in total" if limit else ""))
                    resume = _ask_resume(taobao, "Taobao", "detail")
                    df_detail = await taobao.run_product_detail(
                        product_urls=product_urls, df_product=collected_df,
                        sales_coverage=coverage, resume=resume,
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail
                elif platform == "superdrug":
                    resume = _ask_resume(superdrug, "Superdrug", "detail")
                    df_detail = await superdrug.run_product_detail(
                        product_urls=product_urls, df_product=collected_df, resume=resume
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail
                elif platform == "tesco":
                    resume = _ask_resume(tesco, "Tesco", "detail")
                    df_detail = await tesco.run_product_detail(
                        product_urls=product_urls, df_product=collected_df, resume=resume
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail
                elif platform == "amazon_uk":
                    df_for_detail = collected_df
                    if (6 in selected_actions and collected_df is not None
                            and "best_rank" in collected_df.columns and len(product_urls) > 100):
                        # a category crawl finds thousands of products — product pages are the slow part
                        n_open = _ask_int(f"{len(product_urls):,} products found. Open product pages for how "
                                          "many (best ranked first)", 100, 1, len(product_urls))
                        df_for_detail = collected_df.head(n_open)
                        product_urls = df_for_detail["product_url"].dropna().tolist()
                    resume = _ask_resume(amazon_uk, "Amazon UK", "detail")
                    df_detail = await amazon_uk.run_product_detail(
                        product_urls=product_urls, df_product=df_for_detail, resume=resume
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail
                elif platform == "multybeauty":
                    has_df = (collected_df is not None and not collected_df.empty
                              and "product_url" in collected_df.columns)
                    df_for_detail = _ask_multybeauty_detail_count(collected_df) if has_df else None
                    resume = _ask_resume(multybeauty, "MULTY Beauty", "detail")
                    df_detail = await multybeauty.run_product_detail(
                        product_urls=None if has_df else product_urls,
                        df_product=df_for_detail, resume=resume,
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail
                elif platform in ("pchome", "namshi", "trendyol", "noon"):
                    scraper, site, seconds = {
                        "pchome": (pchome, "PChome", 2.5),
                        "namshi": (namshi, "Namshi", 4.0),
                        "trendyol": (trendyol, "Trendyol", 4.5),
                        "noon": (noon, "Noon", 4.5),
                    }[platform]
                    has_df = (collected_df is not None and not collected_df.empty
                              and "product_url" in collected_df.columns)
                    df_for_detail = _ask_detail_count(collected_df, site, seconds) if has_df else None
                    resume = _ask_resume(scraper, site, "detail")
                    df_detail = await scraper.run_product_detail(
                        product_urls=None if has_df else product_urls,
                        df_product=df_for_detail, resume=resume,
                    )
                    if collected_df is None or collected_df.empty:
                        collected_df = df_detail

            elif action == 4:
                if platform == "shopee":
                    df_review = await shopee.run_product_reviews_with_comments(product_urls)
                elif platform == "lazada":
                    df_review = await lazada.run_reviews(product_urls)
                elif platform == "watsons":
                    df_review = await watsons.run_product_reviews(product_urls=product_urls, df_product=collected_df)
                elif platform == "konvy":
                    # Konvy's review API is keyed by product_id (not product_url) —
                    # pulled from the 'product_id' column collected_df already has
                    # from a prior action 1/3 detail scrape.
                    df_review = await konvy.run_product_reviews(df_product=collected_df)
                elif platform == "pinduoduo":
                    df_review = await pinduoduo.run_product_reviews(product_urls=product_urls, df_product=collected_df)
                elif platform == "superdrug":
                    default_cap = superdrug.DEFAULT_MAX_REVIEWS_PER_PRODUCT
                    cap_str = safe_input(
                        f"Max reviews per product [default: {default_cap}, 0 = all]: "
                    ).strip()
                    cap = (int(cap_str) or None) if cap_str.isdigit() else default_cap
                    resume = _ask_resume(superdrug, "Superdrug", "review")
                    df_review = await superdrug.run_product_reviews(
                        product_urls=product_urls, df_product=collected_df,
                        max_reviews_per_product=cap, resume=resume,
                    )
                elif platform == "tesco":
                    default_cap = tesco.DEFAULT_MAX_REVIEWS_PER_PRODUCT
                    cap_str = safe_input(
                        f"Max reviews per product [default: {default_cap}, 0 = all — 10 per click, slow]: "
                    ).strip()
                    cap = (int(cap_str) or None) if cap_str.isdigit() else default_cap
                    resume = _ask_resume(tesco, "Tesco", "review")
                    df_review = await tesco.run_product_reviews(
                        product_urls=product_urls, df_product=collected_df,
                        max_reviews_per_product=cap, resume=resume,
                    )
                elif platform == "amazon_uk":
                    # Only the reviews printed on each product page — pages already
                    # opened by action 3 in this run are reused, not reloaded.
                    resume = _ask_resume(amazon_uk, "Amazon UK", "review")
                    df_review = await amazon_uk.run_product_reviews(
                        product_urls=product_urls, df_product=collected_df, resume=resume,
                    )
                elif platform == "multybeauty":
                    # The listing / detail file carries rating (and review_count) for every
                    # product, so products without reviews are skipped without a call.
                    source_df = (collected_df if collected_df is not None and not collected_df.empty
                                 else df_detail)
                    has_df = source_df is not None and not source_df.empty
                    resume = _ask_resume(multybeauty, "MULTY Beauty", "review")
                    df_review = await multybeauty.run_product_reviews(
                        product_urls=None if has_df else product_urls,
                        df_product=source_df if has_df else None, resume=resume,
                    )
                elif platform in ("pchome", "trendyol", "noon"):
                    # Only the reviews carried by each product page (PChome ≤ 10, Trendyol ≤ 20,
                    # Noon ≤ 5). A listing / detail file has the rating or review count, so
                    # unrated products are skipped without a call.
                    scraper, site, seconds = {
                        "pchome": (pchome, "PChome", 2.5),
                        "trendyol": (trendyol, "Trendyol", 4.5),
                        "noon": (noon, "Noon", 4.5),
                    }[platform]
                    source_df = (collected_df if collected_df is not None and not collected_df.empty
                                 else df_detail)
                    has_df = source_df is not None and not source_df.empty
                    if has_df:
                        source_df = _ask_detail_count(source_df, site, seconds)
                    resume = _ask_resume(scraper, site, "review")
                    df_review = await scraper.run_product_reviews(
                        product_urls=None if has_df else product_urls,
                        df_product=source_df if has_df else None, resume=resume,
                    )

            elif action == 5:
                if platform == "shopee":
                    df_review = await shopee.run_product_reviews_by_stars(product_urls)
                else:
                    df_review = await lazada.run_reviews(product_urls)

    # ── 4. Combined output ────────────────────────────────────────────────────
    # Tesco / Amazon UK / Taobao listings come from action 1 (search), so it counts as the "shop" sheet
    ran_shop   = bool({2, 6} & set(selected_actions)) or (
        platform in ("tesco", "amazon_uk", "taobao", "multybeauty", "lemon8", "pchome") and 1 in selected_actions)
    ran_detail = 3 in selected_actions
    ran_review = bool({4, 5} & set(selected_actions))

    if sum([ran_shop, ran_detail, ran_review]) >= 2:
        print_header("📦 Building Combined Output File")
        _save_combined_excel(
            platform=platform,
            selected_actions=selected_actions,
            context_label=context_label,
            df_shop=df_shop,
            df_detail=df_detail,
            df_review=df_review,
            key="post_id" if platform == "lemon8" else "product_url",
        )

    print_header("✅ All Selected Tasks Complete!")


# ════════════════════════════════════════════════════════════════════════════════
# Entry-point menu
# ════════════════════════════════════════════════════════════════════════════════

async def main() -> None:
    print_header("🤖 E-Commerce Scraper Agent")
    print(
        "\n  [A]  Auto-Pipeline  — load shop/brand URLs from memory file\n"
        f"       ({MEMORY_FILE})\n\n"
        "  [M]  Manual Mode   — select platform & actions interactively\n"
    )
    mode = safe_input("Choose mode (A / M) [default: A]: ", default="A").strip().upper() or "A"

    if mode == "A":
        # Optionally override the memory file path
        custom = safe_input(
            f"Memory file path [press Enter for default:\n  {MEMORY_FILE}]: "
        ).strip().strip('"').strip("'")
        mem_path = Path(custom) if custom else MEMORY_FILE
        await run_auto_pipeline(mem_path)
    else:
        await run_manual_pipeline()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n🛑 Interrupted by user. Exiting gracefully.")
        sys.exit(0)