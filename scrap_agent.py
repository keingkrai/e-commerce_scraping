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
  → home screen: [1] pick platform + tasks and answer the questions, or
    [2] load shop / brand URLs from the JSON memory file (Auto).
    Look & feel lives in ui.py, the task descriptions in cli_text.py.
"""

import asyncio
import functools
import inspect
import json
import os
import re
import signal
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd

import cli_text
import ui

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
# Run gate — "check before you start" (manual mode)
# ════════════════════════════════════════════════════════════════════════════════
# Every scraper module is wrapped in _Gated.  In manual mode the first thing an async
# run_*() does is show what is about to run (the answers given so far) and wait for
# Enter; its DataFrame result is counted for the summary at the end.  Everything else
# (constants, *_summary(), create_*_session()) passes straight through, and the auto
# pipeline (gate off) is untouched.

_RUN: Dict[str, object] = {"gate": False, "platform": "", "action": -1, "results": []}

# run_* functions that are really a different task from the action being run
_TASK_OF_FUNCTION: Dict[str, int] = {
    "run_product_detail": 3, "run_post_detail": 3,
    "run_product_reviews": 4, "run_product_reviews_with_comments": 4,
    "run_reviews": 4, "run_post_comments": 4,
    "run_product_reviews_by_stars": 5,
}


# ── Ctrl+C ────────────────────────────────────────────────────────────────────
# While a scraper runs (gate on) the first Ctrl+C cancels just that call: the scraper's own
# clean-up runs (browser closed; Taobao also saves what it has) and control returns to the menu
# with a summary.  Anywhere else — a menu, or a second press while it is still stopping — Ctrl+C
# leaves the program.  At one of a job's questions Ctrl+C cancels the job (ui.interrupt_cancels).

_INT: Dict[str, object] = {"task": None, "loop": None, "pressed": False}
_PENDING_READS = 0          # safe_input() calls blocked on stdin right now (they run in worker threads)


def _on_sigint(signum, frame) -> None:
    task, loop = _INT["task"], _INT["loop"]
    if task is not None and loop is not None and not task.done() and not _INT["pressed"]:
        _INT["pressed"] = True
        loop.call_soon_threadsafe(task.cancel)      # also wakes the event loop up
        return
    raise KeyboardInterrupt


async def _run_interruptible(coro):
    """Await a scraper call as its own task so Ctrl+C can stop it without stopping the program."""
    loop = asyncio.get_running_loop()
    task = loop.create_task(coro)
    _INT.update(task=task, loop=loop, pressed=False)
    ui.note("Ctrl+C = หยุดงานนี้ (ไฟล์ checkpoint ที่บันทึกไว้แล้วยังอยู่) · กดซ้ำ = ออกจากโปรแกรมทันที")
    try:
        return await task
    except asyncio.CancelledError:
        me = asyncio.current_task()
        outer_cancelled = bool(me is not None and getattr(me, "cancelling", lambda: 0)())
        if _INT["pressed"] and not outer_cancelled:     # our Ctrl+C, not someone cancelling the whole run
            print()
            ui.warn("หยุดงานนี้แล้ว")
            raise ui.Interrupted from None
        raise
    finally:
        _INT.update(task=None, pressed=False)


class _Gated:
    def __init__(self, module):
        self._module = module

    def __getattr__(self, name):
        attr = getattr(self._module, name)
        if not (name.startswith("run_") and inspect.iscoroutinefunction(attr)):
            return attr

        @functools.wraps(attr)
        async def gated(*args, **kwargs):
            if not _RUN["gate"]:
                return await attr(*args, **kwargs)
            _review_before_run(name)
            result = await _run_interruptible(attr(*args, **kwargs))
            rows = len(result) if isinstance(result, pd.DataFrame) else None
            _RUN["results"].append((_task_label(name), rows))
            return result

        return gated


shopee, lazada, watsons, konvy = (_Gated(m) for m in (shopee, lazada, watsons, konvy))
pinduoduo, taobao, superdrug, tesco = (_Gated(m) for m in (pinduoduo, taobao, superdrug, tesco))
amazon_uk, tiktok_topads, tiktok_hashtags = (_Gated(m) for m in (amazon_uk, tiktok_topads, tiktok_hashtags))
tiktok_videos, multybeauty, lemon8, pchome = (_Gated(m) for m in (tiktok_videos, multybeauty, lemon8, pchome))
namshi, trendyol, noon = (_Gated(m) for m in (namshi, trendyol, noon))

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
        ui.warn(f"ไม่พบไฟล์รายการ: {path}")
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        ui.ok(f"อ่านไฟล์รายการแล้ว: {path}")
        return data
    except Exception as exc:
        ui.fail(f"อ่านไฟล์รายการไม่ได้: {exc}")
        return None


def _peek_memory(path: Path) -> Optional[int]:
    """How many platforms the memory file lists URLs for (None = missing / unreadable). Silent."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return sum(1 for p in PLATFORM_URL_KEYS if extract_urls_for_platform(data, p))
    except Exception:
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
    ui.heading(title)


def safe_input(prompt: str, default: str = "") -> str:
    """Plain input() for the prompts the scrapers write themselves (the ask= callbacks);
    falls back to `default` instead of crashing when stdin hits EOF."""
    global _PENDING_READS
    _PENDING_READS += 1
    try:
        return ui.read(prompt, default)
    finally:
        _PENDING_READS -= 1


def get_list_input(question: str, hint: str = "", default=None) -> List[str]:
    return ui.ask_list(question, hint, default)


def load_df_from_file(file_path: str) -> Optional[pd.DataFrame]:
    path = Path(file_path.strip().strip('"').strip("'"))
    if not path.exists():
        ui.fail(f"ไม่พบไฟล์: {path}")
        return None
    try:
        df = (
            pd.read_excel(path)
            if path.suffix.lower() in (".xlsx", ".xls")
            else pd.read_csv(path)
        )
    except Exception as exc:
        ui.fail(f"อ่านไฟล์ '{path}' ไม่ได้: {exc}")
        return None
    if "product_url" not in df.columns:
        ui.fail(f"'{path.name}' ไม่มีคอลัมน์ product_url (มี: {', '.join(map(str, df.columns))})")
        return None
    if df.empty:
        ui.fail(f"'{path.name}' ไม่มีข้อมูล")
        return None
    ui.ok(f"อ่านไฟล์ '{path.name}' แล้ว {len(df):,} แถว")
    return df


def get_product_urls_or_file(question: str):
    how = ui.ask_choice(
        question,
        [("1", "วางลิงก์เอง", "คั่นด้วยคอมมา"),
         ("2", "เลือกไฟล์", ".xlsx / .xls / .csv ที่มีคอลัมน์ product_url")],
        default="1",
    )
    if how == "2":
        while True:
            file_path = ui.ask_text("ที่อยู่ไฟล์ (path)", strip_quotes=True)
            if not file_path:
                ui.fail("ยังไม่ได้ใส่ที่อยู่ไฟล์ — เปลี่ยนเป็นวางลิงก์เอง")
                break
            df_loaded = load_df_from_file(file_path)
            if df_loaded is not None:
                urls = df_loaded["product_url"].dropna().unique().tolist()
                return urls, df_loaded
            if not ui.ask_yes_no("ลองไฟล์อื่นไหม?", default=True):
                break

    urls = get_list_input("ลิงก์สินค้า", "วางได้หลายลิงก์ คั่นด้วยคอมมา")
    return urls, None


def get_brand_map_input() -> dict:
    ui.head("แบรนด์ของ Watsons",
            "พิมพ์ 1 แบรนด์ต่อ 1 บรรทัด ในรูป  ชื่อแบรนด์ | ลิงก์\n"
            "ลิงก์คือหน้าแบรนด์ เช่น https://www.watsons.co.th/en/all-brands/list/…\n"
            "ครบแล้วกด Enter บรรทัดว่าง 1 ครั้ง")
    brand_map: Dict[str, str] = {}
    while True:
        entry = ui.read(ui.prompt(), "").strip()
        if not entry:
            break
        if "|" not in entry:
            ui.warn("ข้ามบรรทัดนี้ — ต้องเป็นรูป  ชื่อแบรนด์ | ลิงก์")
            continue
        name, url = entry.split("|", 1)
        name, url = name.strip(), url.strip()
        if name and url:
            brand_map[name] = url
    ui.record("แบรนด์ Watsons", f"{len(brand_map)} แบรนด์: " + ui.truncate(", ".join(brand_map), 50) if brand_map else "—")
    return brand_map


def _ask_int(question: str, default: int, lo: int, hi: int, hint: str = "", zero: str = "") -> int:
    """Whole number between lo and hi; Enter = default; anything else asks again."""
    return ui.ask_int(question, default, lo, hi, hint, zero)


def _ask_periods(choices) -> List[int]:
    """Periods in days, picked from `choices` (comma separated).
    Enter or ALL = every one (the default)."""
    shown = ", ".join(str(p) for p in choices)
    raw = ui.ask_text("ช่วงเวลา (วัน)", f"เลือกจาก {shown} คั่นด้วยคอมมา · ALL = ทุกช่วง", default="ALL").strip()
    if not raw or raw.upper() == "ALL":
        return list(choices)
    numbers = [int(p) for p in re.findall(r"\d+", raw)]
    ignored = [p for p in numbers if p not in choices]
    if ignored:
        ui.warn(f"ข้าม {', '.join(map(str, ignored))} — เว็บไม่มีช่วงเวลานี้")
    picked = list(dict.fromkeys(p for p in numbers if p in choices))
    if not picked:
        ui.warn("ไม่มีช่วงเวลาที่ใช้ได้ — ใช้ ALL แทน")
    return picked or list(choices)


def _fed(noun: str, count: int) -> None:
    """The previous step's result is used as this step's input."""
    ui.info(f"ใช้ {count:,} {noun}จากขั้นก่อนหน้า")
    ui.record(f"{noun}ที่ใช้", f"{count:,} (จากขั้นก่อนหน้า)")


def _is_all_brands_request(urls: List[str]) -> bool:
    """WATSONS_LINK / KONVY_LINK containing ALL (or *) means: every brand on that site's brand list."""
    return any(u.strip().upper() in ("ALL", "*") for u in urls)


def _ask_continue(summary: str, skip_what: str) -> bool:
    """A checkpoint exists: continue from it (True) or start over (False)."""
    ui.warn("พบงานที่ค้างไว้ — " + summary)
    return ui.ask_choice(
        "ทำต่อหรือเริ่มใหม่?",
        [("1", "ทำต่อ", f"ข้าม{skip_what}ที่เสร็จแล้ว (แนะนำ)"),
         ("2", "เริ่มใหม่ทั้งหมด", "")],
        default="1",
    ) == "1"


async def _run_konvy_all_brands() -> Optional[pd.DataFrame]:
    """Ask the all-brands options, then run konvy.run_all_brands()."""
    ui.explain(
        "โหมดทุกแบรนด์ของ Konvy: อ่านรายชื่อแบรนด์จาก brand.php (ราว 1,200 แบรนด์) แล้วไล่เปิดหน้าของแต่ละแบรนด์ "
        "(konvy.com/brand/<ชื่อ>/ หน้าละ 40 สินค้า) พร้อมเทียบจำนวนสินค้ากับตัวเลขที่ Konvy แสดง",
        "บันทึกความคืบหน้าทุกครั้งที่จบ 1 แบรนด์ จึงหยุดแล้วทำต่อได้ · เอาแค่รายการจะเร็ว "
        "แต่ถ้าเอารายละเอียดครบต้องเปิดทีละหน้าสินค้า (ใช้เวลาเป็นวัน)",
    )
    detail = ui.ask_yes_no(
        "เก็บรายละเอียดสินค้าครบด้วยไหม?", default=True,
        hint="n = ได้แค่แบรนด์ + ชื่อสินค้า + ลิงก์ (เร็วกว่ามาก) แล้วค่อยเติมรายละเอียดด้วยข้อ 3",
        yes="เก็บครบ", no="เฉพาะรายการ",
    )
    only = get_list_input("เฉพาะแบรนด์เหล่านี้", "Enter = ทุกแบรนด์")
    max_brands = _ask_int("จำนวนแบรนด์ในรอบนี้", 0, 0, 5000, "0 = ทั้งหมดที่เหลือ", zero="ทั้งหมดที่เหลือ") or None
    brands_file = ui.ask_text(
        "ไฟล์รายชื่อแบรนด์ (ไม่บังคับ)",
        "ไฟล์ .csv / .xlsx ที่มีคอลัมน์ name (และ slug ถ้ามี)\nEnter = อ่านรายชื่อจากหน้าแบรนด์ของ Konvy",
        strip_quotes=True,
    ) or None

    resume = False
    saved = konvy.all_brands_checkpoint_summary(detail)
    if saved:
        resume = _ask_continue(
            f"เมื่อ {saved['last_collected']} · เสร็จแล้ว {saved['brands_done']:,} แบรนด์ · {saved['products']:,} สินค้า",
            "แบรนด์")

    return await konvy.run_all_brands(
        detail=detail, only=only or None, max_brands=max_brands, resume=resume,
        brands_file=brands_file,
    )


async def _run_watsons_all_brands() -> Optional[pd.DataFrame]:
    """Ask the all-brands options, then run watsons.run_all_brands()."""
    ui.explain(
        "โหมดทุกแบรนด์ของ Watsons: ไล่ตามรายชื่อแบรนด์ทั้งหมด (ราว 755 แบรนด์) ทีละหน้าแบรนด์ "
        "ทุกหน้า (ทั้งหน้าแบรนด์และหน้าสินค้า) ห่างกัน ~10 วินาที ตาม Crawl-delay 10 ใน robots.txt",
        "บันทึกความคืบหน้าทุกครั้งที่จบ 1 แบรนด์ จึงหยุดแล้วทำต่อได้ — ถ้าเอารายละเอียดครบจะใช้เวลาหลายวัน "
        "ถ้า Watsons บล็อก ระบบจะพัก 15/30/60 นาทีแล้วทำต่อเอง",
        "robots.txt ยังขอให้เข้าช่วง 04:00–08:45 UTC (11:00–15:45 เวลาไทย)",
    )
    detail = ui.ask_yes_no(
        "เก็บรายละเอียดสินค้าครบด้วยไหม?", default=True,
        hint="n = ได้แค่แบรนด์ + ชื่อสินค้า + ลิงก์ (เร็วกว่ามาก) แล้วค่อยเติมรายละเอียดด้วยข้อ 3",
        yes="เก็บครบ", no="เฉพาะรายการ",
    )
    only = get_list_input("เฉพาะแบรนด์เหล่านี้", "Enter = ทุกแบรนด์")
    max_brands = _ask_int("จำนวนแบรนด์ในรอบนี้", 0, 0, 5000, "0 = ทั้งหมดที่เหลือ", zero="ทั้งหมดที่เหลือ") or None

    resume = False
    saved = watsons.all_brands_checkpoint_summary(detail)
    if saved:
        resume = _ask_continue(
            f"เมื่อ {saved['last_collected']} · เสร็จแล้ว {saved['brands_done']:,} แบรนด์ · {saved['products']:,} สินค้า",
            "แบรนด์")

    return await watsons.run_all_brands(
        detail=detail, only=only or None, max_brands=max_brands, resume=resume,
    )


async def _run_namshi_whole_site() -> Optional[pd.DataFrame]:
    """Ask the whole-site options, then run namshi.run_whole_site()."""
    ui.explain("โหมดทั้งเว็บของ Namshi: อ่านสินค้าทุกชิ้นของหน้าร้าน UAE จากหน้ารายการที่เปิดให้ทุกคนดู")
    ui.attention(
        "Namshi แยกคนออกจากโปรแกรมอัตโนมัติ",
        "หน้าเว็บจะเปิดในหน้าต่าง Chrome จริง (Playwright) — ต้องเปิดค้างไว้ ย่อได้ แต่ถ้าปิดงานจะหยุด "
        "และไม่มีการปลอมตัวใด ๆ",
        "ครั้งล่าสุดที่ลองบนเครื่องของผู้พัฒนา (2026-12-14) เว็บให้อ่านแค่หน้าแรก ๆ แล้วปฏิเสธ session "
        "จึงทำงานยาวไม่ได้ — งานจะหยุดเองเมื่อหลายหน้าไม่ตอบ และเก็บเท่าที่ได้ไว้ · อาจใช้ได้บนเครือข่ายอื่น",
    )
    ui.explain(
        "ขนาดใหญ่มาก: women-clothing อย่างเดียวราว 159,000 ชิ้น, kids ~65,000, home ~23,000 · "
        "หน้าละ ~60 ชิ้น ~1.8 MB ห่างกัน 3–5 วินาที — ถ้าเอาทั้งเว็บคาดว่าเป็นหลายชั่วโมง (น่าจะเกินวัน) "
        "และใช้ข้อมูลหลาย GB · ทุกหน้ารายการบันทึกทันทีที่อ่านเสร็จ จึงหยุด (Ctrl+C) แล้วทำต่อได้",
        "รายการที่เว็บนับเกิน ~10,000 ชิ้นจะถูกแยกเป็นหมวดย่อย แล้วเป็นแบรนด์ · ส่วนที่ยังอ่านไม่ครบจะอยู่ในไฟล์ coverage · "
        "ราคาและป้ายยอดขายเป็นของตอนที่อ่านแต่ละหน้า",
    )
    if not ui.ask_yes_no("ยังจะลองทำไหม?", default=False):
        ui.info("ยกเลิกแล้ว — ยังไม่ได้เก็บข้อมูล")
        return None
    only = get_list_input(
        "เฉพาะแผนกเหล่านี้",
        f"แผนกที่มี: {', '.join(namshi.SITE_SEEDS)}\nเช่น women-beauty, men-beauty · Enter = ทุกแผนก")

    verify = ui.ask_yes_no(
        "ตรวจทุกแบรนด์ในดัชนีหลังเก็บเสร็จไหม?", default=True,
        hint="หาสินค้าที่การแยกหมวดตกหล่น · ราว 1,600 request ≈ 2 ชั่วโมง · แบรนด์ที่ยังขาดจะถูกอ่านให้ครบ",
        yes="ตรวจ", no="ไม่ตรวจ",
    )

    resume = False
    saved = namshi.site_checkpoint_summary()
    if saved:
        resume = _ask_continue(
            f"เมื่อ {saved['last_collected']} · เสร็จแล้ว {saved['listings_done']:,} รายการ · {saved['products']:,} สินค้า",
            "รายการ")

    return await namshi.run_whole_site(seeds=only or None, verify_brands=verify, resume=resume)


async def _run_trendyol_sweep(default_scope: List[str]) -> Optional[pd.DataFrame]:
    """Ask the sweep options, show what the scope matches, then run trendyol.run_whole_site()."""
    ui.explain(
        "โหมดกวาดหลายหมวดของ Trendyol: เลือกหมวดจากแผนผังเว็บ (sitemap) ของ Trendyol เอง ราว 3,700 หมวด",
        "ไม่ใช่ทั้งแคตตาล็อก (หลายสิบล้านชิ้น): เว็บให้อ่านแต่ละหมวดได้ถึงหน้าที่ 138 (~5,000 ชิ้น) เท่านั้น "
        "หมวดที่มีมากกว่านั้นจะถูกอ่านเป็นหน้าแบรนด์ในหมวดด้วย",
        "หน้าละ 36 ชิ้น ห่างกัน 3–6 วินาที — กวาดหมวดความงามใช้เวลาหลายชั่วโมง, ALL ใช้เวลาเป็นสัปดาห์ · "
        "ทุกหมวดที่เสร็จจะถูกบันทึก หยุด (Ctrl+C) แล้วทำต่อได้",
    )
    ui.attention(
        "เงื่อนไขการใช้งานของ Trendyol",
        "มีรายงานว่าเงื่อนไขห้ามดึงข้อมูลอัตโนมัติโดยไม่ได้รับความยินยอมเป็นลายลักษณ์อักษร "
        "(โปรแกรมนี้ไม่ได้อ่านเงื่อนไขนั้น) — ตรวจสอบก่อนนำข้อมูลไปใช้",
    )
    scope = get_list_input(
        "ขอบเขต",
        "BEAUTY = หมวดที่ชื่อเกี่ยวกับความงาม/ของใช้ส่วนตัว (makyaj, cilt-bakim, sac-bakim, parfum, …)\n"
        "ALL = ทุกหมวด · หรือพิมพ์คำ / slug / id เช่น sampuan , makyaj-x-c100 , 100",
        default=default_scope,
    )

    matched = await trendyol.list_site_categories(scope)
    if not matched:
        ui.fail("ไม่พบหมวดที่ตรงกัน (หรืออ่านแผนผังหมวดของเว็บไม่ได้)")
        return None
    print()
    ui.ok(f"{len(matched):,} หมวดตรงกับ {', '.join(scope)} — แสดงหมวดแรก ๆ:")
    for slug, cid in matched[:30]:
        print(f"      {cid:>7}  {slug}")
    if len(matched) > 30:
        print(f"      … และอีก {len(matched) - 30:,} หมวด (บันทึกรายการเต็มตอนเริ่มงาน)")
    if not ui.ask_yes_no(f"กวาด {len(matched):,} หมวดนี้ไหม?", default=False):
        ui.info("ยกเลิกแล้ว — ยังไม่ได้เก็บข้อมูล")
        return None

    split = ui.ask_yes_no(
        "หมวดที่มีเกิน 4,968 ชิ้น ให้อ่านเป็นหน้าแบรนด์ในหมวดด้วยไหม?", default=True,
        hint="ดาวน์โหลด sitemap ราว 100 MB ครั้งเดียว · ได้หน้ามากขึ้นมาก แต่ไปไกลกว่า ~5,000 ชิ้นแรกได้",
        yes="อ่านด้วย", no="ไม่อ่าน",
    )

    resume = False
    saved = trendyol.site_checkpoint_summary()
    if saved:
        resume = _ask_continue(
            f"เมื่อ {saved['last_collected']} · เสร็จแล้ว {saved['listings_done']:,} หมวด · {saved['products']:,} สินค้า",
            "หมวด")

    return await trendyol.run_whole_site(scope, split_by_brand=split, resume=resume)


def _ask_resume(scraper, site: str, kind: str) -> bool:
    """Offer to continue a listing / detail / review run from its checkpoint."""
    saved = scraper.checkpoint_summary(kind)
    if not saved:
        return False
    kinds = {"listing": "รายการสินค้า", "detail": "รายละเอียด", "review": "รีวิว"}
    what = (f"คำค้น {', '.join(saved['keywords'])}" if kind == "listing" and saved.get("keywords")
            else f"{saved['products']:,} สินค้า")
    skip = "คำค้น/เป้าหมาย" if kind == "listing" else "สินค้า"
    return _ask_continue(
        f"{site} · {kinds.get(kind, kind)} · เมื่อ {saved['last_collected']} · {saved['rows']:,} แถว · {what}", skip)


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
    ui.warn(f"รายละเอียดใช้ ~1.5 วินาที/ชิ้น — ทั้ง {total:,} ชิ้น ≈ {minutes:.0f} นาที "
            "(หยุดได้ แล้วทำต่อด้วยข้อ 3 ทีหลัง)")
    n_open = _ask_int("เปิดรายละเอียดกี่ชิ้น", total, 0, total, "เรียงขายดีสุดก่อน · 0 = ข้าม", zero="ข้าม")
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
    ui.warn(f"หน้าสินค้าของ {site} ใช้ ~{seconds_each:g} วินาที/หน้า — ทั้ง {total:,} ชิ้น ≈ "
            f"{total * seconds_each / 60:.0f} นาที (หยุดได้ แล้วทำต่อด้วยข้อ 3 ทีหลัง)")
    n_open = _ask_int("เปิดรายละเอียดกี่ชิ้น", total, 0, total, "นับจากต้นรายการ · 0 = ข้าม", zero="ข้าม")
    return df_unique.head(n_open)


def _ask_pchome_options() -> tuple:
    """(max products per keyword, sort key) for PChome searches."""
    limit = _ask_int("จำนวนสินค้าสูงสุดต่อคำค้น", 200, 0, 2000,
                     "PChome ให้ได้สูงสุด 2,000 ชิ้นต่อคำค้น (หน้าละ 20 · ~2 วินาที/หน้า)\n0 = เท่าที่เว็บให้",
                     zero="เท่าที่เว็บให้")
    keys = list(pchome.SORTS)
    pick = ui.ask_choice(
        "เรียงตาม",
        [(str(i), pchome.SORTS[k][1], "") for i, k in enumerate(keys, 1)],
        default=str(keys.index(pchome.DEFAULT_SORT) + 1),
    )
    return (limit or None), keys[int(pick) - 1]


def _ask_lemon8_resume(kind: str) -> bool:
    """Offer to continue a Lemon8 feed / scan / detail / comment run from its checkpoint."""
    saved = lemon8.checkpoint_summary(kind)
    if not saved:
        return False
    if kind == "feed":
        what = ", ".join(f"{feed} {n:,}" for feed, n in (saved.get("feeds") or {}).items())
        ui.warn(f"พบงานที่ค้างไว้ — ฟีด · เมื่อ {saved['last_collected']} · {saved['rows']:,} โพสต์ ({what})")
        return ui.ask_choice(
            "ทำต่อหรือเริ่มใหม่?",
            [("1", "ทำต่อ", "เก็บโพสต์เดิมไว้ แล้วเติมแต่ละฟีดให้ถึงจำนวนใหม่ (แนะนำ)"),
             ("2", "เริ่มใหม่ทั้งหมด", "")],
            default="1",
        ) == "1"
    if kind == "scan":
        return _ask_continue(
            f"สแกนแบรนด์/คำค้น · เมื่อ {saved['last_collected']} · เสร็จแล้ว {saved.get('brands', saved['rows']):,} รายการ",
            "แบรนด์")
    rows = f"{saved['rows']:,} แถวคอมเมนต์ จาก " if kind == "comment" else ""
    label = "คอมเมนต์" if kind == "comment" else "รายละเอียดโพสต์"
    return _ask_continue(f"{label} · เมื่อ {saved['last_collected']} · {rows}{saved['posts']:,} โพสต์", "โพสต์")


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
    order = {"comments": "คอมเมนต์เยอะสุดก่อน", "likes": "ไลก์เยอะสุดก่อน"}.get(col, "ตามลำดับในไฟล์")
    ui.warn(f"{task} ใช้ ~{seconds_each:g} วินาที/โพสต์ — ทั้ง {total:,} โพสต์ ≈ {minutes:.0f} นาที "
            "(หยุดได้ แล้วทำต่อทีหลัง)")
    n_open = _ask_int("เปิดกี่โพสต์", total, 0, total, f"{order} · 0 = ข้าม", zero="ข้าม")
    return df_unique.head(n_open)


def _get_lemon8_posts_input() -> Optional[pd.DataFrame]:
    """Lemon8 posts for action 3 typed in, or read from a file with a post_url / post_id column."""
    how = ui.ask_choice(
        "โพสต์ Lemon8 ที่จะใช้",
        [("1", "วาง URL / id ของโพสต์", "คั่นด้วยคอมมา"),
         ("2", "เลือกไฟล์", "ไฟล์ .xlsx / .csv ที่มีคอลัมน์ post_url, product_url หรือ post_id "
                            "(เช่น lemon8_feed_*.xlsx จากข้อ 6)")],
        default="1",
    )
    if how == "2":
        raw = ui.ask_text("ที่อยู่ไฟล์ (path)", strip_quotes=True)
        path = Path(raw)
        if not raw or not path.exists():
            ui.fail(f"ไม่พบไฟล์: {raw or '(ว่าง)'}")
            return None
        try:
            converters = {c: str for c in ("post_id", "author_id")}
            df = (pd.read_excel(path, converters=converters) if path.suffix.lower() in (".xlsx", ".xls")
                  else pd.read_csv(path, dtype=converters))
        except Exception as exc:
            ui.fail(f"อ่านไฟล์ '{path}' ไม่ได้: {exc}")
            return None
        if not {"post_url", "product_url", "post_id"} & set(df.columns):
            ui.fail(f"'{path.name}' ไม่มีคอลัมน์ post_url / product_url / post_id (มี: {', '.join(map(str, df.columns))})")
            return None
        ui.ok(f"อ่านไฟล์ '{path.name}' แล้ว {len(df):,} แถว")
        return df
    urls = get_list_input("URL / id ของโพสต์ Lemon8", "วางได้หลายรายการ คั่นด้วยคอมมา")
    return pd.DataFrame({"post_url": urls}) if urls else None


def _label_from_superdrug(targets: List[str]) -> str:
    """'…/cerave/b/403790' → 'cerave'; a brand name is used as-is."""
    names = []
    for t in targets[:2]:
        match = re.search(r"/([^/]+)/(?:b|c)/", t)
        names.append(match.group(1) if match else t)
    return _label_from_keywords(names)


def _task_label(function_name: str = "") -> str:
    """Name of the task now running (a run_product_detail() inside action 1 is still 'details')."""
    action = _TASK_OF_FUNCTION.get(function_name, int(_RUN["action"]))
    return cli_text.action_name(action, str(_RUN["platform"]), STEPS.get(action, {}).get("name", ""))


def _review_before_run(function_name: str) -> None:
    """The check-before-start screen: what is about to run and what was answered. n cancels."""
    platform = str(_RUN["platform"])
    action = _TASK_OF_FUNCTION.get(function_name, int(_RUN["action"]))
    rows = [("เว็บ", _label_of(platform)), ("งาน", f"{_task_label(function_name)} (ข้อ {action})")]
    rows += ui.take_answers()
    if not ui.review(["Scraper Agent", _label_of(platform)], rows):
        raise ui.Cancelled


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
        ui.info("ไม่มีข้อมูลให้รวม — ข้ามไฟล์รวม")
        return
    if sum([has_shop, has_detail, has_review]) < 2:
        ui.info("เก็บข้อมูลได้ชุดเดียว — ไม่ต้องทำไฟล์รวม")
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

    ui.heading("ไฟล์รวม (Combined)")
    ui.ok(f"บันทึกแล้ว: {out_path}")
    for name, df_s in sheets.items():
        print(f"      {name:<18} {len(df_s):>7,} แถว · {df_s.shape[1]} คอลัมน์")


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
        ui.fail("ไม่มีไฟล์รายการ — เปลี่ยนไปโหมดเลือกเอง")
        await run_manual_pipeline()
        return

    # ── Show what URLs were found ─────────────────────────────────────────────
    print()
    ui.section("รายการที่พบในไฟล์")
    platform_urls: Dict[str, List[str]] = {}
    for platform in PLATFORM_URL_KEYS:
        urls = extract_urls_for_platform(data, platform)
        platform_urls[platform] = urls
        key = PLATFORM_URL_KEYS[platform]
        status = f"{len(urls)} รายการ" if urls else ui.paint("ไม่มี", "dim")
        print(f"   {ui.pad(_label_of(platform), 14)}{ui.pad(ui.paint(f'[{key}]', 'dim'), 22)}{status}")
        for u in urls:
            print("        " + ui.paint(u, "dim"))

    active = [p for p, urls in platform_urls.items() if urls]
    if not active:
        ui.warn("ไม่พบรายการของเว็บใดเลยในไฟล์ — ไม่มีอะไรให้เก็บ")
        return

    if not ui.ask_yes_no("เริ่มเก็บข้อมูลเลยไหม?", default=True,
                         hint="จะเก็บจาก: " + ", ".join(_label_of(p) for p in active)):
        ui.info("ยกเลิกแล้ว")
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
            ui.fail(f"Shopee action 2 ผิดพลาด: {exc}")

        if df_shop is not None and not df_shop.empty and "product_url" in df_shop.columns:
            product_urls = df_shop["product_url"].dropna().unique().tolist()
            ui.ok(f"เก็บลิงก์สินค้าได้ {len(product_urls):,} ลิงก์จากร้านของ Shopee")
            print_header("🟧 Shopee — Action 3: Product Details")
            try:
                df_detail = await shopee.run_product_detail(product_urls)
            except Exception as exc:
                ui.fail(f"Shopee action 3 ผิดพลาด: {exc}")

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
            ui.fail(f"Lazada action 2 ผิดพลาด: {exc}")

        if df_shop_lz is not None and not df_shop_lz.empty:
            ui.ok(f"เก็บได้ {len(df_shop_lz):,} สินค้าจาก Lazada shops")
            print_header("🟦 Lazada — Action 3: Product Details")
            try:
                df_detail_lz = await lazada.run_product_detail(df_product=df_shop_lz)
            except Exception as exc:
                ui.fail(f"Lazada action 3 ผิดพลาด: {exc}")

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
                ui.fail(f"Watsons all-brands ผิดพลาด: {exc}")
        else:
            print_header("🟩 Watsons — Action 2: Brand Products + Details")
            brand_map = _build_watsons_brand_map(platform_urls["watsons"])

            print()
            ui.section("แบรนด์ที่เดาจากลิงก์")
            for name, url in brand_map.items():
                print(f"   {ui.pad(name, 30)}{ui.paint(url, 'dim')}")

            # Allow the user to rename brands before scraping
            if ui.ask_yes_no("แก้ชื่อแบรนด์ก่อนเริ่มไหม?", default=False):
                new_map: Dict[str, str] = {}
                for name, url in brand_map.items():
                    new_name = ui.ask_text(f"ชื่อใหม่ของ '{name}'", "Enter = ใช้ชื่อเดิม").strip()
                    new_map[new_name if new_name else name] = url
                brand_map = new_map

            context_label = _label_from_brand_map(brand_map)

            try:
                # Watsons action 2 (run_brand_url) already collects full product
                # details + description in a single pass — no separate action 3 needed.
                df_watsons = await watsons.run_brand_url(brand_map)
            except Exception as exc:
                ui.fail(f"Watsons action 2 ผิดพลาด: {exc}")

        if df_watsons is not None and not df_watsons.empty:
            ui.ok(f"เก็บได้ {len(df_watsons):,} สินค้าจาก Watsons")
        else:
            ui.warn("ไม่ได้สินค้าจาก Watsons เลย")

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
            ui.fail(f"Konvy ผิดพลาด: {exc}")

        if df_konvy is not None and not df_konvy.empty:
            ui.ok(f"เก็บได้ {len(df_konvy):,} สินค้าจาก Konvy")
        else:
            ui.warn("ไม่ได้สินค้าจาก Konvy เลย")

    # ── Pinduoduo ─────────────────────────────────────────────────────────────
    if "pinduoduo" in active:
        print_header("🟥 Pinduoduo — Search by Keyword (listing only)")
        df_pinduoduo: Optional[pd.DataFrame] = None

        try:
            df_pinduoduo = await pinduoduo.run_search_keyword(platform_urls["pinduoduo"])
        except Exception as exc:
            ui.fail(f"Pinduoduo ผิดพลาด: {exc}")

        if df_pinduoduo is not None and not df_pinduoduo.empty:
            ui.ok(f"เก็บได้ {len(df_pinduoduo):,} สินค้าจาก Pinduoduo")
        else:
            ui.warn("ไม่ได้สินค้าจาก Pinduoduo เลย")

    # ── Taobao ────────────────────────────────────────────────────────────────
    if "taobao" in active:
        print_header("🟠 Taobao — Search by Keyword (incl. sales)")
        df_taobao: Optional[pd.DataFrame] = None

        try:
            df_taobao = await taobao.run_search_keyword(platform_urls["taobao"])
        except Exception as exc:
            ui.fail(f"Taobao ผิดพลาด: {exc}")

        if df_taobao is not None and not df_taobao.empty:
            ui.ok(f"เก็บได้ {len(df_taobao):,} สินค้าจาก Taobao")
        else:
            ui.warn("ไม่ได้สินค้าจาก Taobao เลย")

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
            ui.fail(f"Superdrug action 2 ผิดพลาด: {exc}")

        if df_shop_sd is not None and not df_shop_sd.empty:
            ui.ok(f"เก็บได้ {len(df_shop_sd):,} สินค้าจาก Superdrug")
            print_header("🟪 Superdrug — Action 3: Product Details")
            try:
                df_detail_sd = await superdrug.run_product_detail(df_product=df_shop_sd)
            except Exception as exc:
                ui.fail(f"Superdrug action 3 ผิดพลาด: {exc}")
        else:
            ui.warn("ไม่ได้สินค้าจาก Superdrug เลย")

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
            ui.fail(f"Tesco action 1 ผิดพลาด: {exc}")

        if df_list_ts is not None and not df_list_ts.empty:
            ui.ok(f"เก็บได้ {len(df_list_ts):,} สินค้าจาก Tesco")
            print_header("🔵 Tesco — Action 3: Product Details")
            try:
                df_detail_ts = await tesco.run_product_detail(df_product=df_list_ts)
            except Exception as exc:
                ui.fail(f"Tesco action 3 ผิดพลาด: {exc}")
        else:
            ui.warn("ไม่ได้สินค้าจาก Tesco เลย")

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
            ui.fail(f"Amazon UK action 1 ผิดพลาด: {exc}")

        if df_list_az is not None and not df_list_az.empty:
            ui.ok(f"เก็บได้ {len(df_list_az):,} สินค้าจาก Amazon UK")
            print_header("🟨 Amazon UK — Action 3: Product Details")
            try:
                df_detail_az = await amazon_uk.run_product_detail(df_product=df_list_az)
            except Exception as exc:
                ui.fail(f"Amazon UK action 3 ผิดพลาด: {exc}")
        else:
            ui.warn("ไม่ได้สินค้าจาก Amazon UK เลย")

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
            ui.fail(f"MULTY Beauty action 2 ผิดพลาด: {exc}")

        if df_list_mb is not None and not df_list_mb.empty:
            ui.ok(f"เก็บได้ {len(df_list_mb):,} สินค้าจาก MULTY Beauty")
            df_for_detail = _ask_multybeauty_detail_count(df_list_mb)
            if not df_for_detail.empty:
                print_header("🧡 MULTY Beauty — Action 3: Product Details")
                try:
                    df_detail_mb = await multybeauty.run_product_detail(df_product=df_for_detail)
                except Exception as exc:
                    ui.fail(f"MULTY Beauty action 3 ผิดพลาด: {exc}")
        else:
            ui.warn("ไม่ได้สินค้าจาก MULTY Beauty เลย")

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
    ("ประเทศไทย  TH", [
        (1,  "shopee",        "Shopee",        "ต้องล็อกอิน"),
        (2,  "lazada",        "Lazada",        "ต้องล็อกอิน"),
        (3,  "watsons",       "Watsons",       ""),
        (4,  "konvy",         "Konvy",         ""),
        (11, "multybeauty",   "MULTY Beauty",  ""),
        (12, "lemon8",        "Lemon8",        "โพสต์รีวิว ไม่ใช่ร้านค้า"),
    ]),
    ("จีน / ไต้หวัน  CN · TW", [
        (5,  "pinduoduo",     "Pinduoduo",     "ต้องล็อกอิน"),
        (6,  "taobao",        "Taobao",        "ต้องล็อกอิน"),
        (13, "pchome",        "PChome 24h",    "ไต้หวัน · ไม่ต้องล็อกอิน · ค้นด้วยคำค้นได้"),
    ]),
    ("สหราชอาณาจักร  UK", [
        (7,  "superdrug",     "Superdrug",     ""),
        (8,  "tesco",         "Tesco",         ""),
        (9,  "amazon_uk",     "Amazon UK",     "ตั้งรหัสไปรษณีย์ UK ครั้งแรก (ข้อ 0)"),
    ]),
    ("ตะวันออกกลาง / ตุรกี  AE · TR", [
        (14, "namshi",        "Namshi",        "UAE · เลือกหมวด/แบรนด์ · ไม่มีค้นด้วยคำ"),
        (15, "trendyol",      "Trendyol",      "ตุรกี · เลือกหมวด/แบรนด์ · ไม่มีค้นด้วยคำ"),
        (16, "noon",          "Noon",          "UAE · เลือกหมวด/แบรนด์ · ไม่มีค้นด้วยคำ"),
    ]),
    ("โซเชียล / เทรนด์", [
        (10, "tiktok_topads", "TikTok Creative Center", "โฆษณา · แฮชแท็ก · วิดีโอยอดนิยม · ต้องล็อกอิน"),
    ]),
]

_PLATFORM_LABEL: Dict[str, str] = {key: label for _, items in PLATFORM_MENU for _n, key, label, _x in items}


def _label_of(platform: str) -> str:
    return _PLATFORM_LABEL.get(platform, platform.title())


def _match_platform(raw: str, by_number: Dict[str, str]) -> Tuple[Optional[str], List[str]]:
    """A menu number, a platform key / name, or a unique start of one → (platform, [])
    or (None, the several candidates it could mean)."""
    q = re.sub(r"[\s_\-]+", "", raw.lower())
    if q.isdigit():
        return by_number.get(str(int(q))), []
    names = {key: (key.replace("_", ""), re.sub(r"[\s_\-]+", "", label.lower()))
             for key, label in _PLATFORM_LABEL.items()}
    exact = [k for k, ns in names.items() if q in ns]
    if len(exact) == 1:
        return exact[0], []
    starts = [k for k, ns in names.items() if q and any(n.startswith(q) for n in ns)]
    return (starts[0], []) if len(starts) == 1 else (None, starts)


def _ask_platform() -> str:
    """Print the zone-grouped platform menu and return the chosen platform key.
    b / q raise ui.Back / ui.Quit; a wrong answer asks again."""
    by_number = {str(num): key for _, items in PLATFORM_MENU for num, key, _, _ in items}
    numbers = sorted(int(n) for n in by_number)
    name_w = max(ui.width(label) for _, items in PLATFORM_MENU for _n, _k, label, _x in items) + 1

    ui.title("Scraper Agent", "เลือกเว็บ", step="ขั้น 1/3")
    for i, (zone, items) in enumerate(PLATFORM_MENU):
        if i:
            print()
        zone_name, _, zone_code = zone.partition("  ")
        ui.section(zone_name, zone_code.strip())
        for num, _key, label, note in sorted(items):
            ui.menu_item(num, label, note, key_w=3, name_w=name_w)
    ui.footer(f"พิมพ์เลข ({numbers[0]}–{numbers[-1]}) หรือชื่อเว็บ เช่น shopee · b = ย้อนกลับ · q = ออก")

    while True:
        raw = ui.read(ui.prompt(), "q").strip()
        low = raw.lower()
        if low in ("b", "back"):
            raise ui.Back
        if low in ("q", "quit", "exit"):
            raise ui.Quit
        if not raw:
            ui.fail("ยังไม่ได้เลือก — พิมพ์เลข หรือชื่อเว็บ")
            continue
        platform, candidates = _match_platform(raw, by_number)
        if platform:
            return platform
        if candidates:
            ui.warn("ตรงกับหลายเว็บ: " + ", ".join(_label_of(k) for k in candidates) + " — พิมพ์ให้ชัดขึ้น")
        else:
            ui.fail(f'ไม่พบ "{raw}" — พิมพ์เลข {numbers[0]}–{numbers[-1]} หรือชื่อเว็บ เช่น shopee')


def _ask_actions(platform: str) -> List[int]:
    """The task menu for one platform (only its own tasks, one line each) → actions to run, in order.
    b raises ui.Back (to the platform menu), q raises ui.Quit."""
    label = _label_of(platform)
    available = {k: v for k, v in STEPS.items() if platform in v["platforms"]}
    names = {a: cli_text.action_name(a, platform, STEPS[a]["name"]) for a in available}
    name_w = max(ui.width(n) for n in names.values()) + 1

    recipe = cli_text.recipe(platform)
    if recipe and not all(a in available for a in recipe[1]):
        recipe = None

    ui.title("Scraper Agent", label, "เลือกงาน", step="ขั้น 2/3")
    shown: set = set()
    first = True
    for heading_text, members in cli_text.GROUPS:
        group = [a for a in members if a in available]
        if not group:
            continue
        if not first:
            print()
        first = False
        ui.section(heading_text, cli_text.DETAIL_GROUP_HINT if members == (3, 4, 5) else "")
        for a in group:
            ui.menu_item(a, names[a], cli_text.action_desc(a, platform), key_w=3, name_w=name_w)
            shown.add(a)
    leftovers = [a for a in available if a not in shown]      # an action nobody grouped yet
    if leftovers:
        print()
        ui.section("อื่น ๆ")
        for a in leftovers:
            ui.menu_item(a, names[a], cli_text.action_desc(a, platform), key_w=3, name_w=name_w)
    if recipe:
        print()
        ui.section("ชุดสำเร็จรูป")
        ui.menu_item(cli_text.RECIPE_KEY, recipe[0], recipe[2], key_w=3, name_w=name_w)

    example = ",".join(str(a) for a in (recipe[1] if recipe else [a for a in available if a][:2]))
    ui.footer(f"เลือกได้หลายข้อ คั่นด้วยคอมมา เช่น {example} (ทำเรียงตามลำดับ) · b = ย้อนกลับ · q = ออก")

    while True:
        raw = ui.read(ui.prompt(), "q").strip().lower()
        if raw in ("b", "back"):
            raise ui.Back
        if raw in ("q", "quit", "exit"):
            raise ui.Quit
        selected: List[int] = []
        for token in re.split(r"[,\s]+", raw):
            if not token:
                continue
            if recipe and token == cli_text.RECIPE_KEY.lower():
                picks = list(recipe[1])
            elif token.isdigit() and int(token) in available:
                picks = [int(token)]
            else:
                ui.warn(f'ข้าม "{token}" — ไม่มีข้อนี้ในเมนูของ {label}')
                continue
            selected += [a for a in picks if a not in selected]
        if selected:
            break
        ui.fail(f"ยังไม่ได้เลือกข้อที่ใช้ได้ — พิมพ์เลขข้อ เช่น {example}")
    print()
    ui.ok("จะทำ: " + " → ".join(f"ข้อ {a} {names[a]}" for a in selected))
    return selected


def _new_output_files(since: float, limit: int = 6) -> List[Path]:
    """Spreadsheets written since `since` (scrapers save under data/<site>/collected_data and
    data/combined_output) — newest first."""
    found: List[Path] = []
    data = Path("data")
    for pattern in ("*/collected_data/*.xlsx", "*/collected_data/*.csv",
                    "*/collected_data/*/*.xlsx", "combined_output/*.xlsx"):
        for path in data.glob(pattern):
            try:
                if path.stat().st_mtime >= since - 1 and "checkpoint" not in path.name.lower():
                    found.append(path)
            except OSError:
                continue
    found = sorted(set(found), key=lambda p: p.stat().st_mtime, reverse=True)
    return found


def _new_checkpoint_files(since: float, limit: int = 5) -> List[Path]:
    """Checkpoint files the scrapers wrote since `since` (data/<site>/collected_data/temp) —
    what an interrupted run leaves behind.  Newest first."""
    found: List[Tuple[float, Path]] = []
    for path in Path("data").glob("*/collected_data/temp/*"):
        if path.suffix.lower() not in (".csv", ".xlsx", ".json") or ".partial" in path.name:
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime >= since - 1:
            found.append((mtime, path))
    return [p for _, p in sorted(found, key=lambda x: x[0], reverse=True)[:limit]]


def _print_run_summary(platform: str, selected_actions: List[int], clock: "ui.Stopwatch",
                       interrupted: bool = False) -> None:
    """The summary screen: what was collected, how long it took, where the files are."""
    results = list(_RUN["results"])
    total = sum(n for _, n in results if n)
    files = _new_output_files(clock.t0)
    _RUN["files"] = files
    tasks = " › ".join(cli_text.action_name(a, platform, STEPS[a]["name"]) for a in selected_actions)

    print()
    if interrupted:
        ui.warn(f"หยุดกลางคัน · {_label_of(platform)} › {tasks}")
    elif not results and selected_actions != [0]:
        ui.warn(f"ยังไม่ได้เก็บข้อมูล (ข้ามหรือยกเลิกทุกงาน) · {_label_of(platform)} › {tasks}")
    elif results and total == 0:
        ui.warn(f"จบแล้ว แต่ยังไม่ได้ข้อมูลเลย · {_label_of(platform)} › {tasks}")
    else:
        ui.ok(f"เสร็จแล้ว · {_label_of(platform)} › {tasks}")
    ui.rule()
    print()
    rows: List[Tuple[str, str]] = []
    if results:
        by_task = " · ".join(f"{label} {n:,}" for label, n in results if n is not None)
        rows.append(("เก็บได้", f"{total:,} แถว" + (f"  ({by_task})" if len(results) > 1 else "")))
    rows.append(("ใช้เวลา", ui.fmt_duration(clock.elapsed)))
    if files:
        shown = [os.path.relpath(p) for p in files[:6]]
        if len(files) > 6:
            shown.append(f"… และอีก {len(files) - 6} ไฟล์")
        rows.append(("ไฟล์", "\n".join(shown)))
    if interrupted:
        saved = [os.path.relpath(p) for p in _new_checkpoint_files(clock.t0)]
        rows.append(("จุดบันทึก", "\n".join(saved) if saved else "ยังไม่มี (ยังไม่ถึงรอบบันทึก)"))
    ui.kv(rows)
    if interrupted:
        print()
        ui.note("ข้อมูลที่เก็บหลังจุดบันทึกล่าสุดอาจหายไป · อยากทำต่อ ให้เลือกข้อเดิมอีกครั้ง —",
                "ถ้าเว็บนั้นรองรับ ระบบจะถามเองว่าจะทำต่อจากที่ค้างไว้ไหม")
        if _PENDING_READS:
            ui.warn("ยังมีคำถามของงานที่หยุดไป รออ่านคำตอบอยู่เบื้องหลัง — กด Enter หนึ่งครั้งก่อน "
                    "แล้วค่อยเลือกเมนูถัดไป")

    can_detail = (3 in STEPS and platform in STEPS[3]["platforms"] and 3 not in selected_actions
                  and platform not in ("watsons", "konvy") and set(selected_actions) & {1, 2, 6} and total)
    if can_detail:
        print()
        ui.note("ต่อไป: ข้อ 3 (รายละเอียดสินค้า) ใช้ไฟล์ข้างบนเป็นข้อมูลนำเข้าได้ — เลือกข้อ 3 แล้วเลือก \"เลือกไฟล์\"")


async def run_manual_pipeline() -> None:
    """Pick a platform and tasks, then run them.  b at the platform menu raises ui.Back
    (back to the home screen); q raises ui.Quit."""
    while True:
        platform = _ask_platform()
        try:
            selected_actions = _ask_actions(platform)
            break
        except ui.Back:
            continue

    _RUN.update(gate=True, platform=platform, action=-1, results=[], files=[])
    ui.clear_answers()
    clock = ui.Stopwatch()
    interrupted = False
    ui.interrupt_cancels = True
    try:
        await _execute_actions(platform, selected_actions)
    except ui.Interrupted:
        interrupted = True
    except ui.Cancelled:
        print()
        ui.warn("ยกเลิกงานนี้แล้ว — งานก่อนหน้าที่เสร็จแล้วยังอยู่ครบ")
    finally:
        _RUN["gate"] = False
        ui.interrupt_cancels = False
    _print_run_summary(platform, selected_actions, clock, interrupted)


# ════════════════════════════════════════════════════════════════════════════════
# Manual pipeline — the actions
# ════════════════════════════════════════════════════════════════════════════════

async def _execute_actions(platform: str, selected_actions: List[int]) -> None:
    """Run the chosen actions one after another; each asks its own questions as it starts."""
    # ── 3. Execute Actions Sequentially ──────────────────────────────────────
    collected_df: Optional[pd.DataFrame] = None
    df_shop:      Optional[pd.DataFrame] = None
    df_detail:    Optional[pd.DataFrame] = None
    df_review:    Optional[pd.DataFrame] = None
    context_label: str = ""

    for action in selected_actions:
        _RUN["action"] = action
        ui.clear_answers()
        ui.title("Scraper Agent", _label_of(platform),
                 f"ข้อ {action} {cli_text.action_name(action, platform, STEPS[action]['name'])}",
                 step="ขั้น 3/3", blank=False)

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
            default_file = Path("brand_master.xlsx")
            raw = ui.ask_text(
                "ชื่อแบรนด์ / คำค้น หรือไฟล์",
                "แต่ละชื่อจะลองเป็นแฮชแท็ก (#ชื่อ ตัวพิมพ์เล็ก ไม่มีเว้นวรรค) และเปิดหน้าคำค้นของเว็บ\n"
                "พิมพ์หลายชื่อคั่นด้วยคอมมา · ใช้ | คั่นชื่ออื่นของแบรนด์เดียวกัน เช่น  mistine|มิสทีน , srichand|ศรีจันทร์ , กันแดด\n"
                "หรือใส่ไฟล์ .xlsx / .csv — brand_master.xlsx ใช้คอลัมน์ keyword_en / keyword_th / aliases",
                default=str(default_file) if default_file.exists() else "", strip_quotes=True)
            brands_file, keywords = None, []
            if raw.lower().endswith((".xlsx", ".xls", ".csv")):
                if not Path(raw).exists():
                    ui.fail(f"ไม่พบไฟล์: {raw} — ข้ามงานนี้")
                    continue
                brands_file = raw
            else:
                keywords = [k.strip() for k in raw.split(",") if k.strip()]
            if not brands_file and not keywords:
                ui.fail("ยังไม่ได้ใส่ชื่อ — ข้ามงานนี้")
                continue
            days = _ask_int("ดูโพสต์ของแฮชแท็กย้อนหลังกี่วัน", lemon8.DEFAULT_SCAN_DAYS, 1, 3650)
            max_brands = (_ask_int("จำนวนแบรนด์ในรอบนี้", 0, 0, 100000, "0 = ทั้งหมดที่เหลือ", zero="ทั้งหมดที่เหลือ") or None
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
            konvy_all_brands = False
            if platform == "konvy":
                konvy_all_brands = ui.ask_choice(
                    "เก็บแบรนด์ไหนของ Konvy?",
                    [("1", "เฉพาะแบรนด์ / คำค้นที่ระบุ", ""),
                     ("2", "ทุกแบรนด์ในดัชนีของ Konvy", "ราว 1,200 แบรนด์ · ทำต่อได้")],
                    default="1") == "2"

            keyword_hint = {
                "tesco": "คั่นด้วยคอมมา · พิมพ์คำค้น หรือวางลิงก์ค้นหา/หมวดของ Tesco เช่น\n"
                         "cerave , https://www.tesco.com/shop/en-GB/browse/health-and-beauty/face-skincare/all",
                "amazon_uk": "คั่นด้วยคอมมา · พิมพ์คำค้น หรือวางลิงก์ค้นหาของ amazon.co.uk (ตัวกรองในลิงก์จะคงไว้)",
                "multybeauty": "คั่นด้วยคอมมา · คำค้นตรงกับชื่อสินค้า ซึ่งส่วนมากเป็นภาษาอังกฤษ เช่น sunscreen , cushion , serum\n"
                               "ถ้าต้องการทั้งแบรนด์ ให้ใช้ข้อ 2",
                "pchome": "คั่นด้วยคอมมา · คำค้นภาษาจีนได้ผลดีที่สุด เช่น  精華液 , 防曬 , 面膜 , 理膚寶水\n"
                          "อ่าน robots.txt ก่อนเริ่ม · เว็บไม่แสดงยอดขาย มีแค่ราคา เรตติ้ง และจำนวนรีวิว",
                "konvy": "คั่นด้วยคอมมา · ชื่อแบรนด์หรือชื่อสินค้า",
            }.get(platform, "")
            keywords = [] if konvy_all_brands else get_list_input("คำค้น", keyword_hint)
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
                max_pages = _ask_int(
                    "จำนวนหน้าต่อคำค้น", default_pages, 0, taobao.MAX_PAGES_HARD,
                    f"1 หน้า = 48 สินค้า · 0 = ทุกหน้า (สูงสุด {taobao.MAX_PAGES_HARD} — เยอะมักถูกจำกัดความเร็ว)",
                    zero="ทุกหน้า") or None
                sort_by_sales = ui.ask_yes_no(
                    "เรียงตามยอดขายไหม?", default=False,
                    hint="y = เรียงจากขายดีไปน้อย · n = ตามที่เว็บแสดง",
                    yes="เรียงตามยอดขาย", no="ตามที่เว็บแสดง")

                resume = False
                saved = taobao.search_checkpoint_summary()
                if saved:
                    resume = _ask_continue(
                        f"เมื่อ {saved['last_collected']} · {saved['rows']:,} แถว · คำค้น {', '.join(saved['keywords'])}",
                        "คำค้น")

                df_search = await taobao.run_search_keyword(
                    keywords, max_pages_per_keyword=max_pages,
                    sort_by_sales=sort_by_sales, resume=resume,
                )
                collected_df = df_search
                df_shop = df_search   # so the combined file can join search + detail
            elif platform == "tesco":
                default_pages = tesco.DEFAULT_MAX_PAGES_PER_KEYWORD
                max_pages = _ask_int("จำนวนหน้าต่อคำค้น / ลิงก์", default_pages, 0, tesco.MAX_PAGES_HARD,
                                     "1 หน้า = 48 สินค้า · 0 = ทุกหน้า", zero="ทุกหน้า") or None
                resume = _ask_resume(tesco, "Tesco", "listing")
                df_search = await tesco.run_search_keyword(
                    keywords, max_pages_per_keyword=max_pages, resume=resume,
                )
                collected_df = df_search
                df_shop = df_search   # so the combined file can join listing + detail
            elif platform == "amazon_uk":
                default_pages = amazon_uk.DEFAULT_MAX_PAGES_PER_KEYWORD
                max_pages = _ask_int("จำนวนหน้าต่อคำค้น", default_pages, 0, amazon_uk.MAX_PAGES_HARD,
                                     f"0 = ทุกหน้า (สูงสุด {amazon_uk.MAX_PAGES_HARD}) — ตั้งไว้น้อย ๆ จะปลอดภัยกว่า",
                                     zero="ทุกหน้า") or None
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
                ui.ok(f"พบ {len(product_urls):,} สินค้า — ได้แค่รายการ (ยังไม่มีราคา/product_id) · "
                      "ใช้ข้อ 3 กับไฟล์นี้เพื่อเติมรายละเอียด")
            elif product_urls and platform in ("watsons", "konvy"):
                ui.ok(f"พบ {len(product_urls):,} สินค้า — ได้รายละเอียดครบแล้ว (แบรนด์ / ราคา / …)")
            elif product_urls and platform == "taobao":
                ui.ok(f"พบ {len(product_urls):,} สินค้า — "
                      + ("ข้อ 3 จะดึงรายละเอียดของรุ่นขายดีต่อ" if 3 in selected_actions
                         else "ถ้าต้องการรายละเอียด ใช้ข้อ 3 กับไฟล์ค้นหานี้"))
            elif product_urls and platform in ("tesco", "amazon_uk", "multybeauty", "pchome") and 3 in selected_actions:
                ui.ok(f"พบ {len(product_urls):,} สินค้า — ข้อ 3 จะดึงรายละเอียดต่อ")
            elif product_urls:
                ui.ok(f"พบ {len(product_urls):,} สินค้า")
                if ui.ask_yes_no("ดึงรายละเอียดสินค้าต่อเลยไหม?", default=True, yes="ดึงต่อ", no="ไม่ดึง"):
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
                scope = ui.ask_choice(
                    "เก็บแบรนด์ไหนของ Watsons?",
                    [("1", "เฉพาะแบรนด์ที่ระบุ", "พิมพ์ชื่อแบรนด์ | ลิงก์"),
                     ("2", "ทุกแบรนด์ในรายชื่อของ Watsons", "ราว 755 แบรนด์ · ทำต่อได้")],
                    default="1")
                if scope == "2":
                    collected_df = await _run_watsons_all_brands()
                    if collected_df is None or collected_df.empty:
                        ui.fail("ไม่ได้สินค้าจาก Watsons เลย — ข้ามงานนี้")
                        continue
                    if not context_label:
                        context_label = "all_brands"
                    df_shop = collected_df
                else:
                    brand_map = get_brand_map_input()
                    if not brand_map:
                        ui.fail("ยังไม่ได้ใส่แบรนด์ — ข้ามงานนี้")
                        continue
                    if not context_label:
                        context_label = _label_from_brand_map(brand_map)
                    collected_df = await watsons.run_brand_url(brand_map)
                    df_shop = collected_df
            elif platform == "pinduoduo":
                shops = get_list_input("ร้านค้า (mall_id หรือลิงก์ร้าน)",
                                       "คั่นด้วยคอมมา · คัดลอกจากแถบที่อยู่ให้ครบทั้งลิงก์")
                if not shops:
                    ui.fail("ยังไม่ได้ใส่ร้านค้า — ข้ามงานนี้")
                    continue
                default_limit = pinduoduo.DEFAULT_MAX_PRODUCTS_PER_SHOP
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อร้าน", default_limit, 0, 1000000,
                                 "0 = ไม่จำกัด (เยอะมักถูกจำกัดความเร็ว)", zero="ไม่จำกัด") or None

                resume = False
                saved = pinduoduo.shop_checkpoint_summary()
                if saved:
                    resume = _ask_continue(
                        f"เมื่อ {saved['last_collected']} · {saved['rows']:,} แถว ใน {len(saved['shops'])} ร้าน: "
                        f"{', '.join(saved['shops'])}", "ร้าน")

                collected_df = await pinduoduo.run_shop_products(
                    shops, max_products_per_shop=limit, resume=resume
                )
                df_shop = collected_df
                if not context_label and not collected_df.empty:
                    context_label = _label_from_keywords(collected_df["shop_key"].astype(str).unique().tolist())
            elif platform == "superdrug":
                targets = get_list_input(
                    "แบรนด์ / หมวดของ Superdrug",
                    "วางลิงก์แบรนด์/หมวด หรือพิมพ์ชื่อแบรนด์ตามหน้า A–Z · คั่นด้วยคอมมา\n"
                    "เช่น https://www.superdrug.com/cerave/b/403790 , "
                    "https://www.superdrug.com/skin/korean-japanese-beauty/c/k-beauty , L'Oreal Paris")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่แบรนด์ / หมวด — ข้ามงานนี้")
                    continue
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อแบรนด์ / หมวด", 0, 0, 1000000,
                                 "0 = ทั้งหมด", zero="ทั้งหมด") or None
                if not context_label:
                    context_label = _label_from_superdrug(targets)
                collected_df = await superdrug.run_brand_products(targets, max_products_per_target=limit)
                df_shop = collected_df
            elif platform == "multybeauty":
                targets = get_list_input(
                    "แบรนด์ของ MULTY Beauty",
                    "ALL = ทั้งร้าน (~2,700 ชิ้น ไม่ถึงนาที) หรือชื่อแบรนด์ / ลิงก์แบรนด์ คั่นด้วยคอมมา\n"
                    "เช่น Canmake , cosrx , https://www.multybeauty.com/brand/1761/Srichand\n"
                    "(ชื่อเดียวตรงกับรายการซ้ำของเว็บด้วย: cosrx → CosRx + CosRx_C)")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่แบรนด์ — ข้ามงานนี้")
                    continue
                if not context_label:
                    context_label = _label_from_multybeauty(targets)
                resume = _ask_resume(multybeauty, "MULTY Beauty", "listing")
                collected_df = await multybeauty.run_brand_products(targets, resume=resume)
                df_shop = collected_df
            elif platform == "pchome":
                targets = get_list_input(
                    "แบรนด์ของ PChome 24h",
                    "ชื่อแบรนด์ภาษาจีนหรืออังกฤษ คั่นด้วยคอมมา เช่น  理膚寶水 , CeraVe , 薇姿\n"
                    "เว็บไม่มีตัวกรองแบรนด์ จึงค้นแต่ละชื่อเหมือนคำค้น · คอลัมน์ title_mentions_target "
                    "เป็น True เมื่อชื่อ/คำอธิบายสินค้ามีชื่อนั้น")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่แบรนด์ — ข้ามงานนี้")
                    continue
                limit, sort_key = _ask_pchome_options()
                if not context_label:
                    context_label = _label_from_keywords(targets)
                resume = _ask_resume(pchome, "PChome", "listing")
                collected_df = await pchome.run_brand_products(
                    targets, max_products_per_target=limit, sort=sort_key, resume=resume)
                df_shop = collected_df
            elif platform == "namshi":
                targets = get_list_input(
                    "หน้าแบรนด์ของ Namshi",
                    "วางลิงก์หน้าแบรนด์ หรือพิมพ์พาธหลัง /uae-en/ เช่น  skin1004 , men-beauty/clinique\n"
                    "คัดลอกจากตัวกรองแบรนด์ / หน้าแบรนด์ของเว็บ — ไม่ใช้การค้นหาเพราะ robots.txt ไม่อนุญาต · "
                    "หน้าหนึ่งมีสินค้าไม่เกิน 500 ชิ้น")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่หน้าแบรนด์ — ข้ามงานนี้")
                    continue
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อหน้า", 0, 0, 500, "0 = ทั้งหมด (สูงสุด 500)", zero="ทั้งหมด")
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(namshi, "Namshi", "listing")
                collected_df = await namshi.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            elif platform == "trendyol":
                targets = get_list_input(
                    "หน้าแบรนด์ในหมวดของ Trendyol",
                    "เปิดแบรนด์จากหน้าหมวดของ Trendyol แล้ววางลิงก์หรือ slug เช่น  lumenascent-kadin-parfum-x-b175307-g1-c86\n"
                    "(รูป …-x-b<รหัสแบรนด์>-c<รหัสหมวด>) · ไม่ใช้การค้นหาเพราะ robots.txt ไม่อนุญาต")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่หน้าแบรนด์ — ข้ามงานนี้")
                    continue
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อหน้า", 0, 0, 100000, "0 = จนจบรายการ", zero="จนจบรายการ")
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(trendyol, "Trendyol", "listing")
                collected_df = await trendyol.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            elif platform == "noon":
                targets = get_list_input(
                    "แบรนด์ของ Noon",
                    "รหัสแบรนด์ (cerave, skin1004, la_roche_posay) หรือลิงก์หน้าแบรนด์ คั่นด้วยคอมมา\n"
                    "เฉพาะแผนกเดียวให้ใช้พาธหมวด/แบรนด์ เช่น beauty/skin-care-16813/cerave · "
                    "ไม่ใช้การค้นหาเพราะ robots.txt ไม่อนุญาต")
                if not targets:
                    ui.fail("ยังไม่ได้ใส่แบรนด์ — ข้ามงานนี้")
                    continue
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อแบรนด์", 0, 0, 2500, "0 = ทั้งหมด (สูงสุด 2,500)", zero="ทั้งหมด")
                if not context_label:
                    context_label = _label_from_targets(targets)
                resume = _ask_resume(noon, "Noon", "listing")
                collected_df = await noon.run_brand_products(
                    targets, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df
            else:
                shop_urls = get_list_input("ลิงก์ร้านค้า", "วางหลายลิงก์ได้ คั่นด้วยคอมมา")
                if not shop_urls:
                    ui.fail("ยังไม่ได้ใส่ลิงก์ร้าน — ข้ามงานนี้")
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
            start = ui.ask_text(
                "หมวดของ Amazon UK",
                "วางลิงก์หมวดจาก amazon.co.uk (หน้า /b?node=… ลิงก์ค้นหาที่มี rh=n:… หรือหน้า Best Sellers) "
                "หรือใส่แค่เลข node\nได้สินค้าอันดับต้นของหมวดและแต่ละหมวดย่อย ไม่ใช่ทุกชิ้น",
                strip_quotes=True)
            if not start:
                ui.fail("ยังไม่ได้ใส่หมวด — ข้ามงานนี้")
                continue
            depth = _ask_int("เปิดหมวดย่อยลึกกี่ชั้น", amazon_uk.CATEGORY_MAX_DEPTH, 0, 6)
            every = ui.ask_yes_no(
                "เก็บทุกชิ้นในหมวดเลยไหม?", default=False,
                hint="ทุกชิ้น = เปิดทีละหน้าในหมวดย่อยล่างสุดจนจบ และแบ่งหมวดใหญ่ตามช่วงราคา (£0–3, £3–5, …) "
                     "ไม่ให้ติดเพดาน ~7 หน้าของ Amazon\nใช้หน้าเยอะมาก ควรเผื่อหลายรอบ · สินค้าที่ไม่มีราคา (หมด) ยังหลุดอยู่",
                yes="เก็บทุกชิ้น", no="เฉพาะอันดับต้น")
            pages = amazon_uk.CATEGORY_PAGES_PER_NODE
            if not every:
                pages = _ask_int("จำนวนหน้าค้นหาต่อหมวดย่อยล่างสุด",
                                 amazon_uk.CATEGORY_PAGES_PER_NODE, 1, amazon_uk.MAX_PAGES_HARD, "1 หน้า ≈ 48 ชิ้น")
            bs_pages = _ask_int("จำนวนหน้า Best Sellers ต่อหมวด",
                                amazon_uk.CATEGORY_BESTSELLER_PAGES, 0, 2, "หน้าละ 50 ชิ้น · 0 = ข้าม", zero="ข้าม")
            budget = _ask_int("จำนวนครั้งที่โหลดหน้าในรอบนี้",
                              amazon_uk.CATEGORY_PAGES_PER_RUN, 0, 100000,
                              "0 = ไม่จำกัด — รอบยาว ๆ มักถูกบล็อก", zero="ไม่จำกัด")

            resume = False
            saved = amazon_uk.category_checkpoint_summary()
            if saved:
                resume = _ask_continue(
                    f"เมื่อ {saved['last_collected']} · '{saved['root_name']}' (node {saved['root_node']}) · "
                    f"เปิดแล้ว {saved['visited']}/{saved['categories']} หมวด · {saved['products']:,} สินค้า "
                    "— ใช้ต่อได้ถ้าเป็นหมวดเดียวกัน", "หมวดย่อย")

            collected_df = await amazon_uk.run_category_crawl(
                start, max_depth=depth, pages_per_node=pages, bestseller_pages=bs_pages,
                page_budget=budget or None, resume=resume, exhaustive=every,
            )
            df_shop = collected_df
            if not context_label and not collected_df.empty:
                context_label = _label_from_keywords([str(collected_df["best_rank_category"].iloc[0]).split(" > ")[0]])

        # ── Action 6 : Category Products (MULTY Beauty) ───────────────────────
        elif action == 6 and platform == "multybeauty":
            print()
            ui.section("หมวดของ MULTY Beauty", "หมวด: หมวดย่อย")
            print(await multybeauty.category_menu_text())
            categories = get_list_input(
                "หมวดที่จะเก็บ",
                "Enter = ALL (ทุกหมวดย่อย) · หรือเช่น เมคอัพ (ทั้งหมวด) , เมคอัพ/ปาก (หมวดย่อยเดียว) , "
                "เมคอัพ/* (ทุกหมวดย่อยของหมวดนั้น) หรือลิงก์หมวด",
                default=["ALL"])
            limit = _ask_int("จำนวนสินค้าสูงสุดต่อหมวด", 0, 0, 100000, "0 = ทั้งหมด", zero="ทั้งหมด")
            resume = _ask_resume(multybeauty, "MULTY Beauty", "listing")
            collected_df = await multybeauty.run_category_products(
                categories, max_products_per_target=limit or None, resume=resume,
            )
            df_shop = collected_df
            if not context_label:
                context_label = _label_from_keywords(categories)

        # ── Action 6 : Feed posts (Lemon8) ────────────────────────────────────
        elif action == 6 and platform == "lemon8":
            print()
            ui.section("แท็บฟีดของ Lemon8", "slug  ชื่อไทย")
            print(lemon8.feed_menu_text())
            feeds = get_list_input(
                "ฟีดที่จะเก็บ",
                "Enter = บิวตี้ · หรือ slug / ชื่อไทย / ลิงก์ฟีด · ALL = ทุกแท็บยกเว้น สำหรับคุณ\n"
                "หมายเหตุ: แท็บ สกินแคร์ บนเว็บแทบไม่มีโพสต์ — โพสต์สกินแคร์อยู่ในบิวตี้",
                default=list(lemon8.DEFAULT_FEEDS))
            limit = _ask_int("จำนวนโพสต์ต่อฟีด", lemon8.DEFAULT_MAX_POSTS_PER_FEED, 1, 100000,
                             "ฟีดเป็นสตรีมแนะนำไม่จบ (ทุกครั้งได้โพสต์ไม่เหมือนกัน) จึงต้องกำหนดจำนวน\n"
                             "~2 วินาทีต่อ 10 โพสต์ (500 โพสต์ ≈ 2 นาที)")
            resume = _ask_lemon8_resume("feed")
            collected_df = await lemon8.run_feed_posts(feeds, max_posts_per_feed=limit, resume=resume)
            df_shop = collected_df
            if not context_label:
                context_label = _label_from_keywords(feeds)

        # ── Action 6 : Category Products (Namshi) ─────────────────────────────
        elif action == 6 and platform == "namshi":
            categories = get_list_input(
                "หมวดของ Namshi",
                "รหัสหมวดที่อยู่หลัง /uae-en/ ในแถบที่อยู่ เช่น  women-beauty-skincare , women-beauty-makeup , men-beauty — หรือลิงก์เต็ม\n"
                "แต่ละรายการอ่านได้ 9 หน้าแรก (500 ชิ้น) จึงเปิดหมวดย่อยด้วย (2 ชั้น ไม่เกิน 40 หน้าต่อหมวด) "
                "และสินค้าแต่ละชิ้นเก็บหมวดที่ลึกที่สุดของมัน\n"
                "พิมพ์ ALL = ทั้งหน้าร้าน (ทุกแผนก ใช้เวลาหลายชั่วโมง ทำต่อได้)")
            if not categories:
                ui.fail("ยังไม่ได้ใส่หมวด — ข้ามงานนี้")
                continue
            if _is_all_brands_request(categories):
                collected_df = await _run_namshi_whole_site()
                if collected_df is None or collected_df.empty:
                    ui.fail("ไม่ได้สินค้าจาก Namshi เลย — ข้ามงานนี้")
                    continue
                if not context_label:
                    context_label = "whole_site"
                df_shop = collected_df
            else:
                expand = ui.ask_yes_no("เปิดหมวดย่อยต่อไหม?", default=True,
                                       yes="เปิดหมวดย่อยด้วย", no="เฉพาะหมวดที่ระบุ")
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อหมวด", 0, 0, 100000, "0 = ทั้งหมด", zero="ทั้งหมด")
                if not context_label:
                    context_label = _label_from_targets(categories)
                resume = _ask_resume(namshi, "Namshi", "listing")
                collected_df = await namshi.run_category_products(
                    categories, max_products_per_target=limit or None, expand=expand, resume=resume)
                df_shop = collected_df

        # ── Action 6 : Category Products (Trendyol) ───────────────────────────
        elif action == 6 and platform == "trendyol":
            categories = get_list_input(
                "หมวดของ Trendyol",
                f"ชุดสำเร็จรูป: {', '.join(trendyol.CATEGORY_PRESETS)} (kozmetik = ความงามทั้งหมด, cilt-bakimi = สกินแคร์) "
                "หรือ slug / ลิงก์ เช่น cilt-bakimi-x-c85 ที่คัดลอกจากเว็บ\n"
                "หน้าละ 36 ชิ้นตามลำดับปกติของเว็บ (คอลัมน์ rank เก็บลำดับไว้) · 'kozmetik' อย่างเดียวนับได้ราว 376,000 ชิ้น "
                "(หน้าเว็บบอก 100.000+) แต่เว็บให้อ่านได้ถึงหน้า 138 (~5,000 ชิ้น) จึงควรตั้งจำนวนสูงสุดถ้าอยากได้น้อยกว่า "
                "(~4 วินาทีต่อหน้า)\n"
                "พิมพ์ BEAUTY (หมวดความงาม/ของใช้ส่วนตัว) หรือ ALL (ทุกหมวด) เพื่อกวาดหลายหมวดพร้อมกัน",
                default=["cilt-bakimi"])
            sweep = [c for c in categories if c.strip().upper() in ("BEAUTY", "ALL", "*")]
            if sweep:
                collected_df = await _run_trendyol_sweep(["ALL"] if any(c.strip().upper() in ("ALL", "*") for c in sweep) else ["BEAUTY"])
                if collected_df is None or collected_df.empty:
                    ui.fail("ไม่ได้สินค้าจาก Trendyol เลย — ข้ามงานนี้")
                    continue
                if not context_label:
                    context_label = "sweep"
                df_shop = collected_df
            else:
                limit = _ask_int("จำนวนสินค้าสูงสุดต่อหมวด", 360, 0, 1000000, "0 = จนจบรายการ", zero="จนจบรายการ")
                if not context_label:
                    context_label = _label_from_targets(categories)
                resume = _ask_resume(trendyol, "Trendyol", "listing")
                collected_df = await trendyol.run_category_products(
                    categories, max_products_per_target=limit or None, resume=resume)
                df_shop = collected_df

        # ── Action 6 : Category Products (Noon) ───────────────────────────────
        elif action == 6 and platform == "noon":
            categories = get_list_input(
                "หมวดของ Noon",
                f"ชุดสำเร็จรูป: {', '.join(noon.CATEGORY_PRESETS)} (beauty = ทั้งแผนก) หรือพาธหลัง /uae-en/ "
                "(beauty/skin-care-16813/moisturizers) หรือลิงก์\n"
                "หนึ่งรายการแสดงได้ไม่เกิน 2,500 ชิ้น จึงอ่านหมวดย่อยของหมวดใหญ่ด้วย — ควรตั้งจำนวนสูงสุดถ้าไม่อยากให้นาน "
                "(~5 วินาทีต่อ 50 ชิ้น) · ข้อมูลนี้ไม่มียอดขาย",
                default=["skincare"])
            limit = _ask_int("จำนวนสินค้าสูงสุดต่อหมวด", 500, 0, 1000000, "0 = ทั้งหมด", zero="ทั้งหมด")
            if not context_label:
                context_label = _label_from_targets(categories)
            resume = _ask_resume(noon, "Noon", "listing")
            collected_df = await noon.run_category_products(
                categories, max_products_per_target=limit or None, resume=resume)
            df_shop = collected_df

        # ── Action 6 : Category Products (Pinduoduo) ──────────────────────────
        elif action == 6:
            categories = get_list_input(
                "หมวดของ Pinduoduo",
                "Enter = เลือกจากรายการหมวดปัจจุบันของเว็บ\n"
                "หรือพิมพ์ชื่อจีน (美妆 = ทุกหมวดย่อย, 美妆/面膜 = หมวดย่อยเดียว) หรือวางลิงก์ · คั่นด้วยคอมมา")
            default_limit = pinduoduo.DEFAULT_MAX_PRODUCTS_PER_CATEGORY
            limit = _ask_int("จำนวนสินค้าสูงสุดต่อหมวดย่อย", default_limit, 0, 1000000,
                             "0 = ไม่จำกัด (เยอะมักถูกจำกัดความเร็ว)", zero="ไม่จำกัด") or None

            resume = False
            saved = pinduoduo.category_checkpoint_summary()
            if saved:
                resume = _ask_continue(
                    f"เมื่อ {saved['last_collected']} · {saved['rows']:,} แถว ใน {', '.join(saved['categories'])}",
                    "หมวด")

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
            country = ui.ask_text("รหัสประเทศ", "เช่น TH, US, JP", default=default_country).strip().upper() or default_country
            periods = _ask_periods(tiktok_topads.PERIODS)
            orders = list(tiktok_topads.SORT_OPTIONS)
            order_by = orders[int(ui.ask_choice(
                "เรียงอันดับตาม",
                [(str(i), tiktok_topads.SORT_OPTIONS[key], "") for i, key in enumerate(orders, 1)],
                default="1", hint="ใช้กำหนดคอลัมน์ rank")) - 1]
            industries = get_list_input(
                "อุตสาหกรรม",
                "Enter = ทุกอุตสาหกรรมในลิสต์เดียว · หรือชื่อภาษาอังกฤษ / id จากตัวกรองของเว็บ คั่นด้วยคอมมา\n"
                "เช่น  Beauty & Personal Care , Haircare")
            max_items = _ask_int("จำนวนโฆษณาสูงสุดต่อลิสต์", 0, 0, 100000, "0 = ทั้งหมด", zero="ทั้งหมด")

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
            country = ui.ask_text("รหัสประเทศ", "เช่น TH, US, JP", default=default_country).strip().upper() or default_country
            periods = _ask_periods(tiktok_hashtags.PERIODS)
            industries = get_list_input(
                "อุตสาหกรรม",
                "Enter = ทุกอุตสาหกรรม · หรือชื่อ / id คั่นด้วยคอมมา\n"
                "มี: " + ", ".join(tiktok_hashtags.INDUSTRIES.values()))
            max_items = _ask_int("จำนวนแฮชแท็กสูงสุดต่อลิสต์", 0, 0, 100, "0 = ทั้ง 100", zero="ทั้ง 100")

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
            country = ui.ask_text(
                "รหัสประเทศ", f"หน้าวิดีโอรองรับ: {', '.join(countries)}",
                default=tiktok_videos.DEFAULT_COUNTRY).strip().upper() or tiktok_videos.DEFAULT_COUNTRY
            if country not in countries:
                ui.fail(f"หน้าวิดีโอรองรับเฉพาะ {', '.join(countries)} — ข้ามงานนี้")
                continue
            periods = _ask_periods(tiktok_videos.PERIODS)
            sort_keys = list(tiktok_videos.SORTS)
            raw = ui.ask_text(
                "เรียงอันดับตาม",
                "เลือกได้หลายแบบ คั่นด้วยคอมมา หรือ ALL = ทุกแบบ · ใช้กำหนดคอลัมน์ rank\n"
                + "\n".join(f"{i} = {tiktok_videos.SORTS[key][1]}" for i, key in enumerate(sort_keys, 1)),
                default="1").strip()
            if raw.upper() == "ALL":
                sorts = sort_keys
            else:
                picks = [int(p) for p in re.findall(r"\d+", raw) if 1 <= int(p) <= len(sort_keys)]
                sorts = list(dict.fromkeys(sort_keys[p - 1] for p in picks)) or [sort_keys[0]]
            categories = get_list_input(
                "หมวดเนื้อหา",
                "Enter = ทุกหมวด · หรือชื่อ / id คั่นด้วยคอมมา\n"
                "มี: " + ", ".join(tiktok_videos.CATEGORIES.values()))
            max_items = _ask_int("จำนวนวิดีโอสูงสุดต่อลิสต์", 0, 0, 100, "0 = ทั้ง 100", zero="ทั้ง 100")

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
                _fed("โพสต์", source_df["post_id"].nunique())
            else:
                source_df = _get_lemon8_posts_input()
                if source_df is None or source_df.empty:
                    ui.fail("ยังไม่ได้ใส่โพสต์ Lemon8 — ข้ามงานนี้")
                    continue
                collected_df = source_df
                if not context_label:
                    context_label = "posts"
            df_for_detail = _ask_lemon8_post_count(source_df, "รายละเอียดโพสต์", 2, 300)
            if df_for_detail.empty:
                ui.info("ไม่ได้เลือกโพสต์ — ข้ามการดึงรายละเอียด")
                continue
            resume = _ask_lemon8_resume("detail")
            df_detail = await lemon8.run_post_detail(df_posts=df_for_detail, resume=resume)

        # ── Action 4 : Comments (Lemon8) ──────────────────────────────────────
        elif action == 4 and platform == "lemon8":
            # Prefer the detail file (comment counts → posts with 0 comments are skipped).
            source_df = next((d for d in (df_detail, collected_df)
                              if d is not None and not d.empty and "post_id" in d.columns), None)
            if source_df is not None:
                _fed("โพสต์", source_df["post_id"].nunique())
            else:
                source_df = _get_lemon8_posts_input()
                if source_df is None or source_df.empty:
                    ui.fail("ยังไม่ได้ใส่โพสต์ Lemon8 — ข้ามงานนี้")
                    continue
                collected_df = source_df
                if not context_label:
                    context_label = "posts"
            ui.info("Lemon8 ให้คอมเมนต์ครั้งละ 2 อัน (~1.5 วินาที) บวก 1 ครั้งต่อคอมเมนต์ที่มีตอบกลับ")
            df_for_comments = _ask_lemon8_post_count(source_df, "คอมเมนต์", 20, 50,
                                                     sort_cols=("comments", "likes"))
            if df_for_comments.empty:
                ui.info("ไม่ได้เลือกโพสต์ — ข้ามการดึงคอมเมนต์")
                continue
            cap = _ask_int("จำนวนแถวคอมเมนต์ + ตอบกลับสูงสุดต่อโพสต์",
                           lemon8.DEFAULT_MAX_COMMENTS_PER_POST, 0, 100000, "0 = ทั้งหมด", zero="ทั้งหมด")
            replies = ui.ask_yes_no("เก็บคำตอบกลับของคอมเมนต์ด้วยไหม?", default=True, yes="เก็บ", no="ไม่เก็บ")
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
                _fed("ลิงก์สินค้า", len(product_urls))
            else:
                prompt = ("ลิงก์สินค้าสำหรับดึงรายละเอียด — จะใส่ยังไง?" if action == 3
                          else "ลิงก์สินค้าสำหรับดึงรีวิว — จะใส่ยังไง?")
                product_urls, df_loaded = get_product_urls_or_file(prompt)
                if df_loaded is not None:
                    collected_df = df_loaded
                if not context_label:
                    context_label = _label_from_urls(product_urls)

            if not product_urls:
                ui.fail("ยังไม่ได้ใส่ลิงก์สินค้า — ข้ามงานนี้")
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
                        pct = _ask_int("เปิดหน้าสินค้าของรุ่นขายดีที่รวมกันเป็นกี่ % ของยอดขาย", default_pct, 1, 100,
                                       "100 = ทุกรายการ")
                        coverage = None if pct >= 100 else pct / 100
                        picked = len(taobao.select_best_sellers(collected_df, coverage))
                        limit = taobao.DAILY_DETAIL_LIMIT
                        ui.info(f"{picked:,} รายการ" + (
                            f" · โควตา {limit} หน้า/วัน (วันนี้เหลือ {taobao.detail_quota_left()}) "
                            f"→ ประมาณ {-(-picked // limit)} วันจนครบ" if limit else ""))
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
                        n_open = _ask_int("เปิดหน้าสินค้ากี่ชิ้น", 100, 1, len(product_urls),
                                          f"พบ {len(product_urls):,} ชิ้น · เรียงอันดับดีสุดก่อน")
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
                    cap = _ask_int("จำนวนรีวิวสูงสุดต่อสินค้า", default_cap, 0, 100000,
                                   "0 = ทั้งหมด", zero="ทั้งหมด") or None
                    resume = _ask_resume(superdrug, "Superdrug", "review")
                    df_review = await superdrug.run_product_reviews(
                        product_urls=product_urls, df_product=collected_df,
                        max_reviews_per_product=cap, resume=resume,
                    )
                elif platform == "tesco":
                    default_cap = tesco.DEFAULT_MAX_REVIEWS_PER_PRODUCT
                    cap = _ask_int("จำนวนรีวิวสูงสุดต่อสินค้า", default_cap, 0, 100000,
                                   "0 = ทั้งหมด (กดทีละ 10 · ช้า)", zero="ทั้งหมด") or None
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
        print_header("รวมข้อมูลเป็นไฟล์เดียว")
        _save_combined_excel(
            platform=platform,
            selected_actions=selected_actions,
            context_label=context_label,
            df_shop=df_shop,
            df_detail=df_detail,
            df_review=df_review,
            key="post_id" if platform == "lemon8" else "product_url",
        )


# ════════════════════════════════════════════════════════════════════════════════
# Entry-point menu
# ════════════════════════════════════════════════════════════════════════════════

def _ask_mode() -> str:
    """The home screen → "manual" or "auto"."""
    count = _peek_memory(MEMORY_FILE)
    default = "2" if count is not None else "1"

    ui.banner("Scraper Agent", "เก็บข้อมูลสินค้า รีวิว และเทรนด์จากเว็บอีคอมเมิร์ซ")
    print()
    print(ui.INDENT + ui.paint("วันนี้อยากทำอะไร?", "bold"))
    print()
    ui.option("1", "เลือกเว็บและงานเอง", "ตอบคำถามทีละข้อ · เหมาะกับงานใหม่")
    ui.option("2", "รันตามรายการที่เตรียมไว้", f"อ่านร้าน/แบรนด์จากไฟล์ {MEMORY_FILE.name}")
    if count is not None:
        print(" " * 7 + ui.paint("✓ พบไฟล์", "green") + ui.paint(f" · {count} เว็บมีรายการ", "dim"))
    else:
        print(" " * 7 + ui.paint("✗ ยังไม่พบไฟล์ — ถ้าเลือกข้อนี้ จะกลับไปเลือกเอง", "red"))
    ui.footer(f"เลข = เลือก · Enter = ข้อ {default} · q = ออก")

    aliases = {"1": "manual", "m": "manual", "manual": "manual", "2": "auto", "a": "auto", "auto": "auto"}
    while True:
        raw = ui.read(ui.prompt(), default).strip().lower()
        if raw in ("q", "quit", "exit"):
            raise ui.Quit
        if not raw:
            raw = default
        if raw in aliases:
            return aliases[raw]
        ui.fail("พิมพ์ 1 หรือ 2 (หรือ q เพื่อออก)")


def _ask_next() -> bool:
    """After a run: back to the home screen (True) or leave (False)."""
    files = _RUN.get("files") or []
    options = [("1", "กลับเมนูหลัก", "")]
    if files and hasattr(os, "startfile"):
        options.append(("2", "เปิดโฟลเดอร์ไฟล์ผลลัพธ์", ""))
    options.append(("q", "ออก", ""))
    while True:
        pick = ui.ask_choice("ต่อไปทำอะไรดี?", options, default="1")
        if pick == "2":
            ui.open_path(str(Path(files[0]).resolve().parent))
            continue
        return pick == "1"


async def main() -> None:
    ui.install_output_filter()          # ✓ ! ✗ for the scrapers' own lines, % and time-left on [i/n]
    try:
        while True:
            try:
                if _ask_mode() == "auto":
                    custom = ui.ask_text("ไฟล์รายการที่จะใช้", f"Enter = ใช้ไฟล์เดิม\n{MEMORY_FILE}", strip_quotes=True)
                    await run_auto_pipeline(Path(custom) if custom else MEMORY_FILE)
                else:
                    await run_manual_pipeline()
            except ui.Back:
                continue
            except ui.Quit:
                break
            if ui.stdin_closed or not _ask_next():
                break
        print()
        ui.info("ออกจากโปรแกรมแล้ว")
    finally:
        ui.remove_output_filter()


def run_cli() -> None:
    started = time.time()
    previous = signal.signal(signal.SIGINT, _on_sigint)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print()
        ui.warn("ผู้ใช้กด Ctrl+C — ออกจากโปรแกรม")
        saved = [os.path.relpath(p) for p in _new_checkpoint_files(started)]
        if saved:
            ui.note("จุดบันทึกของรอบนี้ (เลือกข้อเดิมอีกครั้งเพื่อทำต่อ ถ้าเว็บนั้นรองรับ):", *saved)
        sys.exit(0)
    finally:
        signal.signal(signal.SIGINT, previous)


if __name__ == "__main__":
    run_cli()
