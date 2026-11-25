"""
cloak_multybeauty.py
────────────────────────────────────────────────────────────────
MULTY Beauty (www.multybeauty.com, Thailand — K-beauty retailer) scraper —
whole-store / brand / category / keyword listings, product details and
customer reviews.

Confirmed on the live site (2026-11-24):
  • No robots.txt on www.multybeauty.com or on the API host (both 404).
  • The site is Next.js. Every product list is filled from a JSON API the page
    calls with POST and a JSON body (Content-Type: application/json):
      https://api-service-v4.multybeauty.com/live/product
        /brand        {}                               → every brand (id, name, product count)
        /list         {filters…, order_by, limit, offset} → product tiles
        /detail       {id}                             → one product (SKUs, description, …)
        /review/list  {id, limit, offset, …}           → reviews
    Plain HTTPS calls answer normally (no browser, no cookies needed), so this
    module uses `requests` — no CloakBrowser window opens.
  • /list returns up to 200 items per call and no total count: paging stops on
    a short page. No filter at all = the whole store (~2,700 products, 14 calls).
    Several brand ids can go in one call.
  • Category / sub-category names come from the home page's own page data
    (__NEXT_DATA__ → menu_list): 10 categories, ~90 sub-categories.
  • A listing row already carries price, sale price, discount %, sold count,
    stock and rating — the detail pass adds the brand's name, sub-category,
    description, every shade / size with its own price and stock, images and
    the rating breakdown.

Data quirks:
  • The sold count is the site's cumulative "ขายแล้ว N ชิ้น", abbreviated above
    1,000 ("15.49k"). sold_count is that number expanded (≈15,490 — rounded by
    the site); sold_count_text keeps what the site printed.
  • stock is 0 for nearly every product (Nov 2026: 2,705 of 2,706; the site
    shows "สินค้าหมด") — the online shop looks sold out, but prices and sold
    counts are still published.
  • Reviews are rare (8 products in Nov 2026). Action 4 only calls products
    that show a rating / review count when the input has that column.
  • Some brands are listed more than once with a suffix ("CosRx" + "CosRx_C",
    "Peripera.C", "haruharu wonder_V0106"). A brand name typed by the user
    matches every entry of that brand.
  • Some brands sell on the site but are missing from /brand (Nov 2026: 18 ids,
    ~135 products, e.g. Cathy Doll, KIKI&CO, VT). Listings fill their names from
    one product's detail per brand; a typed brand name that isn't in /brand is
    looked up through product titles, then pulled by its brand id.
  • Keyword search matches product titles only (most titles are English).

Not done on purpose:
  • Nothing tries to get around a block: on 403 / 429 / a Cloudflare challenge
    the run waits, retries, and stops (saving what it has) if blocks repeat.

Public entry-points:
  run_search_keyword(keywords)            →  pd.DataFrame  listing rows (title search)
  run_brand_products(targets)             →  pd.DataFrame  listing rows ("ALL", brand names / URLs / ids)
  run_category_products(targets)          →  pd.DataFrame  listing rows per (sub-)category
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  run_product_reviews(product_urls | df)  →  pd.DataFrame  review rows
  fetch_brands() / fetch_categories()     →  the site's brand list / category tree
  category_menu_text()                    →  the category tree as text (for menus)
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "review")
"""

import asyncio
import html
import json
import random
import re
import traceback
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
import requests

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════

OUTPUT_DIR = "./data/multybeauty/collected_data"
TEMP_DIR   = "./data/multybeauty/collected_data/temp"
LOG_DIR    = "./data/multybeauty/log"

SITE = "https://www.multybeauty.com"
API  = "https://api-service-v4.multybeauty.com/live/product"

LIST_PAGE_SIZE   = 200     # the site itself asks for 24; 200 is accepted
MAX_LIST_PAGES   = 100     # safety stop (20,000 items) in case paging never ends
REVIEW_PAGE_SIZE = 50
DEFAULT_MAX_PRODUCTS_PER_TARGET = None   # None = everything
DEFAULT_MAX_REVIEWS_PER_PRODUCT = None   # None = every review

# key → (API order_by value, label). "best_seller" = the site's "ขายดี" sort.
SORTS = {
    "best_seller": ("best_seller",  "ขายดี (best sellers first)"),
    "recommend":   ("recomment",    "แนะนำ (site default)"),
    "new":         ("new_arrivals", "สินค้าใหม่ (newest first)"),
    "price_asc":   ("price_asc",    "ราคาน้อย-มาก"),
    "price_desc":  ("price_desc",   "ราคามาก-น้อย"),
}
DEFAULT_SORT = "best_seller"

LIST_DELAY_MIN,   LIST_DELAY_MAX   = 1.0, 2.0    # seconds between listing pages
DETAIL_DELAY_MIN, DETAIL_DELAY_MAX = 1.0, 2.0    # seconds between products
REVIEW_DELAY_MIN, REVIEW_DELAY_MAX = 1.0, 2.0    # seconds between review calls
TARGET_PAUSE_MIN, TARGET_PAUSE_MAX = 2.0, 4.0    # seconds between brands / categories

BLOCK_BACKOFF_MIN, BLOCK_BACKOFF_MAX = 60, 120   # wait after a 403 / 429 / challenge
MAX_BLOCKS_PER_RUN = 3                           # then stop instead of pushing on
API_RETRIES     = 2                              # retries for network / 5xx errors
REQUEST_TIMEOUT = 30
CHECKPOINT_EVERY = 25                            # products between checkpoints

RESUME_FROM_BACKUP = False

LISTING_DEDUPE_COLS = ["target", "product_id"]
DETAIL_DEDUPE_COLS  = ["product_url"]
REVIEW_DEDUPE_COLS  = ["product_id", "reviewer", "review_date", "variant", "comment"]

_TEXT_COLS = {c: str for c in ("product_id", "brand_id", "category_id", "sub_category_id", "sku_id")}

_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "th-TH,th;q=0.9,en;q=0.8",
    "Origin": SITE,
    "Referer": SITE + "/",
}

# The body the site sends to /list; each call overrides the filters it needs.
_LIST_BODY = {
    "ref_id": "", "keyword": "", "category_id": [], "sub_category_id": [], "brand_id": [],
    "is_promotion": False, "price_min": "", "price_max": "", "type": "", "promo_type": "",
    "campaign_id": "", "order_by": "recomment", "limit": 24, "offset": 0,
}

_PRODUCT_RE      = re.compile(r"/product/(\d+)")
_BRAND_URL_RE    = re.compile(r"/brand/(\d+)")
_CATEGORY_URL_RE = re.compile(r"/(sub-category|category)/(\d+)")
_NEXT_DATA_RE    = re.compile(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S)
_BR_RE           = re.compile(r"<\s*br\s*/?\s*>|</\s*(p|li|div|h\d)\s*>", re.I)
_TAG_RE          = re.compile(r"<[^>]+>")
_BRAND_SUFFIX_RE = re.compile(r"(?:[_.]c|_v\d+)$", re.I)   # "CosRx_C", "Peripera.C", "…_V0106"
_CHALLENGE_MARKS = ("just a moment", "cf-chl", "attention required", "cf_chl_opt")

for _folder in [OUTPUT_DIR, TEMP_DIR, LOG_DIR]:
    Path(_folder).mkdir(parents=True, exist_ok=True)

TZ_THAI = timezone(timedelta(hours=7))

_blocks = 0
_session: Optional[requests.Session] = None
_brands_cache: Optional[List[dict]] = None
_categories_cache: Optional[dict] = None

class _RunStopped(RuntimeError):
    """The run can't continue safely. Rows collected so far are still saved."""


# ════════════════════════════════════════════════════════════════
# General Helpers
# ════════════════════════════════════════════════════════════════
def _make_timestamp() -> str:
    return datetime.now(TZ_THAI).strftime("%Y%m%d_%H%M")


def _scraped_date() -> str:
    return datetime.now(TZ_THAI).strftime("%d/%m/%Y")


def _collected_at() -> str:
    return datetime.now(TZ_THAI).strftime("%Y-%m-%d %H:%M:%S")


async def _human_delay(min_d: float, max_d: float):
    await asyncio.sleep(random.uniform(min_d, max_d))


def _where(e: Exception) -> str:
    """'ValueError: … (cloak_multybeauty.py:123 in _listing_row)' for unexpected-error messages."""
    frames = traceback.extract_tb(e.__traceback__)
    last = frames[-1] if frames else None
    at = f" ({Path(last.filename).name}:{last.lineno} in {last.name})" if last else ""
    return f"{type(e).__name__}: {e}{at}"


def _clean_text(value) -> str:
    """HTML fragment → plain text (line breaks kept)."""
    if value is None:
        return ""
    text = str(value)
    if text.strip().lower() in ("undefined", "null", "none"):
        return ""
    text = _TAG_RE.sub("", _BR_RE.sub("\n", text))
    lines = [re.sub(r"[ \t\xa0]+", " ", line).strip() for line in html.unescape(text).splitlines()]
    return "\n".join(line for line in lines if line)


def _num(value) -> Optional[float]:
    """API numbers come as int, float or '' (= none). Whole numbers stay int."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        number = float(str(value).replace(",", ""))
    except ValueError:
        return None
    return int(number) if number.is_integer() else number


def parse_sold_count(text) -> Optional[int]:
    """'19' → 19, '1.75k' → 1750, '15.49k' → 15490, '1.2m' → 1200000, '' → None."""
    s = str(text or "").strip().lower().replace(",", "")
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([km]?)\+?", s)
    if not match:
        return None
    return int(round(float(match.group(1)) * {"": 1, "k": 1_000, "m": 1_000_000}[match.group(2)]))


def product_url(product_id, title: str = "") -> str:
    """Product page URL as the site builds it: /product/<id>/<title, spaces → '-', dots dropped>.
    The page only reads the id, so any slug opens the same product."""
    slug = re.sub(r"[./?#%\\]", "", str(title or ""))
    slug = re.sub(r"\s+", "-", slug.strip()).strip("-")
    return f"{SITE}/product/{product_id}/{slug}" if slug else f"{SITE}/product/{product_id}"


def _product_id(value) -> Optional[str]:
    """'https://www.multybeauty.com/product/18120/…' or '18120' → '18120'."""
    text = str(value or "").strip()
    if text.isdigit():
        return text
    match = _PRODUCT_RE.search(text)
    return match.group(1) if match else None


def _norm(text) -> str:
    return re.sub(r"[^0-9a-zก-๙]+", "", str(text or "").lower())


def _brand_base(name: str) -> str:
    """'CosRx_C' / 'Peripera.C' / 'haruharu wonder_V0106' → normalised base name."""
    return _norm(_BRAND_SUFFIX_RE.sub("", str(name or "").strip()))


def _sanitize_for_excel(df: pd.DataFrame) -> pd.DataFrame:
    """Strip control characters openpyxl refuses, and cap text at Excel's cell limit."""
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].map(
            lambda v: ILLEGAL_CHARACTERS_RE.sub("", v)[:32000] if isinstance(v, str) else v
        )
    return df


def _save_checkpoint(rows: list, data_prefix: str, dedupe_cols: List[str], reason: str = "checkpoint"):
    if not rows:
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=dedupe_cols)
    path = Path(TEMP_DIR) / f"{data_prefix}.csv"
    df.to_csv(path, index=False, encoding="utf-8-sig")
    print(f"   💾 Checkpoint [{reason}]: {path}  ({len(df):,} rows)")


def _save_final(rows: list, final_prefix: str, dedupe_cols: List[str]) -> pd.DataFrame:
    if not rows:
        print(f"   ⚠️  No data to save: {final_prefix}")
        return pd.DataFrame()
    df = _sanitize_for_excel(pd.DataFrame(rows).drop_duplicates(subset=dedupe_cols))
    xlsx = Path(OUTPUT_DIR) / f"{final_prefix}_{_make_timestamp()}.xlsx"
    df.to_excel(xlsx, index=False)
    print("\n" + "=" * 60)
    print(f"✅ FINAL FILE SAVED : {final_prefix}")
    print(f"📊 Total Rows       : {len(df):,}")
    print(f"📋 Columns          : {df.columns.tolist()}")
    print(f"💾 XLSX             : {xlsx}")
    print("=" * 60)
    return df


def _load_backup(data_prefix: str, enabled: Optional[bool] = None) -> list:
    if not (RESUME_FROM_BACKUP if enabled is None else enabled):
        return []
    path = Path(TEMP_DIR) / f"{data_prefix}.csv"
    if not path.exists():
        print(f"ℹ️  No backup found: {path}")
        return []
    try:
        df = pd.read_csv(path, dtype=_TEXT_COLS)
        rows = df.astype(object).where(df.notna(), None).to_dict(orient="records")
        print(f"🔁 Backup loaded: {path}  ({len(rows):,} rows)")
        return rows
    except Exception as e:
        print(f"⚠️  Failed to load backup {path}: {e}")
        return []


_CHECKPOINT_FILES = {
    "listing": "temp_multybeauty_listing",
    "detail": "temp_multybeauty_detail",
    "review": "temp_multybeauty_review",
}


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' / 'review' checkpoint holds, so a caller can offer to resume."""
    path = Path(TEMP_DIR) / f"{_CHECKPOINT_FILES[kind]}.csv"
    if not path.exists():
        return None
    try:
        df = pd.read_csv(path, dtype=str)
    except Exception:
        return None
    if df.empty:
        return None
    summary = {
        "rows": len(df),
        "products": df["product_url"].nunique() if "product_url" in df.columns else len(df),
        "last_collected": df["collected_at"].max() if "collected_at" in df.columns else "",
    }
    if kind == "listing" and "target" in df.columns:
        summary["keywords"] = df["target"].dropna().unique().tolist()
    return summary


# ════════════════════════════════════════════════════════════════
# HTTP
# ════════════════════════════════════════════════════════════════
def _http() -> requests.Session:
    global _session
    if _session is None:
        _session = requests.Session()
        _session.headers.update(_HEADERS)
    return _session


def _dump_debug(label: str, text: str) -> None:
    path = Path(LOG_DIR) / f"{re.sub(r'[^A-Za-z0-9_-]+', '_', label)[:60]}_{_make_timestamp()}.html"
    try:
        path.write_text(text, encoding="utf-8")
        print(f"   📝 Response saved: {path}")
    except Exception:
        pass


def _is_block(status: int, text: str) -> bool:
    head = (text or "")[:3000].lower()
    return status in (403, 429) or any(mark in head for mark in _CHALLENGE_MARKS)


async def _request(method: str, url: str, what: str, **kwargs) -> Optional[requests.Response]:
    """One HTTP call with retries for network / 5xx errors and a back-off on blocks.
    Raises _RunStopped after MAX_BLOCKS_PER_RUN blocks in one run."""
    global _blocks
    failures = 0
    while True:
        try:
            resp = await asyncio.to_thread(
                _http().request, method, url, timeout=REQUEST_TIMEOUT, **kwargs
            )
        except requests.RequestException as e:
            failures += 1
            if failures > API_RETRIES:
                print(f"   ⚠️  {what}: network error, giving up — {type(e).__name__}: {e}")
                return None
            wait = 5 * failures
            print(f"   ⚠️  {what}: network error ({type(e).__name__}) — retrying in {wait}s")
            await asyncio.sleep(wait)
            continue

        if _is_block(resp.status_code, resp.text):
            _blocks += 1
            print(f"   🚫 {what}: blocked (HTTP {resp.status_code}) — block {_blocks}/{MAX_BLOCKS_PER_RUN}")
            _dump_debug(f"blocked_{what}", resp.text)
            if _blocks >= MAX_BLOCKS_PER_RUN:
                raise _RunStopped(f"blocked {_blocks} times — stopping; try again later")
            wait = random.uniform(BLOCK_BACKOFF_MIN, BLOCK_BACKOFF_MAX)
            print(f"   ⏳ Waiting {wait:.0f}s before retrying …")
            await asyncio.sleep(wait)
            continue

        if resp.status_code >= 500:
            failures += 1
            if failures > API_RETRIES:
                print(f"   ⚠️  {what}: server error HTTP {resp.status_code}, giving up.")
                return None
            wait = 10 * failures
            print(f"   ⚠️  {what}: server error HTTP {resp.status_code} — retrying in {wait}s")
            await asyncio.sleep(wait)
            continue
        return resp


async def _post(path: str, body: dict, what: str) -> Optional[dict]:
    """POST a JSON body to the product API. Returns the JSON when status == 'success', else None."""
    resp = await _request("POST", API + path, what, json=body)
    if resp is None:
        return None
    try:
        data = resp.json()
    except ValueError:
        print(f"   ⚠️  {what}: answer is not JSON (HTTP {resp.status_code}).")
        _dump_debug(f"not_json_{what}", resp.text)
        return None
    if not isinstance(data, dict) or data.get("status") != "success":
        print(f"   ⚠️  {what}: API answered {str(data)[:200]}")
        return None
    return data


# ════════════════════════════════════════════════════════════════
# Brand list & category tree
# ════════════════════════════════════════════════════════════════
async def fetch_brands(refresh: bool = False) -> List[dict]:
    """Every brand on the site: [{id, name, count, logo}] (count = products the site lists)."""
    global _brands_cache
    if _brands_cache is not None and not refresh:
        return _brands_cache
    data = await _post("/brand", {}, "brand list")
    brands: Dict[int, dict] = {}
    for group in (data or {}).get("list") or []:
        for b in group.get("brand_list") or []:
            if b.get("id") is None:
                continue
            brands[int(b["id"])] = {
                "id": int(b["id"]),
                "name": str(b.get("title") or "").strip(),
                "count": int(_num(b.get("count")) or 0),
                "logo": b.get("image") or "",
            }
    if not brands:
        print("   ⚠️  Could not read the brand list — brand names will be blank.")
    _brands_cache = list(brands.values())
    return _brands_cache


async def fetch_categories(refresh: bool = False) -> dict:
    """{'categories': {id: name}, 'sub_categories': {id: {'name', 'category_id'}}},
    read from the home page's own page data (the site's menu)."""
    global _categories_cache
    if _categories_cache is not None and not refresh:
        return _categories_cache
    tree = {"categories": {}, "sub_categories": {}}
    resp = await _request("GET", SITE + "/", "home page",
                          headers={"Accept": "text/html,application/xhtml+xml,*/*;q=0.8"})
    match = _NEXT_DATA_RE.search(resp.text) if resp is not None else None
    if not match:
        print("   ⚠️  Could not read the category menu — category names will be blank.")
        _categories_cache = tree
        return tree
    try:
        menu = json.loads(match.group(1))["props"]["pageProps"]["data"]["menu_list"]
    except (ValueError, KeyError, TypeError) as e:
        print(f"   ⚠️  Category menu has an unexpected shape ({e}) — names will be blank.")
        _categories_cache = tree
        return tree
    for cat in menu or []:
        if cat.get("id") is None:
            continue
        cat_id = int(cat["id"])
        tree["categories"][cat_id] = str(cat.get("title") or "").strip()
        for sub in cat.get("menu_list") or []:
            if sub.get("id") is not None and int(sub["id"]) not in tree["sub_categories"]:
                tree["sub_categories"][int(sub["id"])] = {
                    "name": str(sub.get("title") or "").strip(), "category_id": cat_id,
                }
    _categories_cache = tree
    return tree


async def category_menu_text() -> str:
    """The category tree as printable text: 'เมคอัพ: ผิวหน้า, ปาก, …' per line."""
    tree = await fetch_categories()
    lines = []
    for cat_id, cat_name in tree["categories"].items():
        subs = [s["name"] for s in tree["sub_categories"].values() if s["category_id"] == cat_id]
        lines.append(f"  {cat_name}: {', '.join(subs)}")
    return "\n".join(lines)


class _Names:
    """id → name lookups for brands, categories and sub-categories."""

    def __init__(self, brands: List[dict], tree: dict):
        self.brands = {b["id"]: b["name"] for b in brands}
        self.looked_up = set()   # brand ids whose name was read from a product's detail
        self.categories = tree.get("categories", {})
        self.subs = tree.get("sub_categories", {})

    @staticmethod
    def _key(value) -> Optional[int]:
        number = _num(value)
        return int(number) if isinstance(number, (int, float)) else None

    def brand(self, value) -> str:
        return self.brands.get(self._key(value), "")

    def category(self, value) -> str:
        return self.categories.get(self._key(value), "")

    def sub_category(self, value) -> str:
        return (self.subs.get(self._key(value)) or {}).get("name", "")


async def _names() -> _Names:
    return _Names(await fetch_brands(), await fetch_categories())


# ════════════════════════════════════════════════════════════════
# Target resolution
# ════════════════════════════════════════════════════════════════
def _is_all(text: str) -> bool:
    return str(text).strip().upper() in ("ALL", "*")


def _match_brands(text: str, brands: List[dict]) -> tuple:
    """(brand entries, ambiguous) for a typed name: same base name first
    ('cosrx' → CosRx + CosRx_C), else a single brand whose name contains the text.
    ambiguous = True when the text fits several different brands."""
    want = _brand_base(text)
    if not want:
        return [], False
    exact = [b for b in brands if _brand_base(b["name"]) == want or _norm(b["name"]) == _norm(text)]
    if exact:
        return exact, False
    partial = [b for b in brands if want in _norm(b["name"])]
    if len({_brand_base(b["name"]) for b in partial}) == 1:
        return partial, False
    if partial:
        names = ", ".join(sorted(b["name"] for b in partial)[:12])
        print(f"   ⚠️  '{text}' matches several brands — type one of: {names}")
        return [], True
    return [], False


async def _discover_unlisted_brands(text: str, brands: List[dict], max_lookups: int = 10) -> List[dict]:
    """Brands missing from /brand (e.g. Cathy Doll = 'CathyDoll_C' + 'Cathy Doll'): search
    product titles for the name, read the brand name of each unlisted brand id in the results
    from one product's detail, and keep those whose name matches. Found brands are added to
    the cached brand list so later lookups know them."""
    body = {**_LIST_BODY, "keyword": text, "limit": LIST_PAGE_SIZE}
    data = await _post("/list", body, f"title search '{text}'")
    known = {b["id"] for b in brands}
    first_product: Dict[int, str] = {}
    for p in (data or {}).get("list") or []:
        key = _Names._key(p.get("brand_id"))
        if key is not None and key not in known:
            first_product.setdefault(key, str(p.get("id")))
    found = []
    for key, pid in list(first_product.items())[:max_lookups]:
        await _human_delay(DETAIL_DELAY_MIN, DETAIL_DELAY_MAX)
        detail = await _post("/detail", {"id": pid}, f"brand name {key}")
        name = _clean_text(((detail or {}).get("data") or {}).get("brand_name"))
        if name and (_brand_base(name) == _brand_base(text) or _norm(name) == _norm(text)):
            found.append({"id": key, "name": name, "count": 0, "logo": ""})
    brands.extend(found)
    return found


async def _resolve_brand_targets(inputs: List[str]) -> List[dict]:
    """'ALL', brand URLs (/brand/<id>/…), brand ids or names → list targets."""
    brands = await fetch_brands()
    by_id = {b["id"]: b for b in brands}
    targets: List[dict] = []
    for raw in inputs:
        text = str(raw).strip().strip('"')
        if not text:
            continue
        if _is_all(text):
            targets.append({"kind": "all", "label": "ALL", "filters": {}})
            continue
        url_match = _BRAND_URL_RE.search(text)
        if url_match or text.isdigit():
            brand_id = int(url_match.group(1) if url_match else text)
            name = by_id.get(brand_id, {}).get("name") or f"brand {brand_id}"
            targets.append({"kind": "brand", "label": name, "filters": {"brand_id": [str(brand_id)]}})
            continue
        found, ambiguous = _match_brands(text, brands)
        if ambiguous:
            continue
        if not found:
            # Some brands sell on MULTY but are missing from its brand list (Nov 2026:
            # 18, e.g. Cathy Doll, KIKI&CO, VT) — find their ids through product titles.
            print(f"   ℹ️  '{text}' is not in MULTY's brand list — looking for it in product titles …")
            found = await _discover_unlisted_brands(text, brands)
            by_id.update({b["id"]: b for b in found})
        if not found:
            print(f"   ℹ️  No brand id found for '{text}' — using a plain title search instead.")
            targets.append({"kind": "keyword", "label": f"{text} (title search)",
                            "filters": {"keyword": text}})
            continue
        names = " + ".join(b["name"] for b in found)
        listed = sum(b["count"] for b in found)
        note = (f"{listed} product(s) listed by the site" if listed
                else "not in the brand list, found through product titles")
        print(f"   🏷️  '{text}' → {names}  ({note})")
        targets.append({"kind": "brand", "label": names,
                        "filters": {"brand_id": [str(b["id"]) for b in found]}})
    return targets


async def _resolve_category_targets(inputs: List[str]) -> List[dict]:
    """'ALL' (every sub-category), 'เมคอัพ', 'เมคอัพ/ปาก', 'เมคอัพ/*', category /
    sub-category URLs or ids → list targets."""
    tree = await fetch_categories()
    cats, subs = tree["categories"], tree["sub_categories"]

    def sub_target(sub_id: int) -> dict:
        sub = subs[sub_id]
        return {"kind": "sub_category",
                "label": f"{cats.get(sub['category_id'], '')} > {sub['name']}",
                "sub_category": sub["name"],
                "filters": {"sub_category_id": [str(sub_id)]}}

    def cat_target(cat_id: int) -> dict:
        return {"kind": "category", "label": cats.get(cat_id, f"category {cat_id}"),
                "filters": {"category_id": [str(cat_id)]}}

    def find_cat(name: str) -> Optional[int]:
        return next((i for i, n in cats.items() if _norm(n) == _norm(name)), None)

    targets: List[dict] = []
    for raw in inputs:
        text = str(raw).strip().strip('"')
        if not text:
            continue
        if _is_all(text):
            targets.extend(sub_target(s) for s in subs)
            continue
        url_match = _CATEGORY_URL_RE.search(text)
        if url_match:
            kind, number = url_match.group(1), int(url_match.group(2))
            if kind == "sub-category":
                targets.append(sub_target(number) if number in subs else
                               {"kind": "sub_category", "label": f"sub-category {number}",
                                "sub_category": "", "filters": {"sub_category_id": [str(number)]}})
            else:
                targets.append(cat_target(number))
            continue
        if text.isdigit():
            targets.append(cat_target(int(text)))
            continue
        cat_part, _, sub_part = text.partition("/")
        cat_id = find_cat(cat_part)
        if sub_part.strip() in ("*", "ALL", "all"):
            if cat_id is None:
                print(f"   ⚠️  No category named '{cat_part}' — skipped.")
                continue
            targets.extend(sub_target(s) for s, v in subs.items() if v["category_id"] == cat_id)
            continue
        if sub_part.strip():
            hits = [s for s, v in subs.items()
                    if _norm(v["name"]) == _norm(sub_part) and (cat_id is None or v["category_id"] == cat_id)]
            if not hits:
                print(f"   ⚠️  No sub-category '{sub_part}' under '{cat_part}' — skipped.")
            targets.extend(sub_target(s) for s in hits)
            continue
        if cat_id is not None:
            targets.append(cat_target(cat_id))
            continue
        hits = [s for s, v in subs.items() if _norm(v["name"]) == _norm(text)]
        if hits:
            targets.extend(sub_target(s) for s in hits)
        else:
            print(f"   ⚠️  No category or sub-category named '{text}' — skipped.")

    unique: Dict[str, dict] = {}
    for t in targets:
        unique.setdefault(t["label"], t)
    return list(unique.values())


# ════════════════════════════════════════════════════════════════
# Row builders
# ════════════════════════════════════════════════════════════════
def _prices(item: dict) -> dict:
    """price_thb = what the customer pays now; original_price_thb only when discounted."""
    full = _num(item.get("price"))
    sale = _num(item.get("discount_price"))
    discounted = sale is not None and full is not None and sale < full
    return {
        "price_thb": sale if discounted else (full if full is not None else sale),
        "original_price_thb": full if discounted else None,
        "discount_pct": _num(item.get("discount_percent")) if discounted else None,
    }


def _listing_row(target: dict, rank: int, p: dict, names: _Names) -> dict:
    pid = p.get("id")
    title = _clean_text(p.get("title"))
    sold_text = str(p.get("sale_count") if p.get("sale_count") is not None else "").strip()
    stock = _num(p.get("stock"))
    return {
        "source": target["kind"],
        "target": target["label"],
        "rank": rank,
        "product_id": str(pid),
        "product_name": title,
        "brand": names.brand(p.get("brand_id")),
        "brand_id": str(p.get("brand_id") or ""),
        "category": names.category(p.get("category_id")),
        "category_id": str(p.get("category_id") or ""),
        "sub_category": target.get("sub_category", ""),
        **_prices(p),
        "sold_count": parse_sold_count(sold_text),
        "sold_count_text": sold_text,
        "stock": stock,
        "in_stock": bool(stock and stock > 0),
        "rating": _num(p.get("rate")),
        "image_url": p.get("image") or "",
        "product_url": product_url(pid, title),
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


def _join_titles(items, key: str = "title") -> str:
    out = []
    for item in items or []:
        value = _clean_text(item.get(key) if isinstance(item, dict) else item)
        if value and value not in out:
            out.append(value)
    return " | ".join(out)


def _promo_text(promotions) -> str:
    out = []
    for promo in promotions or []:
        if isinstance(promo, dict):
            text = next((_clean_text(promo.get(k)) for k in ("title", "name", "detail", "description")
                         if _clean_text(promo.get(k))), "")
        else:
            text = _clean_text(promo)
        if text and text not in out:
            out.append(text)
    return " | ".join(out)


def _baht(value) -> str:
    return "" if value is None else f"฿{value:,}"


def _detail_row(d: dict, url: str, names: _Names) -> dict:
    skus = d.get("sku_list") or []
    variant_lines, variant_prices, stocks = [], [], []
    for s in skus:
        p = _prices(s)
        stock = _num(s.get("stock")) or 0
        stocks.append(stock)
        if p["price_thb"] is not None:
            variant_prices.append(p["price_thb"])
        label = _clean_text(s.get("label")) or "(single)"
        was = f" (was {_baht(p['original_price_thb'])})" if p["original_price_thb"] else ""
        variant_lines.append(f"{label} = {_baht(p['price_thb'])}{was} · stock {stock}")

    rc = d.get("rate_count") or {}
    breakdown = " | ".join(f"{n}★ {rc.get(f'rate_{n}', 0)}" for n in (5, 4, 3, 2, 1)) if rc else ""
    gallery = []
    for g in d.get("gallery_list") or []:
        img = (g or {}).get("image")
        if img and img not in gallery:
            gallery.append(img)
    sold_text = str(d.get("sale_count") if d.get("sale_count") is not None else "").strip()
    title = _clean_text(d.get("title"))

    return {
        "product_id": str(d.get("id")),
        "product_name": title,
        "brand": _clean_text(d.get("brand_name")) or names.brand(d.get("brand_id")),
        "brand_id": str(d.get("brand_id") or ""),
        "category": names.category(d.get("category_id")),
        "category_id": str(d.get("category_id") or ""),
        "sub_category": names.sub_category(d.get("sub_category_id")),
        "sub_category_id": str(d.get("sub_category_id") or ""),
        **_prices(d),
        "variant_price_min_thb": min(variant_prices) if variant_prices else None,
        "variant_price_max_thb": max(variant_prices) if variant_prices else None,
        "sold_count": parse_sold_count(sold_text),
        "sold_count_text": sold_text,
        "rating": _num(d.get("rate")),
        "review_count": _num(rc.get("all")),
        "rating_breakdown": breakdown,
        "total_stock": sum(stocks),
        "variants_count": len(skus),
        "variants_in_stock": sum(1 for s in stocks if s > 0),
        "colors": _join_titles(d.get("color_list")),
        "sizes": _join_titles(d.get("size_list")),
        "variants": "\n".join(variant_lines),
        "best_seller_badge": _clean_text(d.get("best_seller")),
        "flashsale_end": _clean_text(d.get("flashsale_end")),
        "promotions": _promo_text(d.get("promotion_list")),
        "description": _clean_text(d.get("detail")),
        "image_url": d.get("image") or "",
        "gallery_urls": " | ".join(gallery),
        "product_url": url,
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


def _review_row(r: dict, no: int, pid: str, name: str, url: str) -> dict:
    media = []
    for m in r.get("media_list") or []:
        link = (m.get("image") or m.get("url") or m.get("video")) if isinstance(m, dict) else m
        if link:
            media.append(str(link))
    return {
        "product_id": pid,
        "product_name": name,
        "review_no": no,
        "rating": _num(r.get("rate")),
        "comment": _clean_text(r.get("comment")),
        "variant": _clean_text(r.get("label")),
        "sku_id": str(r.get("sku_id") or ""),
        "reviewer": _clean_text(r.get("member_name")),
        "review_date": _clean_text(r.get("create_at")),
        "media_count": len(media),
        "media_urls": " | ".join(media),
        "product_url": url,
        "collected_at": _collected_at(),
    }


# ════════════════════════════════════════════════════════════════
# Listing core
# ════════════════════════════════════════════════════════════════
async def _collect_list(target: dict, sort: str, max_products: Optional[int],
                        names: _Names) -> List[dict]:
    body = {**_LIST_BODY, **target.get("filters", {}), "order_by": SORTS[sort][0], "limit": LIST_PAGE_SIZE}
    rows: List[dict] = []
    seen = set()
    for page_no in range(MAX_LIST_PAGES):
        body["offset"] = page_no * LIST_PAGE_SIZE
        data = await _post("/list", body, f"list '{target['label']}' page {page_no + 1}")
        if data is None:
            print(f"   ⚠️  No data for page {page_no + 1} — stopping this target.")
            break
        items = data.get("list") or []
        fresh = [p for p in items if p.get("id") not in seen]
        for p in fresh:
            seen.add(p.get("id"))
            rows.append(_listing_row(target, len(rows) + 1, p, names))
        print(f"   📄 Page {page_no + 1}: {len(items)} item(s)  (total {len(rows):,})")
        if max_products and len(rows) >= max_products:
            print(f"   ⏹️  Reached the limit of {max_products} product(s).")
            return rows[:max_products]
        if len(items) < LIST_PAGE_SIZE or not fresh:
            break
        await _human_delay(LIST_DELAY_MIN, LIST_DELAY_MAX)
    return rows


async def _fill_missing_brands(rows: List[dict], names: _Names) -> None:
    """Some brands are missing from /brand (Nov 2026: 18 ids, ~135 products, e.g. Cathy Doll).
    Read each such brand's name once from one of its products' detail, then fill the rows."""
    missing: Dict[int, str] = {}
    for r in rows:
        key = _Names._key(r.get("brand_id"))
        if not r.get("brand") and key is not None and key not in names.looked_up:
            missing.setdefault(key, str(r["product_id"]))
    if missing:
        print(f"   🔎 {len(missing)} brand id(s) not in the brand list — reading their names "
              "from one product each …")
    for i, (key, pid) in enumerate(missing.items(), 1):
        data = await _post("/detail", {"id": pid}, f"brand name {key}")
        name = _clean_text(((data or {}).get("data") or {}).get("brand_name"))
        names.looked_up.add(key)
        if name:
            names.brands[key] = name
        if i < len(missing):
            await _human_delay(DETAIL_DELAY_MIN, DETAIL_DELAY_MAX)
    for r in rows:
        if not r.get("brand"):
            r["brand"] = names.brand(r.get("brand_id"))


async def _run_listing(targets: List[dict], final_prefix: str, title: str, sort: str,
                       max_products_per_target: Optional[int], resume: Optional[bool],
                       names: Optional[_Names] = None) -> pd.DataFrame:
    global _blocks
    _blocks = 0
    if sort not in SORTS:
        print(f"⚠️  Unknown sort '{sort}' — using '{DEFAULT_SORT}'.")
        sort = DEFAULT_SORT

    prefix = _CHECKPOINT_FILES["listing"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    done = {str(r.get("target")) for r in all_rows}

    print(f"\n🛍️  MULTY Beauty — {title}  ({len(targets)} target(s), sort: {SORTS[sort][1]})")
    try:
        names = names or await _names()
        for i, target in enumerate(targets, 1):
            if target["label"] in done:
                print(f"\n⏭️  [{i}/{len(targets)}] '{target['label']}' — already collected, skip.")
                continue
            print(f"\n🏷️  [{i}/{len(targets)}] {target['kind']} '{target['label']}'")
            rows = await _collect_list(target, sort, max_products_per_target, names)
            if not rows:
                print("   ℹ️  No products.")
            await _fill_missing_brands(rows, names)
            all_rows.extend(rows)
            done.add(target["label"])
            _save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, "auto")
            if i < len(targets):
                await _human_delay(TARGET_PAUSE_MIN, TARGET_PAUSE_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, "final")
    return _save_final(all_rows, final_prefix, LISTING_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Public API: listings
# ════════════════════════════════════════════════════════════════
async def run_search_keyword(
    keywords: List[str],
    max_products_per_keyword: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    sort: str = DEFAULT_SORT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Products whose title contains each keyword (the site's own search).
    Titles are mostly English, so 'sunscreen' / 'SPF' find more than 'กันแดด'.
    """
    targets = [{"kind": "keyword", "label": k.strip(), "filters": {"keyword": k.strip()}}
               for k in keywords if str(k).strip()]
    if not targets:
        print("❌ run_search_keyword: no keywords given.")
        return pd.DataFrame()
    return await _run_listing(targets, "multybeauty_search", "Keyword search", sort,
                              max_products_per_keyword, resume)


async def run_brand_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    sort: str = DEFAULT_SORT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Every product of each brand — or of the whole store.

    targets : "ALL" (= the whole store, ~2,700 products in ~14 calls), brand URLs
              ("https://www.multybeauty.com/brand/1028/Canmake"), brand ids
              ("1028") or brand names ("Canmake", "cosrx" → CosRx + CosRx_C)
    sort    : a key of SORTS — rank = position in that order (default: best sellers)

    Rows: source, target, rank, product_id, product_name, brand, category,
    price_thb, original_price_thb, discount_pct, sold_count, sold_count_text,
    stock, in_stock, rating, image_url, product_url, …
    """
    resolved = await _resolve_brand_targets(targets)
    if not resolved:
        print("❌ run_brand_products: no brand / ALL target could be resolved.")
        return pd.DataFrame()
    prefix = "multybeauty_all_products" if all(t["kind"] == "all" for t in resolved) else "multybeauty_brand_list"
    return await _run_listing(resolved, prefix, "Brand / whole-store products", sort,
                              max_products_per_target, resume)


async def run_category_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    sort: str = DEFAULT_SORT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Products per category or sub-category, ranked by `sort` (default: best sellers).

    targets : "ALL" (every sub-category of every category), "เมคอัพ" (a category),
              "เมคอัพ/ปาก" (one sub-category), "เมคอัพ/*" (every sub-category of
              it), a sub-category name alone ("ปาก"), or /category/<id>/… and
              /sub-category/<id>/… URLs
    """
    resolved = await _resolve_category_targets(targets)
    if not resolved:
        print("❌ run_category_products: no category could be resolved. Categories on the site:")
        print(await category_menu_text())
        return pd.DataFrame()
    return await _run_listing(resolved, "multybeauty_category_list", "Category products", sort,
                              max_products_per_target, resume)


# ════════════════════════════════════════════════════════════════
# Public API: product details
# ════════════════════════════════════════════════════════════════
def _targets_from_input(product_urls: Optional[List[str]],
                        df_product: Optional[pd.DataFrame]) -> Dict[str, dict]:
    """Merge URLs + a dataframe into {product_url: row-or-empty}, in first-seen order.
    Keeps the caller's URL so later merges on product_url line up."""
    targets: Dict[str, dict] = {}
    if df_product is not None and not df_product.empty and "product_url" in df_product.columns:
        for row in df_product.to_dict(orient="records"):
            url = row.get("product_url")
            if isinstance(url, str) and _product_id(url) and url not in targets:
                targets[url] = row
    for url in product_urls or []:
        text = str(url).strip()
        pid = _product_id(text)
        if not pid:
            print(f"   ⚠️  Skipping — no /product/<id> in: {url}")
            continue
        key = text if text.startswith("http") else product_url(pid)
        targets.setdefault(key, {})
    return targets


async def run_product_detail(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Full detail per product: brand name, sub-category, description, every
    shade / size with its own price and stock, images, rating breakdown.

    product_urls / df_product : either or both (df needs a 'product_url' column);
                                product ids ('18120') work as URLs too
    resume                    : True = start from the checkpoint and skip products in it
    """
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_detail: no MULTY product URLs provided.")
        return pd.DataFrame()

    global _blocks
    _blocks = 0
    prefix = _CHECKPOINT_FILES["detail"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    done_urls = {r.get("product_url") for r in all_rows}
    todo = [u for u in targets if u not in done_urls]
    minutes = len(todo) * (DETAIL_DELAY_MIN + DETAIL_DELAY_MAX) / 2 / 60

    print(f"\n📝 MULTY Beauty — Product Detail  ({len(todo):,} to fetch, "
          f"{len(targets) - len(todo):,} already done, ~{minutes:.0f} min)")
    try:
        names = await _names()
        for i, url in enumerate(todo, 1):
            pid = _product_id(url)
            data = await _post("/detail", {"id": pid}, f"detail {pid}")
            d = (data or {}).get("data")
            if not d:
                print(f"   ⚠️  [{i}/{len(todo)}] No data for {pid} (removed or not found).")
            else:
                row = _detail_row(d, url, names)
                all_rows.append(row)
                price = _baht(row["price_thb"]) or "-"
                print(f"   ✅ [{i}/{len(todo)}] {row['product_name'][:65]}  {price}  "
                      f"sold {row['sold_count_text'] or 0}  ({row['variants_count']} variant(s))")
            if i % CHECKPOINT_EVERY == 0:
                _save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "auto")
            if i < len(todo):
                await _human_delay(DETAIL_DELAY_MIN, DETAIL_DELAY_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "final")
    return _save_final(all_rows, "multybeauty_detail", DETAIL_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Public API: reviews
# ════════════════════════════════════════════════════════════════
def _has_reviews(row: dict) -> Optional[bool]:
    """True / False from a review_count or rating column; None when the row has neither."""
    for col in ("review_count", "rating"):
        if col in row:
            value = _num(row.get(col)) if not pd.isna(row.get(col)) else None
            return bool(value and value > 0)
    return None


async def run_product_reviews(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    max_reviews_per_product: Optional[int] = DEFAULT_MAX_REVIEWS_PER_PRODUCT,
    resume: Optional[bool] = None,
    only_rated: bool = True,
) -> pd.DataFrame:
    """
    Customer reviews per product (comment, stars, shade bought, date).

    Reviews are rare on MULTY, so with only_rated=True products whose input
    row shows rating / review_count 0 are skipped without a call.
    """
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_reviews: no MULTY product URLs provided.")
        return pd.DataFrame()
    if only_rated:
        flags = {u: _has_reviews(row) for u, row in targets.items()}
        skipped = [u for u, f in flags.items() if f is False]
        if skipped:
            print(f"   ℹ️  {len(skipped):,} product(s) show no rating — skipped "
                  f"({len(targets) - len(skipped):,} left).")
            targets = {u: r for u, r in targets.items() if flags[u] is not False}

    global _blocks
    _blocks = 0
    prefix = _CHECKPOINT_FILES["review"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    done_urls = {r.get("product_url") for r in all_rows}
    todo = [u for u in targets if u not in done_urls]

    print(f"\n💬 MULTY Beauty — Reviews  ({len(todo):,} product(s) to fetch)")
    try:
        for i, url in enumerate(todo, 1):
            pid = _product_id(url)
            raw_name = (targets[url] or {}).get("product_name")
            name = _clean_text(raw_name) if isinstance(raw_name, str) else ""
            rows_p: List[dict] = []
            offset = 0
            while True:
                limit = REVIEW_PAGE_SIZE
                if max_reviews_per_product:
                    limit = min(limit, max_reviews_per_product - len(rows_p))
                body = {"id": pid, "sku_id": "", "rate": "", "have_media": False,
                        "limit": limit, "offset": offset}
                data = await _post("/review/list", body, f"reviews {pid}")
                items = (data or {}).get("list") or []
                for r in items:
                    rows_p.append(_review_row(r, len(rows_p) + 1, pid, name, url))
                offset += len(items)
                if len(items) < limit or (max_reviews_per_product and len(rows_p) >= max_reviews_per_product):
                    break
                await _human_delay(REVIEW_DELAY_MIN, REVIEW_DELAY_MAX)
            all_rows.extend(rows_p)
            print(f"   ✅ [{i}/{len(todo)}] {pid} {name[:55]}  →  {len(rows_p)} review(s)")
            if i % CHECKPOINT_EVERY == 0:
                _save_checkpoint(all_rows, prefix, REVIEW_DEDUPE_COLS, "auto")
            if i < len(todo):
                await _human_delay(REVIEW_DELAY_MIN, REVIEW_DELAY_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, REVIEW_DEDUPE_COLS, "final")
    return _save_final(all_rows, "multybeauty_review", REVIEW_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="MULTY Beauty (multybeauty.com) scraper")
    parser.add_argument("--all", action="store_true", help="every product in the store")
    parser.add_argument("--brands", default="", help="brand names / URLs / ids, comma separated")
    parser.add_argument("--categories", default="",
                        help="ALL, เมคอัพ, เมคอัพ/ปาก, เมคอัพ/* or URLs, comma separated")
    parser.add_argument("--keywords", default="", help="title search keywords, comma separated")
    parser.add_argument("--sort", default=DEFAULT_SORT, choices=list(SORTS))
    parser.add_argument("--max", type=int, default=0, help="max products per target (0 = all)")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the first N listed products (-1 = all)")
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
        frames = []
        limit = args.max or None
        if args.all or args.brands:
            frames.append(await run_brand_products((["ALL"] if args.all else []) + split(args.brands),
                                                   max_products_per_target=limit, sort=args.sort))
        if args.categories:
            frames.append(await run_category_products(split(args.categories),
                                                      max_products_per_target=limit, sort=args.sort))
        if args.keywords:
            frames.append(await run_search_keyword(split(args.keywords),
                                                   max_products_per_keyword=limit, sort=args.sort))
        listed = pd.concat([f for f in frames if f is not None and not f.empty], ignore_index=True) \
            if any(f is not None and not f.empty for f in frames) else pd.DataFrame()
        if args.detail and not listed.empty:
            subset = listed.drop_duplicates("product_url")
            if args.detail > 0:
                subset = subset.head(args.detail)
            await run_product_detail(df_product=subset)
        if not frames:
            parser.print_help()

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
