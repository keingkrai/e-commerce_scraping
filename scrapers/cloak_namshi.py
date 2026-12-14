"""
cloak_namshi.py
────────────────────────────────────────────────────────────────
Namshi (www.namshi.com — GCC fashion + beauty retailer, owned by noon) scraper:
category / brand listings and product details. No login. Pages are loaded in a real Chrome / Edge
window driven by Playwright (BrowserClient in _plain_common.py — the site does not answer scripts, see
"Test status"); `--plain` / set_client_mode("plain") switches to plain `requests`. In both cases
robots.txt is read first and obeyed.

Confirmed on the live site (survey 2026-12-09; page structure re-checked the
same day in a browser):
  • The root namshi.com is only a country picker; the real storefronts are
    /uae-en/, /saudi-en/ … Only /uae-en/ was tested.
  • Next.js App Router pages. A category / brand page streams its data inside
    `self.__next_f.push([1,"…"])` script chunks:
      - 60 modules  {"type":"productBox","product":{…}}  per page
      - "searchMeta":{currentPage,pageSize:60,totalCount,totalPages}
      - "pills":{category, categoryCarousel:[{name, code, isParent}]}  (sub-categories)
    plus JSON-LD (ItemList, BreadcrumbList). Paging is `?page=N`.
  • How deep a listing goes (re-checked in a browser 2026-12-14): `?page=N` works up to
    page 166 (60 per page ≈ 10,000 products) — the "500 products" of the first survey
    was only the JSON-LD ItemList. A listing with more than that (searchMeta.totalCount
    > totalPages × 60, e.g. women-clothing = 159,089) still shows only its first ~10,000.
    The category / brand modes below stay at 9 pages (MAX_PAGES_PER_TARGET) and follow
    the page's own sub-category carousel (expand=True), keeping the deepest category for
    each product; the whole-site mode (run_whole_site) reads all the pages.
  • A listing product has: parentSku, sku, uri, title, brand, brandCode, normalPrice,
    salePrice, discountPercent, dealCode, imageKeys, maxQty, badges, tags,
    reviewSummary {ratingAvg, ratingCount, ratingDistribution}, promise (delivery).
    Sales: a rotating tag like "100+ sold recently" on some products — a rounded
    figure for a short recent window, NOT a lifetime total.
  • Product page: JSON-LD Product (name, brand, sku, price, currency, category path,
    rating) — the rest comes from the same streamed payload.

robots.txt (read live every run): `*` disallows /_svc/, /_vs/, any URL containing
discount_percent= / arrival_date= / nms_colour= / nms_occasion= / size_group=, and
`?q=` — so SEARCH IS NOT USED (categories and brands only). The file also bans the
default "python-requests" agent by name; this module sends its own descriptive
User-Agent instead (see _plain_common.DEFAULT_USER_AGENT).

Test status: the parsers are tested offline against pages rebuilt from what was captured in a
person's browser. A live run from the developer's PC does NOT get far (checked 2026-12-14):
  • plain HTTP — Namshi's front end accepts the TLS connection and then never answers a request from
    Python, curl or PowerShell (even robots.txt hangs ~19 s, then the connection is reset);
  • Playwright driving the installed Chrome unmodified, visible window (the default here) — robots.txt
    and the first listing page load fine (200, 1.5 MB, parsed: 60 products, 11 sub-categories, 222
    brands), then every further load fails with net::ERR_HTTP2_PROTOCOL_ERROR, on any path, also after
    waiting 90 s; headless Chrome is refused from the first request;
  • a real person's browser (the app's built-in one) reads the pages up to page 166 without trouble.
So the site tells automated clients — scripts and automated browsers alike — from people, and this
module does not disguise the automation (no stealth patches, no changed User-Agent / headers, no fresh
session per page), so a long run cannot get through from there. The run stops after a few unanswered
pages in a row and keeps what it has. Where the site does answer (another network, or if its policy
changes) everything below works as written; the offline tests cover the logic.

Not done on purpose:
  • Keyword search (robots.txt), reviews (only the rating summary is on the page),
    stock (the page shows a cap `maxQty`, not real stock — kept as max_qty).
  • Nothing tries to get around a block: on 403 / 429 / a challenge the run waits,
    retries, and stops (saving what it has) if blocks repeat.

Whole-site mode (run_whole_site) — every product of one storefront, from public listing pages only:
  1. Start from the department categories (SITE_SEEDS), read page 1 of each listing.
  2. A listing the site lets us read completely (≤ ~10,000 products) is read page by page.
     A bigger one is split: into its own sub-categories (the page's carousel), or — a leaf
     that is still too big — into the page's brand filter ("<category>/<brand>/", the same
     path form the site's own menus link to; the brand counts add up to the listing's total).
  3. Optional brand check: the brand index (/uae-en/brands/, ~1,600 brands) is read, and any
     brand whose page shows more products than were collected is read too — this closes gaps
     left by sub-categories that do not add up to their parent.
  Rows are appended to a CSV listing by listing (a stop or a crash loses nothing), finished
  listings are noted in a side file so a run can be resumed, and a coverage file says what
  each listing was (read / split / capped / failed). It is huge — see the notes at run_whole_site.

Public entry-points:
  run_category_products(targets)          →  pd.DataFrame  listing rows ("women-beauty-skincare", URLs)
  run_brand_products(targets)             →  pd.DataFrame  listing rows ("skin1004", "men-beauty/clinique", URLs)
  run_whole_site(...)                     →  pd.DataFrame  listing rows of the whole storefront
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  fetch_subcategories(target)             →  list of (code, name) the page offers
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "site")
"""

import asyncio
import functools
import html as html_lib
import json
import os
import re
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd

from scrapers._plain_common import (
    BrowserClient, Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, json_after, make_timestamp,
    next_flight_text, sanitize_for_excel, scraped_date, to_number, where, write_xlsx_parts,
)

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════
SITE = "https://www.namshi.com"
IMG_BASE = "https://f.nooncdn.com/p/"

DEFAULT_STOREFRONT = "uae-en"
# storefront → (currency, country label). Only uae-en has been tested.
STOREFRONTS = {
    "uae-en":   ("AED", "UAE"),
    "saudi-en": ("SAR", "Saudi Arabia"),
}

PAGE_SIZE = 60
MAX_PAGES_PER_TARGET = 9          # category / brand modes: 500 products per listing ≈ 9 pages (kept on
                                  # purpose; the site itself goes to page 166 — see SITE_MAX_PAGES)
EXPAND_DEPTH = 2                  # how many levels of sub-categories to follow
MAX_CATEGORIES_PER_TARGET = 40    # safety cap on the sub-category crawl
DEFAULT_MAX_PRODUCTS_PER_TARGET = None   # None = everything the listing gives

REQUEST_DELAY = (3.0, 5.0)        # seconds between calls to the same host
CHECKPOINT_EVERY = 20             # products between detail checkpoints

RESUME_FROM_BACKUP = False

LISTING_DEDUPE_COLS = ["storefront", "product_sku"]
DETAIL_DEDUPE_COLS  = ["product_url"]

_CHECKPOINT_FILES = {
    "listing": "temp_namshi_listing",
    "detail":  "temp_namshi_detail",
    "site":    "temp_namshi_site",
    "site_coverage": "temp_namshi_site_coverage",
}

# ── whole-site mode ──────────────────────────────────────────────
# Department listings the crawl starts from (all checked in a browser 2026-12-14 to be listing
# pages with products and a sub-category carousel; "women" / "men" alone are only landing pages).
SITE_SEEDS = [
    "women-clothing", "women-shoes", "women-bags", "women-accessories", "women-beauty",
    "women-sports_and_fitness",
    "men-clothing", "men-shoes", "men-bags", "men-accessories", "men-beauty",
    "men-sports_and_fitness",
    "kids", "home_and_lifestyle",
]
SITE_MAX_PAGES = 170              # the site's last readable page is 166 (≈ 10,000 products)
SITE_MAX_UNITS = 20000            # safety stop on the number of listings one run opens
SITE_MAX_DEPTH = 8                # safety stop on how deep the splits go
SITE_GAP_MIN = 5                  # brand check: a brand is read again when the site shows more than
SITE_GAP_PCT = 0.03               #   (collected + max(SITE_GAP_MIN, SITE_GAP_PCT × site total)) products
SITE_XLSX_ROWS = 100_000          # rows per .xlsx part of the final file (the .csv holds everything)

_out = Outputs("namshi", text_cols=["product_sku", "variant_sku"])
_client: Optional[PlainClient] = None

# How pages are fetched. Namshi's front end does not answer scripts (curl / requests / PowerShell all hang from the
# developer's PC, checked 2026-12-14) but does answer a real browser, so by default every page is loaded in a real
# Chrome / Edge window through Playwright (BrowserClient). "plain" = the old requests client (works only where the
# site answers it). Set with set_client_mode(), the --plain flag, or the NAMSHI_CLIENT=plain environment variable.
# The window must be visible: a headless Chrome is refused (net::ERR_HTTP2_PROTOCOL_ERROR on robots.txt, checked
# 2026-12-14) and this module does not try to make a headless browser look like a normal one.
CLIENT_MODE = "plain" if os.environ.get("NAMSHI_CLIENT", "").strip().lower() == "plain" else "browser"

_SKU_RE = re.compile(r"/([A-Za-z0-9]{8,})/p/?$")
_TITLE_TAIL_RE = re.compile(r"\s*\|\s*Best Price.*$", re.I)


def set_client_mode(mode: str = "browser") -> None:
    """'browser' (default: a real, visible Chrome / Edge window via Playwright) or 'plain' (requests).
    Call before a run; a client already in use is dropped."""
    global CLIENT_MODE, _client
    CLIENT_MODE = "plain" if str(mode).lower() == "plain" else "browser"
    _client = None


def _http() -> PlainClient:
    global _client
    if _client is None:
        if CLIENT_MODE == "browser":
            _client = BrowserClient(_out, delay=REQUEST_DELAY)
        else:
            _client = PlainClient(_out, delay=REQUEST_DELAY)
    return _client


async def _close_http() -> None:
    """Close the browser window (if one is open) — it starts again by itself on the next request."""
    close = getattr(_client, "aclose", None)
    if close is not None:
        await close()


def _closes_browser(fn):
    """A public run function closes the browser window when it ends, however it ends."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        try:
            return await fn(*args, **kwargs)
        finally:
            await _close_http()
    return wrapper


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' / 'site' checkpoint holds, so a caller can offer to resume."""
    if kind == "site":
        return site_checkpoint_summary()
    return _out.checkpoint_summary(_CHECKPOINT_FILES[kind], key_col="product_url")


# ════════════════════════════════════════════════════════════════
# URLs & targets
# ════════════════════════════════════════════════════════════════
def _storefront_info(storefront: str) -> Tuple[str, str]:
    return STOREFRONTS.get(storefront, ("", storefront))


def listing_url(storefront: str, code: str, page: int = 1) -> str:
    """https://www.namshi.com/uae-en/women-beauty-skincare/?page=2"""
    url = f"{SITE}/{storefront}/{code.strip('/')}/"
    return url + (f"?page={page}" if page > 1 else "")


def _resolve_target(text: str, default_storefront: str) -> Optional[Tuple[str, str]]:
    """'women-beauty-skincare' / 'men-beauty/clinique' / a namshi.com URL → (storefront, code)."""
    text = (text or "").strip()
    if not text:
        return None
    if text.startswith("http"):
        parts = urlsplit(text)
        if "namshi.com" not in parts.netloc:
            return None
        segs = [s for s in parts.path.split("/") if s]
        if len(segs) >= 2 and re.fullmatch(r"[a-z]+-[a-z]{2}", segs[0]):
            return segs[0], "/".join(segs[1:])
        return default_storefront, "/".join(segs)
    return default_storefront, text.strip("/")


def product_url(storefront: str, uri: str) -> str:
    uri = str(uri or "")
    return uri if uri.startswith("http") else f"{SITE}/{storefront}{uri if uri.startswith('/') else '/' + uri}"


def _sku_from(value) -> Optional[str]:
    text = str(value or "").strip()
    m = _SKU_RE.search(urlsplit(text).path if text.startswith("http") else text)
    if m:
        return m.group(1)
    return text if re.fullmatch(r"Z[A-Z0-9]{8,}", text) else None


# ════════════════════════════════════════════════════════════════
# Page parsing
# ════════════════════════════════════════════════════════════════
def _product_boxes(flight: str) -> List[dict]:
    marker = '"type":"productBox","product":'
    dec = json.JSONDecoder()
    out, pos = [], 0
    while True:
        i = flight.find(marker, pos)
        if i < 0:
            return out
        i += len(marker)
        try:
            obj, end = dec.raw_decode(flight, i)
        except ValueError:
            pos = i
            continue
        if isinstance(obj, dict):
            out.append(obj)
        pos = end


def _breadcrumb_names(ld: List[dict]) -> List[str]:
    crumbs = next((o for o in ld if o.get("@type") == "BreadcrumbList"), None)
    names = []
    for e in (crumbs or {}).get("itemListElement", []):
        names.append(str(e.get("name") or (e.get("item") or {}).get("name") or "").strip())
    return [n for n in names if n]


def _brand_facet(flight: str, pills: dict) -> List[Tuple[str, str, int]]:
    """[(brand code, name, products)] of the page's brand filter. It lists every brand of the listing and
    the counts add up to searchMeta.totalCount (checked 2026-12-14 on dresses: 392 brands, 27,859)."""
    filters = json_after(flight, '"nav":{"filters":')
    if not isinstance(filters, list):
        filters = pills.get("topFilters") or []
    for f in filters:
        if isinstance(f, dict) and f.get("code") == "brand_code":
            return [(str(d["code"]), str(d.get("name") or ""), int(to_number(d.get("count")) or 0))
                    for d in (f.get("data") or []) if isinstance(d, dict) and d.get("code")]
    return []


def parse_listing_page(html: str) -> dict:
    """Listing HTML → {'products': [productBox dicts], 'meta': searchMeta, 'subcategories': [(code, name)],
    'category_name': str, 'breadcrumb': [names],
    'children': [{'code', 'name', 'is_parent'}]  (the whole carousel, parents included),
    'brands': [(code, name, count)]  (the brand filter)}."""
    flight = next_flight_text(html)
    products = _product_boxes(flight)
    meta = json_after(flight, '"searchMeta":') or {}
    pills = json_after(flight, '"pills":') or {}
    carousel = [c for c in (pills.get("categoryCarousel") or []) if isinstance(c, dict) and c.get("code")]
    subs = [(c.get("code"), c.get("name")) for c in carousel]
    ld = extract_ld_json(html)
    return {
        "products": products,
        "meta": meta,
        "subcategories": subs,
        "children": [{"code": str(c["code"]), "name": str(c.get("name") or ""), "is_parent": bool(c.get("isParent"))}
                     for c in carousel],
        "brands": _brand_facet(flight, pills),
        "category_name": str(pills.get("category") or ""),
        "breadcrumb": _breadcrumb_names(ld),
    }


_BRAND_INDEX_RE = re.compile(
    r'<a[^>]*href="/(?P<sf>[a-z]+-[a-z]{2})/(?P<code>[^"/?#]+)/"[^>]*>\s*<p[^>]*BrandList_brandName[^>]*>(?P<name>[^<]*)</p>')


def parse_brand_index(html: str, storefront: str) -> List[Tuple[str, str]]:
    """The brand index page (/uae-en/brands/) → [(brand code, name)] in page order. The page is server-rendered;
    brand links sit in <p class="BrandList_brandName…"> (the menu's own links are not matched)."""
    out, seen = [], set()
    for m in _BRAND_INDEX_RE.finditer(html or ""):
        code = m.group("code")
        if m.group("sf") == storefront and code not in seen:
            seen.add(code)
            out.append((code, html_lib.unescape(m.group("name")).strip()))
    return out


def _sold_recently(product: dict) -> Tuple[str, Optional[int]]:
    """('100+ sold recently', 100) from the product's rotating tag; ('', None) when there is none."""
    rotating = ((product.get("tags") or {}).get("rotating") or {})
    for text in rotating.values():
        if "sold" in str(text).lower():
            m = re.search(r"(\d[\d,]*)\s*\+?", str(text))
            return str(text), int(m.group(1).replace(",", "")) if m else None
    return "", None


def _rating_cols(summary: dict) -> dict:
    summary = summary or {}
    dist = summary.get("ratingDistribution") or {}
    cols = {"rating": to_number(summary.get("ratingAvg")), "rating_count": to_number(summary.get("ratingCount"))}
    for star in (5, 4, 3, 2, 1):
        cols[f"rating_{star}"] = to_number(dist.get(str(star)))
    return cols


def _listing_row(storefront: str, target: str, category_code: str, category_name: str, breadcrumb: List[str],
                 rank: int, page: int, p: dict) -> dict:
    currency, country = _storefront_info(storefront)
    sold_text, sold_min = _sold_recently(p)
    keys = p.get("imageKeys") or []
    promise = p.get("promise") or {}
    tags = p.get("tags") or {}
    all_tags = [str(v) for group in tags.values() if isinstance(group, dict) for v in group.values()]
    row = {
        "platform": "Namshi",
        "country": country,
        "storefront": storefront,
        "target": target,
        "category_code": category_code,
        "category_name": category_name,
        "category_path": " > ".join(breadcrumb),
        "rank": rank,
        "page": page,
        "product_sku": str(p.get("parentSku") or ""),
        "variant_sku": str(p.get("sku") or ""),
        "product_name": str(p.get("title") or "").strip(),
        "brand": str(p.get("brand") or "").strip(),
        "brand_code": str(p.get("brandCode") or ""),
        "product_url": product_url(storefront, p.get("uri")),
        "currency": currency,
        "normal_price": to_number(p.get("normalPrice")),
        "sale_price": to_number(p.get("salePrice")),
        "discount_pct": to_number(p.get("discountPercent")),
        "deal_code": str(p.get("dealCode") or ""),
        "sold_recently_text": sold_text,
        "sold_recently_min": sold_min,
        "tags": " | ".join(dict.fromkeys(all_tags)),
        "badges": " | ".join(str(b) for b in (p.get("badges") or [])),
        "is_rocket": bool(p.get("isRocket")),
        "delivery_promise": (str(promise.get("text") or "") + str(promise.get("estimate") or "")).strip(),
        "has_variant": bool(p.get("hasVariant")),
        "max_qty": to_number(p.get("maxQty")),
        "listing_type": str(p.get("listingType") or ""),
        "image_url": IMG_BASE + keys[0] if keys else "",
        "images_count": len(keys),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }
    row.update(_rating_cols(p.get("reviewSummary")))
    return row


# ════════════════════════════════════════════════════════════════
# Listing
# ════════════════════════════════════════════════════════════════
async def _get_listing_page(storefront: str, code: str, page: int) -> Tuple[str, Optional[dict]]:
    """("ok", parsed page) / ("missing", None) for a 404 / ("failed", None) when it could not be read."""
    resp = await _http().get(listing_url(storefront, code, page), f"{code} p{page}")
    if resp is None:
        return "failed", None
    if resp.status_code == 404:
        print(f"   ⚠️  {code}: page not found (wrong category / brand code?)")
        return "missing", None
    if resp.status_code != 200:
        print(f"   ⚠️  {code} p{page}: HTTP {resp.status_code}")
        return "failed", None
    parsed = parse_listing_page(resp.text)
    if not parsed["products"]:
        print(f"   ⚠️  {code} p{page}: no products found on the page")
        _out.dump_debug(f"no_products_{code}_{page}", resp.text)
        if parsed["meta"].get("totalCount") != 0:      # not simply an empty category
            return "failed", None
    return "ok", parsed


@_closes_browser
async def fetch_subcategories(target: str, storefront: str = DEFAULT_STOREFRONT) -> List[Tuple[str, str]]:
    """The sub-categories the page of `target` offers (code, name) — handy for choosing targets."""
    resolved = _resolve_target(target, storefront)
    if not resolved:
        return []
    sf, code = resolved
    _, parsed = await _get_listing_page(sf, code, 1)
    return parsed["subcategories"] if parsed else []


async def _collect_category(sf: str, code: str, target: str, max_products: Optional[int],
                            children_out: list, rows: List[dict]) -> bool:
    """Every page of one category / brand listing, into `rows` (filled as it goes, so a stopped run keeps
    them). Sub-category codes found on page 1 go to children_out. Returns False when a page could not be read."""
    page = 1
    while True:
        status, parsed = await _get_listing_page(sf, code, page)
        if parsed is None:
            return status == "missing"
        if page == 1:
            children_out.extend(parsed["subcategories"])
        meta = parsed["meta"]
        total_pages = int(meta.get("totalPages") or 1)
        for p in parsed["products"]:
            if max_products and len(rows) >= max_products:
                break
            rows.append(_listing_row(sf, target, code, parsed["category_name"], parsed["breadcrumb"],
                                     len(rows) + 1, page, p))
        print(f"   📄 {code} page {page}/{min(total_pages, MAX_PAGES_PER_TARGET)}: "
              f"{len(parsed['products'])} item(s)  ({len(rows):,} so far, site says {meta.get('totalCount', '?')})")
        if (not parsed["products"] or page >= min(total_pages, MAX_PAGES_PER_TARGET)
                or (max_products and len(rows) >= max_products)):
            return True
        page += 1


def _merge(best: Dict[str, dict], rows: List[dict]) -> None:
    """Add `rows` to `best` (sku → row). The deepest category wins; the same category read again (a
    resumed target) replaces the old row."""
    for r in rows:
        key = f"{r['storefront']}|{r['product_sku']}"
        old = best.get(key)
        if old is None or r["category_code"] == old["category_code"]:
            best[key] = r
        elif len(r["category_code"]) > len(old["category_code"]):
            r["rank"] = old["rank"]              # keep the position in the first (broadest) listing
            best[key] = r


async def _crawl_target(sf: str, code: str, target: str, expand: bool, max_products: Optional[int],
                        best: Dict[str, dict]) -> bool:
    """Collect `code` and (expand=True) its sub-categories into `best`. Returns True when every page that
    was asked for was read."""
    queue: List[Tuple[str, int]] = [(code, 0)]
    visited, complete = set(), True
    while queue and len(visited) < MAX_CATEGORIES_PER_TARGET:
        cur, depth = queue.pop(0)
        if cur in visited:
            continue
        visited.add(cur)
        children: list = []
        rows: List[dict] = []
        try:
            read_all = await _collect_category(sf, cur, target, max_products, children, rows)
        finally:                                  # keeps the rows even when the run stops in this category
            _merge(best, rows)
        complete = complete and read_all
        if expand and depth < EXPAND_DEPTH:
            for child_code, child_name in children:
                # only categories BELOW the current one (the carousel also lists its parents)
                if child_code and child_code.startswith(cur.rstrip("/").split("/")[-1] + "-") and child_code not in visited:
                    queue.append((child_code, depth + 1))
    return complete


@_closes_browser
async def _run_listing(targets: List[str], final_prefix: str, title: str, storefront: str, expand: bool,
                       max_products: Optional[int], resume: Optional[bool]) -> pd.DataFrame:
    if storefront not in STOREFRONTS:
        print(f"⚠️  Storefront '{storefront}' has not been tested (known: {', '.join(STOREFRONTS)}) — trying anyway.")
    resolved = []
    for t in targets:
        r = _resolve_target(t, storefront)
        if r and r not in resolved:
            resolved.append(r)
    if not resolved:
        print(f"❌ {title}: no Namshi targets given.")
        return pd.DataFrame()

    prefix = _CHECKPOINT_FILES["listing"]
    use_resume = RESUME_FROM_BACKUP if resume is None else resume
    rows_loaded = _out.load_backup(prefix, use_resume)
    best: Dict[str, dict] = {f"{r['storefront']}|{r['product_sku']}": r for r in rows_loaded}
    if use_resume:
        done = _out.read_done(prefix)
    else:
        done = set()
        _out.reset_done(prefix)
    todo = [(sf, code) for sf, code in resolved if f"{sf}/{code}" not in done]
    _http().reset_run()

    print(f"\n🛍️  Namshi — {title}  ({len(todo)} to collect, {len(resolved) - len(todo)} already done; "
          f"{'with' if expand else 'without'} sub-categories)")
    try:
        for i, (sf, code) in enumerate(todo, 1):
            print(f"\n📂 [{i}/{len(todo)}] {sf}/{code}")
            if await _crawl_target(sf, code, f"{sf}/{code}", expand, max_products, best):
                _out.mark_done(prefix, f"{sf}/{code}")
            else:
                print(f"   ⚠️  {code} is not finished — it will be read again if you resume")
            _out.save_checkpoint(list(best.values()), prefix, LISTING_DEDUPE_COLS, f"after {code}")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    rows = list(best.values())
    _out.save_checkpoint(rows, prefix, LISTING_DEDUPE_COLS, "final")
    return _out.save_final(rows, final_prefix, LISTING_DEDUPE_COLS)


async def run_category_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    storefront: str = DEFAULT_STOREFRONT,
    expand: bool = True,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Products of categories — codes like 'women-beauty-skincare' or namshi.com category URLs.
    expand=True also follows the sub-categories the page lists (a listing alone stops at 500 products)."""
    return await _run_listing(targets, "namshi_listing_category", "Category products", storefront, expand,
                              max_products_per_target, resume)


async def run_brand_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    storefront: str = DEFAULT_STOREFRONT,
    expand: bool = False,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Products of brand pages — brand codes like 'skin1004', 'men-beauty/clinique' or namshi.com URLs."""
    return await _run_listing(targets, "namshi_listing_brand", "Brand products", storefront, expand,
                              max_products_per_target, resume)


# ════════════════════════════════════════════════════════════════
# Whole site
# ════════════════════════════════════════════════════════════════
def _is_capped(meta: dict) -> bool:
    """True when the site counts more products in a listing than its pages reach
    (searchMeta.totalCount > totalPages × 60; totalPages stops at 166)."""
    total = int(to_number(meta.get("totalCount")) or 0)
    pages = int(to_number(meta.get("totalPages")) or 0)
    return total > pages * PAGE_SIZE


async def _read_unit_pages(sf: str, path: str, cat: str, first: dict, rows: List[dict]) -> Tuple[bool, int]:
    """Every page of one listing, starting from its already-parsed page 1, into `rows` (filled as it goes,
    so a stopped run keeps them). Returns (every page read, pages read)."""
    total_pages = min(int(to_number(first["meta"].get("totalPages")) or 1), SITE_MAX_PAGES)
    parsed, page = first, 1
    while True:
        for p in parsed["products"]:
            rows.append(_listing_row(sf, f"{sf}/{path}", cat, parsed["category_name"], parsed["breadcrumb"],
                                     len(rows) + 1, page, p))
        if page % 10 == 0 or page == total_pages:
            print(f"   📄 {path} page {page}/{total_pages}  ({len(rows):,} rows)")
        if page >= total_pages:
            return True, page
        page += 1
        _, parsed = await _get_listing_page(sf, path, page)
        if parsed is None:
            return False, page - 1


def _site_seeds(seeds: Optional[List[str]], storefront: str) -> List[str]:
    """Category codes / URLs given by the caller (Enter / 'ALL' / nothing = SITE_SEEDS) → category codes."""
    seeds = [s for s in (seeds or []) if s.strip() and s.strip().upper() not in ("ALL", "*")]
    if not seeds:
        return list(SITE_SEEDS)
    out: List[str] = []
    for text in seeds:
        resolved = _resolve_target(text, storefront)
        if resolved and resolved[0] == storefront and resolved[1] not in out:
            out.append(resolved[1])
    return out


def site_checkpoint_summary() -> Optional[dict]:
    """What an earlier whole-site run left: {'rows', 'products', 'listings_done', 'last_collected'}."""
    path = Path(_out.temp_dir) / f"{_CHECKPOINT_FILES['site']}.csv"
    if not path.exists():
        return None
    try:
        df = pd.read_csv(path, usecols=["product_sku", "collected_at"], dtype=str)
    except Exception:
        return None
    if df.empty:
        return None
    done = {k for k in _out.read_done(_CHECKPOINT_FILES["site"]) if not k.startswith("check|")}
    return {"rows": len(df), "products": df["product_sku"].nunique(), "listings_done": len(done),
            "last_collected": df["collected_at"].max()}


class _SiteCrawl:
    """One whole-site run. Rows go to an append-only CSV listing by listing; a listing is noted as done (side
    file) only after all of its rows are written, so a stop at any moment is safe to resume."""

    def __init__(self, storefront: str, resume: bool):
        self.sf = storefront
        self.prefix = _CHECKPOINT_FILES["site"]
        self.rows_path = Path(_out.temp_dir) / f"{self.prefix}.csv"
        self.cov_path = Path(_out.temp_dir) / f"{_CHECKPOINT_FILES['site_coverage']}.csv"
        self.seen: set = set()                 # "storefront|sku" of every product collected
        self.by_brand: Counter = Counter()     # brand code → distinct products collected
        self.units_run = 0
        if resume:
            self.done = _out.read_done(self.prefix)
            self._load_seen()
        else:
            self.done = set()
            _out.reset_done(self.prefix)
            for p in (self.rows_path, self.cov_path):
                p.unlink(missing_ok=True)

    # ── bookkeeping ────────────────────────────────────────────
    def _mark(self, key: str) -> None:
        _out.mark_done(self.prefix, key)
        self.done.add(key)

    def _load_seen(self) -> None:
        if not self.rows_path.exists():
            return
        try:
            df = pd.read_csv(self.rows_path, usecols=["storefront", "product_sku", "brand_code"], dtype=str)
        except Exception as e:
            print(f"⚠️  Could not read the earlier rows {self.rows_path}: {e}")
            return
        for sf, sku, brand in zip(df["storefront"], df["product_sku"], df["brand_code"].fillna("")):
            key = f"{sf}|{sku}"
            if key not in self.seen:
                self.seen.add(key)
                self.by_brand[brand] += 1
        print(f"🔁 Resuming: {len(self.seen):,} product(s) already collected, "
              f"{len([k for k in self.done if not k.startswith('check|')]):,} listing(s) done")

    def add_rows(self, rows: List[dict]) -> None:
        if not rows:
            return
        pd.DataFrame(rows).to_csv(self.rows_path, mode="a", header=not self.rows_path.exists(),
                                  index=False, encoding="utf-8-sig")
        for r in rows:
            key = f"{r['storefront']}|{r['product_sku']}"
            if key not in self.seen:
                self.seen.add(key)
                self.by_brand[r["brand_code"]] += 1

    def cover(self, unit: str, depth: int, action: str, total=None, pages=None, rows: int = 0, note: str = "") -> None:
        row = {"collected_at": collected_at(), "listing": unit, "depth": depth, "action": action,
               "site_total": total, "pages_read": pages, "rows_read": rows, "note": note}
        pd.DataFrame([row]).to_csv(self.cov_path, mode="a", header=not self.cov_path.exists(),
                                   index=False, encoding="utf-8-sig")

    # ── one listing ────────────────────────────────────────────
    @staticmethod
    def _children(cat: str, depth: int, first: dict) -> List[str]:
        """Sub-categories of a listing from its carousel. The carousel also lists the parent (isParent) — left
        out. Below the top level only codes that extend this one are followed (kids-girls under kids-…);
        a top-level seed (or a brand page, which has no category) may point to any of its entries."""
        top = depth == 0 or not cat
        out = []
        for c in first["children"]:
            code = c["code"]
            if c["is_parent"] or code == cat:
                continue
            if top or code.startswith(cat + "-"):
                out.append(code)
        return list(dict.fromkeys(out))

    async def process(self, cat: str, brand: str, depth: int, stack: list, first: Optional[dict] = None) -> None:
        """Read one listing (category, brand, or category/brand) — or, when the site shows less than it counts,
        queue its parts on `stack`. `first` = page 1 when the caller already has it."""
        path = "/".join(p for p in (cat, brand) if p)
        key = f"{self.sf}|{cat}|{brand}"
        unit = f"{self.sf}/{path}"
        if key in self.done:
            return
        if self.units_run >= SITE_MAX_UNITS:
            raise RunStopped(f"opened {SITE_MAX_UNITS:,} listings in one run — stopping (resume to continue)")
        self.units_run += 1

        if first is None:
            print(f"\n📂 {unit}  (depth {depth}, {len(stack)} queued, {len(self.seen):,} products so far)")
            status, first = await _get_listing_page(self.sf, path, 1)
            if first is None:
                self.cover(unit, depth, "not found" if status == "missing" else "failed",
                           note="page 1 could not be read")
                return
        meta = first["meta"]
        total = int(to_number(meta.get("totalCount")) or 0)

        capped = _is_capped(meta)
        if capped and depth < SITE_MAX_DEPTH:
            kids = self._children(cat, depth, first)
            if kids:
                print(f"   ✂️  {total:,} products — more than the pages reach; splitting into {len(kids)} sub-categories")
                self.cover(unit, depth, "split by category", total, note=f"{len(kids)} sub-categories")
                stack.extend((c, brand, depth + 1) for c in reversed(kids))
                return
            brands = [code for code, _, n in first["brands"] if n > 0]
            if brands and not brand:
                print(f"   ✂️  {total:,} products and no sub-categories; splitting into {len(brands)} brands")
                self.cover(unit, depth, "split by brand", total, note=f"{len(brands)} brands")
                stack.extend((cat, b, depth + 1) for b in reversed(brands))
                return

        rows: List[dict] = []
        complete, pages = False, 0
        try:
            complete, pages = await _read_unit_pages(self.sf, path, cat, first, rows)
        finally:                                 # keeps the rows even when the run stops inside this listing
            self.add_rows(rows)
        if capped:
            note = f"site counts {total:,} but its pages reach {pages * PAGE_SIZE:,} — the rest is not readable here"
            action = "capped"
        elif not complete:
            note, action = "stopped before the last page — will be read again on resume", "partial"
        else:
            note, action = "", "read"
        if complete:
            self._mark(key)
        self.cover(unit, depth, action, total, pages, len(rows), note)
        print(f"   ✅ {action}: {len(rows):,} row(s), {pages} page(s)  →  {len(self.seen):,} distinct products")

    async def drain(self, stack: list) -> None:
        while stack:
            cat, brand, depth = stack.pop()
            await self.process(cat, brand, depth, stack)

    # ── brand check ────────────────────────────────────────────
    async def check_brands(self) -> None:
        """Read the brand index; every brand whose page counts clearly more products than were collected is read."""
        resp = await _http().get(f"{SITE}/{self.sf}/brands/", "brand index")
        if resp is None or resp.status_code != 200:
            print("   ⚠️  The brand index could not be read — brand check skipped")
            return
        brands = parse_brand_index(resp.text, self.sf)
        if not brands:
            print("   ⚠️  No brands found on the brand index page — brand check skipped")
            _out.dump_debug("brand_index", resp.text)
            return
        print(f"\n🔎 Brand check: {len(brands):,} brands on the index (one page each, ~{len(brands) * sum(REQUEST_DELAY) / 2 / 60:.0f} min "
              f"before any brand is read)")
        read = 0
        for i, (code, name) in enumerate(brands, 1):
            ckey = f"check|{self.sf}|{code}"
            if ckey in self.done or f"{self.sf}||{code}" in self.done:
                continue
            status, first = await _get_listing_page(self.sf, code, 1)
            if first is None:
                self.cover(f"{self.sf}/{code}", 0, "brand check: " + ("not found" if status == "missing" else "failed"))
                continue
            total = int(to_number(first["meta"].get("totalCount")) or 0)
            have = self.by_brand.get(code, 0)
            if total - have <= max(SITE_GAP_MIN, int(total * SITE_GAP_PCT)):
                self._mark(ckey)
                self.cover(f"{self.sf}/{code}", 0, "brand ok", total, rows=have)
                if i % 50 == 0:
                    print(f"   …{i:,}/{len(brands):,} brands checked, {read} read so far")
                continue
            read += 1
            print(f"\n🔎 [{i:,}/{len(brands):,}] {name}: the site counts {total:,}, collected {have:,} — reading it")
            stack: list = []
            await self.process("", code, 0, stack, first=first)
            await self.drain(stack)
            self._mark(ckey)

    # ── final files ────────────────────────────────────────────
    def finish(self) -> pd.DataFrame:
        if not self.rows_path.exists():
            print("   ⚠️  No data to save: namshi_site")
            return pd.DataFrame()
        df = pd.read_csv(self.rows_path, dtype={c: str for c in ("product_sku", "variant_sku", "category_code")})
        if df.empty:
            print("   ⚠️  No data to save: namshi_site")
            return pd.DataFrame()
        total_rows = len(df)
        depth = df["category_code"].fillna("").str.len()          # the deepest listing a product was seen in wins
        df = (df.assign(_depth=depth).sort_values("_depth", ascending=False, kind="stable")
                .drop(columns="_depth").drop_duplicates(subset=LISTING_DEDUPE_COLS)
                .sort_values(["target", "rank"], kind="stable").reset_index(drop=True))

        stamp = make_timestamp()
        csv_path = Path(_out.output_dir) / f"namshi_site_{stamp}.csv"
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        xlsx_paths = write_xlsx_parts(df, _out.output_dir, f"namshi_site_{stamp}", SITE_XLSX_ROWS, "namshi")

        cov_path = None
        outcomes = ""
        if self.cov_path.exists():
            cov = pd.read_csv(self.cov_path)
            cov["note"] = cov["note"].fillna("")
            cov = cov.drop_duplicates(subset=["listing"], keep="last")      # a resumed run re-visits listings
            counts = cov["action"].value_counts().to_dict()
            outcomes = ", ".join(f"{k}: {v:,}" for k, v in counts.items())
            cov_path = Path(_out.output_dir) / f"namshi_site_coverage_{stamp}.xlsx"
            sanitize_for_excel(cov).to_excel(cov_path, index=False)
            problems = cov[cov["action"].isin(["capped", "partial", "failed", "not found"])
                           | cov["action"].astype(str).str.startswith("brand check")]
            if len(problems):
                print(f"\n⚠️  {len(problems):,} listing(s) are not complete (see the coverage file):")
                for _, r in problems.head(15).iterrows():
                    print(f"   • {r['listing']}: {r['action']} — {r['note']}")
                if len(problems) > 15:
                    print(f"   … and {len(problems) - 15:,} more")

        print("\n" + "=" * 60)
        print("✅ WHOLE-SITE FILE SAVED : namshi_site")
        print(f"📊 Distinct products    : {len(df):,}  (from {total_rows:,} rows read)")
        print(f"💾 CSV (everything)     : {csv_path}")
        print(f"💾 XLSX                 : {len(xlsx_paths)} part(s) of ≤ {SITE_XLSX_ROWS:,} rows in {_out.output_dir}")
        if cov_path:
            print(f"🧭 Coverage             : {cov_path}")
            print(f"   listings by outcome  : {outcomes}")
        print("=" * 60)
        return df


@_closes_browser
async def run_whole_site(
    storefront: str = DEFAULT_STOREFRONT,
    seeds: Optional[List[str]] = None,
    verify_brands: bool = True,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Every product of one storefront, from its public listing pages.

    seeds         : department category codes / URLs to start from (None or 'ALL' = SITE_SEEDS) — pass
                    e.g. ["women-beauty", "men-beauty"] to take only those departments
    verify_brands : after the category crawl, read the brand index and read every brand whose page counts
                    clearly more products than were collected (~1,600 requests just to check)
    resume        : True = continue an earlier run (listings it finished are skipped)

    Size, honestly (2026-12-14): women-clothing alone shows 159,089 products, kids 65,160, home 23,228 — the
    storefront is several hundred thousand products, ~60 per page, ~1.8 MB per page, 3–5 s apart: a full run
    is many hours (likely more than a day) and gigabytes of traffic. It can be stopped any time and resumed.
    What it does NOT get: a listing the site counts above ~10,000 is split (sub-categories, then brands); if a
    part is still too big, only its first ~10,000 are readable — the coverage file lists those as 'capped'.
    Prices / stock are as of each page's moment, so a long run mixes days. Only uae-en has been tested.
    """
    if storefront not in STOREFRONTS:
        print(f"⚠️  Storefront '{storefront}' has not been tested (known: {', '.join(STOREFRONTS)}) — trying anyway.")
    seed_codes = _site_seeds(seeds, storefront)
    if not seed_codes:
        print("❌ Whole site: no usable department given.")
        return pd.DataFrame()
    use_resume = RESUME_FROM_BACKUP if resume is None else resume
    crawl = _SiteCrawl(storefront, use_resume)
    _http().reset_run()

    print(f"\n🌐 Namshi — WHOLE SITE ({storefront}): {len(seed_codes)} department(s): {', '.join(seed_codes)}")
    print(f"   Brand check afterwards: {'yes' if verify_brands else 'no'}.  A listing is saved as soon as it is read —")
    print("   press Ctrl+C or close the window at any time and continue later with 'resume'.")
    try:
        await crawl.drain([(c, "", 0) for c in reversed(seed_codes)])
        if verify_brands:
            await crawl.check_brands()
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
        print("   Everything read so far is saved — run again and answer 'continue' to carry on from here.")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")
        print("   Everything read so far is saved — run again and answer 'continue' to carry on from here.")
    return crawl.finish()


# ════════════════════════════════════════════════════════════════
# Product page
# ════════════════════════════════════════════════════════════════
def parse_product_page(html: str, url: str, storefront: str) -> Optional[dict]:
    ld = extract_ld_json(html)
    product = next((o for o in ld if o.get("@type") == "Product"), None)
    if not product:
        return None
    flight = next_flight_text(html)

    offers = product.get("offers") or {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    rating = product.get("aggregateRating") or {}
    images = product.get("image") or []
    images = [images] if isinstance(images, str) else images
    images = [re.sub(r"\?.*$", "", i) for i in images]
    brand = product.get("brand")
    brand = brand.get("name") if isinstance(brand, dict) else brand

    sold_text, sold_min = "", None
    rotating = json_after(flight, '"rotating":')
    if isinstance(rotating, dict):
        sold_text, sold_min = _sold_recently({"tags": {"rotating": rotating}})
    summary = json_after(flight, '"reviewSummary":') or {}
    cols = _rating_cols(summary)
    if cols["rating"] is None:
        cols["rating"] = to_number(rating.get("ratingValue"))
        cols["rating_count"] = to_number(rating.get("ratingCount"))

    category = str(offers.get("category") or "")
    code_path = [s for s in category.split("/") if s]
    currency = str(offers.get("priceCurrency") or _storefront_info(storefront)[0])
    row = {
        "platform": "Namshi",
        "country": _storefront_info(storefront)[1],
        "storefront": storefront,
        "product_sku": _sku_from(url) or "",
        "variant_sku": str(product.get("sku") or ""),
        "product_url": url,
        "product_name": re.sub(r"\s+", " ", _TITLE_TAIL_RE.sub("", str(product.get("name") or ""))).strip(),
        "brand": str(brand or "").strip(),
        "currency": currency,
        "price": to_number(offers.get("price")),
        "availability": str(offers.get("availability") or "").rsplit("/", 1)[-1],
        "category_path": " > ".join(_breadcrumb_names(ld)),
        "category_code": code_path[-1] if code_path else "",
        "sold_recently_text": sold_text,
        "sold_recently_min": sold_min,
        "images": " | ".join(images),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }
    row.update(cols)
    return row


def _targets_from_input(product_urls: Optional[List[str]], df_product: Optional[pd.DataFrame],
                        storefront: str) -> Dict[str, str]:
    """{product URL: storefront} from URLs and/or a DataFrame with a product_url column."""
    targets: Dict[str, str] = {}
    values = list(product_urls or [])
    if df_product is not None and not df_product.empty and "product_url" in df_product.columns:
        values += df_product["product_url"].dropna().astype(str).tolist()
    for v in values:
        v = str(v).strip()
        if not v.startswith("http") or "namshi.com" not in v:
            continue
        parts = [s for s in urlsplit(v).path.split("/") if s]
        sf = parts[0] if parts and re.fullmatch(r"[a-z]+-[a-z]{2}", parts[0]) else storefront
        targets.setdefault(v.split("?")[0], sf)
    return targets


@_closes_browser
async def run_product_detail(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    storefront: str = DEFAULT_STOREFRONT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Per product: name, brand, price, category path, rating + distribution, 'sold recently' tag, images.

    product_urls / df_product : either or both (df needs a 'product_url' column)
    resume                    : True = start from the checkpoint and skip products in it
    """
    targets = _targets_from_input(product_urls, df_product, storefront)
    if not targets:
        print("❌ run_product_detail: no Namshi product URLs provided.")
        return pd.DataFrame()

    prefix = _CHECKPOINT_FILES["detail"]
    all_rows: List[dict] = _out.load_backup(prefix, RESUME_FROM_BACKUP if resume is None else resume)
    done = {r.get("product_url") for r in all_rows}
    todo = [u for u in targets if u not in done]
    _http().reset_run()
    minutes = len(todo) * sum(REQUEST_DELAY) / 2 / 60

    print(f"\n📝 Namshi — Product Detail  ({len(todo):,} to fetch, {len(targets) - len(todo):,} already done, "
          f"~{minutes:.0f} min)")
    try:
        for i, url in enumerate(todo, 1):
            resp = await _http().get(url, f"product {i}")
            row = None
            if resp is not None and resp.status_code == 200:
                row = parse_product_page(resp.text, url, targets[url])
                if row is None:
                    print(f"   ⚠️  [{i}/{len(todo)}] no product data on the page")
                    _out.dump_debug(f"no_product_{i}", resp.text)
            elif resp is not None:
                print(f"   ⚠️  [{i}/{len(todo)}] HTTP {resp.status_code}")
            if row:
                all_rows.append(row)
                print(f"   ✅ [{i}/{len(todo)}] {row['product_name'][:60]}  {row['currency']} {row['price']}  "
                      f"rating {row['rating']} ({row['rating_count']})")
            if i % CHECKPOINT_EVERY == 0:
                _out.save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "auto")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "final")
    return _out.save_final(all_rows, "namshi_detail", DETAIL_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="Namshi (namshi.com) scraper — categories and brands only")
    parser.add_argument("--categories", default="", help="category codes / URLs, comma separated "
                        "(e.g. women-beauty-skincare-oils_and_serums)")
    parser.add_argument("--brands", default="", help="brand codes / URLs, comma separated (e.g. skin1004)")
    parser.add_argument("--storefront", default=DEFAULT_STOREFRONT, help="uae-en (tested) or saudi-en")
    parser.add_argument("--no-expand", action="store_true", help="don't follow sub-categories")
    parser.add_argument("--max", type=int, default=0, help="max products per target (0 = all)")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the first N listed products (-1 = all)")
    parser.add_argument("--subcategories", default="", help="just list the sub-categories of this category code")
    parser.add_argument("--site", action="store_true",
                        help="the WHOLE storefront (hundreds of thousands of products — many hours, resumable)")
    parser.add_argument("--departments", default="",
                        help="with --site: only these department category codes, comma separated "
                        "(default: every department, e.g. women-beauty,men-beauty)")
    parser.add_argument("--no-verify-brands", action="store_true",
                        help="with --site: skip the final brand-index check")
    parser.add_argument("--resume", action="store_true", help="with --site: continue the earlier whole-site run")
    parser.add_argument("--plain", action="store_true",
                        help="fetch with plain HTTP (requests) instead of a real browser window — only works where "
                        "namshi.com answers scripts")
    args = parser.parse_args()
    if args.plain:
        set_client_mode("plain")

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
        if args.site:
            await run_whole_site(args.storefront, split(args.departments) or None,
                                 verify_brands=not args.no_verify_brands, resume=args.resume)
            return
        if args.subcategories:
            for code, name in await fetch_subcategories(args.subcategories, args.storefront):
                print(f"{code}\t{name}")
            return
        frames = []
        limit = args.max or None
        if args.categories:
            frames.append(await run_category_products(split(args.categories), limit, args.storefront,
                                                      expand=not args.no_expand))
        if args.brands:
            frames.append(await run_brand_products(split(args.brands), limit, args.storefront))
        frames = [f for f in frames if f is not None and not f.empty]
        if args.detail and frames:
            subset = pd.concat(frames, ignore_index=True).drop_duplicates("product_url")
            if args.detail > 0:
                subset = subset.head(args.detail)
            await run_product_detail(df_product=subset, storefront=args.storefront)
        if not (args.categories or args.brands):
            parser.print_help()
            print("\nWhole storefront:  python -m scrapers.cloak_namshi --site [--departments women-beauty,men-beauty]")

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
