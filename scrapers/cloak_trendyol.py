"""
cloak_trendyol.py
────────────────────────────────────────────────────────────────
Trendyol (www.trendyol.com, Türkiye — also sells cosmetics at scale: category
"Kozmetik & Kişisel Bakım" counts ~376,000 items — the page itself says "100.000+" — of which only ~5,000 can be read) scraper: category / brand-category
listings, product details and the sample reviews. No login, no browser window:
plain `requests` (see _plain_common.py — robots.txt is read first and obeyed).

Confirmed on the live site (survey 2026-12-09; listing and product page re-checked
the same day):
  • From a Thai IP every page first redirects to /en/select-country ("Please select
    your country for shopping"). That is the site's own storefront picker, not a
    CAPTCHA: choosing Türkiye sets three cookies — storefrontId=1, countryCode=TR,
    language=tr — and this module sends the same three cookies. If the site still
    answers with the picker the run stops (it does not try anything else).
  • Category pages are server-rendered. The listing data sits in
      window["__single-search-result__PROPS"] = {… "data": {"products": [36], "total", "pageIndex"}}
    Pages are `?pi=N`; beyond the last page the site answers 404 / no products.
    A listing product has: id, name, brand, category, merchantId, price {current, originalPrice,
    discountedPrice}, ratingScore {averageRating, totalCount}, socialProof
    [{orderCount "3000+"}, {favoriteCount "1M"}], badges (BEST_SELLER rank …), url, images.
  • Product pages carry JSON-LD Product (price, rating, review count, the first 20 reviews,
    attributes), a WebPage breadcrumb, `window["__envoy_product-detail__PROPS"].socialProof`
    (orders in the last 3 days, basket count, favourites, page views — all rounded)
    and a data layer with the seller's name / id, the barcode and the category tree.

Sales figures are ROUNDED strings with Turkish suffixes: "3000+", "5B+" (B = bin = thousand),
"105,1B" (105.1 thousand), "1M" (million). The *_text columns keep what the site printed;
the numeric columns are the expanded values (the lower bound for a "+").

robots.txt (read live every run) disallows search (/sr, ?q=), /gw/, /pd/, filter / sort
parameters (filtreler=, siralama=, fiyat=, seller=, …) and several Gulf sub-paths, so this module
only uses category pages (/<name>-x-c<id>), brand-category pages (/<brand>-x-b<id>-c<id>) and
product pages — never search.

Whole-site mode (run_whole_site) — what the site really allows (checked in a browser 2026-12-14):
  • A listing answers 404 from `?pi=139` on: only 138 pages × 36 = 4,968 products are readable per
    category, whatever `total` says (kozmetik: total 376,163, shown on the page as "100.000+"; ?pi=138
    answers 200 and ?pi=139 404 — re-checked from Python 2026-12-14). Sorting / filter parameters are
    disallowed by robots.txt, and so is the aggregation API the page's filters come from.
  • The whole catalogue is tens of millions of products (371 product sitemaps of up to 50,000 URLs) —
    it cannot be taken page by page. What the site lists publicly and flatly (no parent / child tree
    anywhere on the pages) is /sitemap_categories.xml (3,733 categories, `<slug>-x-c<id>`) and
    /sitemap_search_combinations*.xml (brand-in-category pages `<slug>-x-b<brandId>-c<categoryId>`).
  • So the mode works like this: pick the categories (BEAUTY = a keyword list, ALL = every category in
    the sitemap, or your own slugs / ids / keywords), read each one's 138 pages, and for a category
    that shows more than that split it into its brand-in-category pages from the combinations sitemap.
    Each product keeps its own leaf category (category_id / category_name come from the product).
    Whatever still can't be reached is listed in a coverage file — it never claims completeness.
  • The `c<id>` of a URL is NOT the product's category id, and the product's brandId is NOT the `b<id>`
    of a URL — the two id spaces differ; only the sitemaps connect a category to its brands.

Not done on purpose:
  • Keyword search (robots.txt), reviews beyond the 20 in the page's JSON-LD (the rest come from
    api gateway paths this module does not call), the Gulf storefronts (not tested; several are
    disallowed by robots.txt).
  • Nothing tries to get around a block: on 403 / 429 / a challenge the run waits, retries, and
    stops (saving what it has) if blocks repeat. Run it from your own PC — third parties report
    Cloudflare answering datacenter IPs with 403.
  • Terms of service: a third-party guide says Trendyol's terms forbid automated extraction without
    written consent; the terms page was not read. Check them before commercial use.

Public entry-points:
  run_category_products(targets)          →  pd.DataFrame  listing rows ("kozmetik", "cilt-bakimi-x-c85", URLs)
  run_brand_products(targets)             →  pd.DataFrame  listing rows (brand-category slugs / URLs)
  run_whole_site(scope)                   →  pd.DataFrame  listing rows of many categories ("BEAUTY", "ALL", keywords)
  list_site_categories(scope)             →  list of (slug, category id) a scope matches (one request)
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  run_product_reviews(product_urls | df)  →  pd.DataFrame  review rows (≤ 20 per product)
  parse_count_text(text)                  →  int | None    "3000+" / "5B+" / "105,1B" / "1M" → number
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "review")
"""

import asyncio
import re
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd

from scrapers._plain_common import (
    Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, json_after, make_timestamp,
    sanitize_for_excel, scraped_date, to_number, where, write_xlsx_parts,
)

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════
SITE = "https://www.trendyol.com"
STOREFRONT_COOKIES = {"storefrontId": "1", "countryCode": "TR", "language": "tr"}

# short name → category slug. kozmetik was verified; cilt-bakimi comes from the site's own links.
CATEGORY_PRESETS = {
    "kozmetik":    "kozmetik-x-c89",       # Kozmetik & Kişisel Bakım (all beauty & personal care)
    "cilt-bakimi": "cilt-bakimi-x-c85",    # Cilt Bakımı (skincare)
}

LIST_PAGE_SIZE = 36
MAX_PAGES_PER_TARGET = 300        # safety stop; the site ends a listing earlier with 404 / no products
DEFAULT_MAX_PRODUCTS_PER_TARGET = None   # None = until the listing ends

REQUEST_DELAY = (3.0, 6.0)        # seconds between calls to the same host
CHECKPOINT_EVERY = 20             # products between detail / review checkpoints

RESUME_FROM_BACKUP = False

LISTING_DEDUPE_COLS = ["target", "product_id"]
DETAIL_DEDUPE_COLS  = ["product_url"]
REVIEW_DEDUPE_COLS  = ["product_id", "reviewer", "review_date", "comment"]

_CHECKPOINT_FILES = {
    "listing": "temp_trendyol_listing",
    "detail":  "temp_trendyol_detail",
    "review":  "temp_trendyol_review",
    "site":    "temp_trendyol_site",
    "site_coverage": "temp_trendyol_site_coverage",
    "combos":  "temp_trendyol_combos",
}

# ── whole-site mode ──────────────────────────────────────────────
CATEGORY_SITEMAP_URL = SITE + "/sitemap_categories.xml"
SITEMAP_INDEX_URL = SITE + "/sitemap_index.xml"
SITE_WINDOW_ITEMS = LIST_PAGE_SIZE * 138   # ?pi=139+ answers 404 (checked on kozmetik, 2026-12-14) → 4,968 per listing
SITE_MAX_UNITS = 30000                     # safety stop on the listings one run opens
SITE_XLSX_ROWS = 100_000                   # rows per .xlsx part of the final file (the .csv holds everything)
COMBOS_MAX_AGE_DAYS = 7                    # the brand-in-category list is re-downloaded after this many days
# Beauty / personal-care words, matched at the START of a hyphen-separated word of a category slug
# (so "oje" finds oje-x-c… but not "projektor"). The list of matches is saved and printed — check it.
BEAUTY_KEYWORDS = (
    "kozmetik", "makyaj", "cilt-bakim", "sac-bakim", "parfum", "deodorant", "sampuan", "dus-jeli", "maskara",
    "fondoten", "oje", "epilasyon", "agiz-bakim", "kisisel-bakim", "nemlendirici", "losyon", "serum", "ruj",
    "kirpik", "tiras", "gunes-krem", "yuz-temizle", "sac-boya", "dudak",
)
# Words that, at the start of a slug word, drop a category from a BEAUTY match (pet / car / carpet shampoo, laundry
# perfume, air humidifier, vanity-table furniture …). Only BEAUTY applies it — keywords you type are taken as given.
BEAUTY_EXCLUDE = ("kedi", "kopek", "hali", "oto", "camasir", "hava", "tuvalet-masasi", "organizer")

_out = Outputs("trendyol", text_cols=["product_id", "merchant_id", "barcode"])
_client: Optional[PlainClient] = None

_PID_RE = re.compile(r"-p-(\d+)")
_LISTING_KEY = 'window["__single-search-result__PROPS"]='
_PDP_KEY = 'window["__envoy_product-detail__PROPS"]='
_DATALAYER_KEY = '"__PRODUCT_DETAIL__DATALAYER", '


def _http() -> PlainClient:
    global _client
    if _client is None:
        _client = PlainClient(
            _out, headers={"Accept-Language": "tr,en;q=0.8"},
            cookies=STOREFRONT_COOKIES, cookie_domain="www.trendyol.com", delay=REQUEST_DELAY,
        )
    return _client


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' / 'review' / 'site' checkpoint holds, so a caller can offer to resume."""
    if kind == "site":
        return site_checkpoint_summary()
    return _out.checkpoint_summary(_CHECKPOINT_FILES[kind])


# ════════════════════════════════════════════════════════════════
# Helpers
# ════════════════════════════════════════════════════════════════
def parse_count_text(text) -> Optional[int]:
    """Trendyol's rounded counts → number: '3000+' → 3000, '5B+' → 5000 (B = bin = thousand),
    '105,1B' → 105100, '756K' → 756000, '1M' → 1000000, '10.000' → 10000, '' → None."""
    s = str(text or "").strip().lower().replace("+", "").replace(" ", "")
    m = re.fullmatch(r"(\d[\d.,]*)([bkm]?)", s)
    if not m:
        return None
    num, suffix = m.group(1), m.group(2)
    if re.fullmatch(r"\d{1,3}(\.\d{3})+", num):          # Turkish thousands separator: 10.000
        num = num.replace(".", "")
    else:
        num = num.replace(",", ".")
    try:
        value = float(num)
    except ValueError:
        return None
    return int(round(value * {"": 1, "b": 1_000, "k": 1_000, "m": 1_000_000}[suffix]))


def _resolve_target(text: str) -> Optional[Tuple[str, str]]:
    """'kozmetik' / 'cilt-bakimi-x-c85' / a trendyol.com URL → (slug, url). None when it isn't usable."""
    text = (text or "").strip()
    if not text:
        return None
    if text.lower() in CATEGORY_PRESETS:
        text = CATEGORY_PRESETS[text.lower()]
    if text.startswith("http"):
        parts = urlsplit(text)
        if "trendyol.com" not in parts.netloc:
            return None
        text = parts.path
    slug = text.split("?")[0].strip("/")
    if not slug or " " in slug or "-x-" not in slug:
        return None
    return slug, f"{SITE}/{slug}"


def _clean_product_url(url) -> str:
    path = str(url or "").split("?")[0]
    return path if path.startswith("http") else (SITE + path if path.startswith("/") else path)


def _product_id(value) -> Optional[str]:
    m = _PID_RE.search(urlsplit(str(value or "")).path if str(value or "").startswith("http") else str(value or ""))
    return m.group(1) if m else None


def _social(entries) -> dict:
    """[{'key': 'orderCount', 'value': '3000+'}, …] → {'order_count_text': '3000+', 'order_count': 3000, …}"""
    names = {"orderCount": "order_count", "orderCountL3D": "order_count_3d", "favoriteCount": "favorite_count",
             "basketCount": "basket_count", "pageViewCount": "page_view_count"}
    cols = {}
    for e in entries or []:
        name = names.get(e.get("key"))
        if name:
            cols[f"{name}_text"] = str(e.get("value") or "")
            cols[name] = parse_count_text(e.get("value"))
    return cols


_SOCIAL_COLS = [f"{n}{suffix}" for n in ("order_count", "order_count_3d", "favorite_count", "basket_count",
                                         "page_view_count") for suffix in ("_text", "")]


# ════════════════════════════════════════════════════════════════
# Listing
# ════════════════════════════════════════════════════════════════
def parse_listing_page(html: str) -> Optional[dict]:
    """Category page HTML → the listing's `data` object (products, total, pageIndex, title); None if absent."""
    props = json_after(html, _LISTING_KEY)
    if not isinstance(props, dict):
        return None
    data = props.get("data")
    return data if isinstance(data, dict) else None


def _listing_row(target: str, rank: int, page: int, data: dict, p: dict) -> dict:
    price = p.get("price") or {}
    current = to_number(price.get("current"))
    if current is None:
        current = to_number((p.get("singlePrice") or {}).get("salePriceNumeric"))
    original = to_number(price.get("originalPrice")) or to_number(price.get("old"))
    discount = round((1 - current / original) * 100, 1) if current and original and original > current else 0
    rating = p.get("ratingScore") or {}
    avg = to_number(rating.get("averageRating"))
    category = p.get("category") or {}
    badges = p.get("badges") or {}
    rank_badge = badges.get("topRankingBadge") or {}
    attrs = (p.get("productCardAttributes") or {}).get("attributes") or []
    row = {
        "platform": "Trendyol",
        "country": "Türkiye",
        "target": target,
        "category_title": str(data.get("title") or ""),
        "rank": rank,
        "page": page,
        "product_id": str(p.get("id") or p.get("contentId") or ""),
        "product_name": str(p.get("name") or "").strip(),
        "brand": str(p.get("brand") or "").strip(),
        "brand_id": to_number(p.get("brandId")),
        "category_name": str(category.get("name") or ""),
        "category_id": to_number(category.get("id")),
        "merchant_id": str(p.get("merchantId") or ""),
        "product_url": _clean_product_url(p.get("url")),
        "currency": str(price.get("currency") or data.get("currency") or "TL"),
        "price_try": current,
        "original_price_try": original,
        "discount_pct": discount,
        "rating": round(avg, 2) if avg is not None else None,
        "rating_count": to_number(rating.get("totalCount")),
        "ranking_badge": str(rank_badge.get("type") or ""),
        "ranking_badge_rank": to_number(rank_badge.get("title")),
        "free_cargo": bool(p.get("freeCargo")),
        "official_seller": bool(p.get("hasOfficialSellerBadge")),
        "promotions": " | ".join(str(x.get("name") or "") for x in (p.get("promotions") or []) if x.get("name")),
        "variant": str(p.get("variantValue") or ""),
        "attributes": "; ".join(f"{a.get('attributeName')}: {a.get('attributeValueName')}" for a in attrs),
        "sold_out": bool((p.get("tagStockBar") or {}).get("isSoldOut")),
        "ad_type": str(p.get("advertType") or ""),
        "image_url": str(p.get("image") or ""),
        "images_count": len(p.get("images") or []),
        "total_in_category": to_number(data.get("total")),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }
    row.update({c: None for c in _SOCIAL_COLS})
    row.update(_social(p.get("socialProof")))
    return row


async def _fetch_page(url: str, what: str):
    """GET one Trendyol page. Stops the run if the site sends us to the country picker."""
    resp = await _http().get(url, what)
    if resp is None:
        return None
    if "select-country" in resp.url:
        raise RunStopped("Trendyol answered with its country picker instead of the page — "
                         "the storefront cookies were not accepted; nothing more is tried")
    return resp


async def _collect_listing(slug: str, base_url: str, target: str, max_products: Optional[int],
                           rows: List[dict], info: Optional[dict] = None) -> bool:
    """Read the pages of one listing into `rows` (filled as it goes, so a stopped run keeps them).
    Returns False when a page could not be read — the listing is then not finished.
    `info` (optional) gets: total (what page 1 says), pages (pages read), missing (page 1 was a 404)."""
    page = 1
    while page <= MAX_PAGES_PER_TARGET:
        url = base_url + (f"?pi={page}" if page > 1 else "")
        resp = await _fetch_page(url, f"{slug} p{page}")
        if resp is None:
            return False
        if resp.status_code == 404:
            print(f"   ℹ️  {slug} p{page}: no such page — the listing ends here" if page > 1
                  else f"   ⚠️  {slug}: page not found (wrong category slug?)")
            if info is not None and page == 1:
                info["missing"] = True
            break
        if resp.status_code != 200:
            print(f"   ⚠️  {slug} p{page}: HTTP {resp.status_code}")
            return False
        data = parse_listing_page(resp.text)
        products = (data or {}).get("products") or []
        if data is None:
            print(f"   ⚠️  {slug} p{page}: no listing data on the page")
            _out.dump_debug(f"no_listing_{slug}_{page}", resp.text)
            return False
        if not products:
            print(f"   ℹ️  {slug} p{page}: no products — the listing ends here")
            break
        shown = to_number(data.get("pageIndex"))
        if shown is not None and shown != page:
            print(f"   ℹ️  {slug}: asked for page {page}, the site shows page {shown} — stopping")
            break
        if info is not None:
            if page == 1:
                info["total"] = int(to_number(data.get("total")) or 0)
            info["pages"] = page
        for p in products:
            if max_products and len(rows) >= max_products:
                break
            rows.append(_listing_row(target, len(rows) + 1, page, data, p))
        print(f"   📄 {slug} page {page}: {len(products)} item(s)  ({len(rows):,} so far, "
              f"site says {data.get('roughTotal') or data.get('total')})")
        if max_products and len(rows) >= max_products:
            break
        page += 1
    return True


async def _run_listing(targets: List[str], final_prefix: str, title: str, max_products: Optional[int],
                       resume: Optional[bool]) -> pd.DataFrame:
    resolved: List[Tuple[str, str]] = []
    for t in targets:
        r = _resolve_target(t)
        if r is None:
            print(f"   ⚠️  '{t}' is not a Trendyol category: use a preset ({', '.join(CATEGORY_PRESETS)}), "
                  f"a slug like cilt-bakimi-x-c85 or a trendyol.com URL.")
        elif r not in resolved:
            resolved.append(r)
    if not resolved:
        print(f"❌ {title}: no usable Trendyol targets.")
        return pd.DataFrame()

    prefix = _CHECKPOINT_FILES["listing"]
    use_resume = RESUME_FROM_BACKUP if resume is None else resume
    all_rows: List[dict] = _out.load_backup(prefix, use_resume)
    if use_resume:
        done = _out.read_done(prefix)
    else:
        done = set()
        _out.reset_done(prefix)
    todo = [(s, u) for s, u in resolved if s not in done]
    _http().reset_run()

    print(f"\n🛍️  Trendyol — {title}  ({len(todo)} to collect, {len(resolved) - len(todo)} already done)")
    try:
        for i, (slug, url) in enumerate(todo, 1):
            print(f"\n📂 [{i}/{len(todo)}] {slug}")
            rows: List[dict] = []
            complete = False
            try:
                complete = await _collect_listing(slug, url, slug, max_products, rows)
            finally:                    # keeps the rows even when the run stops inside this listing
                if complete:            # a full re-read replaces what a cut-short run had left
                    all_rows = [r for r in all_rows if r.get("target") != slug]
                all_rows.extend(rows)
            if complete:
                _out.mark_done(prefix, slug)
            else:
                print(f"   ⚠️  {slug} is not finished — it will be read again if you resume")
            _out.save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, f"after {slug}")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, "final")
    return _out.save_final(all_rows, final_prefix, LISTING_DEDUPE_COLS)


async def run_category_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Products of categories — presets ('kozmetik', 'cilt-bakimi'), slugs like 'cilt-bakimi-x-c85',
    or trendyol.com category URLs. Set max_products_per_target: a big category is thousands of pages."""
    return await _run_listing(targets, "trendyol_listing_category", "Category products",
                              max_products_per_target, resume)


async def run_brand_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Products of brand-in-category pages — slugs like 'the-ordinary-cilt-bakimi-x-b1234-c85' or their URLs
    (copy them from the site: brand name + category page). Search by brand name is not used (robots.txt)."""
    return await _run_listing(targets, "trendyol_listing_brand", "Brand products",
                              max_products_per_target, resume)


# ════════════════════════════════════════════════════════════════
# Whole site (sitemap-driven sweep)
# ════════════════════════════════════════════════════════════════
_LOC_RE = re.compile(r"<loc>\s*([^<\s]+)\s*</loc>")
_CATEGORY_URL_RE = re.compile(r"/([^/?#]+-x-c(\d+))/?$")
_COMBO_URL_RE = re.compile(r"/([^/?#]+-x-b(\d+)-c(\d+))/?$")
_TR_FOLD = str.maketrans({"ç": "c", "ğ": "g", "ı": "i", "İ": "i", "ö": "o", "ş": "s", "ü": "u",
                          "Ç": "c", "Ğ": "g", "Ö": "o", "Ş": "s", "Ü": "u"})


def _fold(text: str) -> str:
    return str(text or "").translate(_TR_FOLD).lower()


def parse_category_sitemap(xml: str) -> List[Tuple[str, int]]:
    """sitemap_categories.xml → [(slug like 'makyaj-x-c100', category id)] in file order, no repeats."""
    out, seen = [], set()
    for loc in _LOC_RE.findall(xml or ""):
        m = _CATEGORY_URL_RE.search(loc)
        if m and int(m.group(2)) not in seen:
            seen.add(int(m.group(2)))
            out.append((m.group(1), int(m.group(2))))
    return out


def parse_combo_sitemap(xml: str) -> List[Tuple[str, int, int]]:
    """sitemap_search_combinations*.xml → [(slug, brand id, category id)] for brand-in-category pages only
    (`<slug>-x-b<id>-c<id>`); the colour / gender / attribute variants (-r…, -g…, -a…-v…) are left out."""
    return [(m.group(1), int(m.group(2)), int(m.group(3)))
            for loc in _LOC_RE.findall(xml or "") for m in [_COMBO_URL_RE.search(loc)] if m]


def select_categories(categories: List[Tuple[str, int]], scope: Optional[List[str]]) -> List[Tuple[str, int]]:
    """The categories a scope names. scope items: ALL (or empty) = every category · BEAUTY = BEAUTY_KEYWORDS ·
    a preset / slug / URL / bare id (cilt-bakimi, makyaj-x-c100, 100) = that category · anything else = a
    keyword, matched at the start of a hyphen-separated word of the slug (sampuan, goz-makyaj). Sorted by
    category id, so the broad top-level categories come first."""
    tokens = [t.strip() for t in (scope or []) if t and t.strip()]
    if not tokens or any(t.upper() in ("ALL", "*") for t in tokens):
        return sorted(categories, key=lambda c: c[1])
    ids, words, beauty, explicit = set(), [], [], {}
    for t in tokens:
        if t.upper() == "BEAUTY":
            beauty.extend(BEAUTY_KEYWORDS)
            continue
        low = t.lower()
        resolved = _resolve_target(t)
        if low in CATEGORY_PRESETS or (resolved and _CATEGORY_URL_RE.search("/" + resolved[0])):
            slug = resolved[0] if resolved else CATEGORY_PRESETS[low]
            m = _CATEGORY_URL_RE.search("/" + slug)
            if m:
                explicit[int(m.group(2))] = m.group(1)
            continue
        if re.fullmatch(r"c?\d+", low):
            ids.add(int(low.lstrip("c")))
            continue
        words.append(_fold(t).strip().replace(" ", "-"))
    chosen = dict(explicit)
    for slug, cid in categories:
        s = "-" + _fold(slug)
        beauty_hit = any("-" + w in s for w in beauty) and not any("-" + x in s for x in BEAUTY_EXCLUDE)
        if cid in ids or beauty_hit or any("-" + w in s for w in words):
            chosen.setdefault(cid, slug)
    return sorted(((s, c) for c, s in chosen.items()), key=lambda c: c[1])


async def _get_text(url: str, what: str) -> Optional[str]:
    resp = await _http().get(url, what)
    if resp is None or resp.status_code != 200:
        print(f"   ⚠️  {what}: could not be read" + (f" (HTTP {resp.status_code})" if resp is not None else ""))
        return None
    return resp.text


async def list_site_categories(scope: Optional[List[str]] = None) -> List[Tuple[str, int]]:
    """(slug, category id) of every category a scope matches — one request (the category sitemap)."""
    _http().reset_run()
    xml = await _get_text(CATEGORY_SITEMAP_URL, "category sitemap")
    if not xml:
        return []
    categories = parse_category_sitemap(xml)
    print(f"   🗂️  the category sitemap lists {len(categories):,} categories")
    return select_categories(categories, scope)


async def _load_combos() -> Dict[int, List[Tuple[int, str]]]:
    """{category id: [(brand id, slug of the brand-in-category page)]} from the combinations sitemaps (6 files of
    ~16 MB). Kept in a CSV next to the checkpoints for COMBOS_MAX_AGE_DAYS."""
    path = Path(_out.temp_dir) / f"{_CHECKPOINT_FILES['combos']}.csv"
    triples: List[Tuple[str, int, int]] = []
    if path.exists() and time.time() - path.stat().st_mtime < COMBOS_MAX_AGE_DAYS * 86400:
        try:
            df = pd.read_csv(path, dtype={"slug": str})
            triples = list(zip(df["slug"], df["brand_id"].astype(int), df["category_id"].astype(int)))
            print(f"   🗂️  brand-in-category list from {path.name}: {len(triples):,} pages")
        except Exception as e:
            print(f"   ⚠️  could not read {path}: {e}")
            triples = []
    if not triples:
        index = await _get_text(SITEMAP_INDEX_URL, "sitemap index")
        files = sorted({loc for loc in _LOC_RE.findall(index or "")
                        if re.fullmatch(re.escape(SITE) + r"/sitemap_search_combinations\d*\.xml", loc)})
        print(f"   🗂️  downloading {len(files)} combination sitemap(s) (~16 MB each) …")
        complete = bool(files)
        for loc in files:
            xml = await _get_text(loc, loc.rsplit("/", 1)[-1])
            if xml is None:
                complete = False
                continue
            triples.extend(parse_combo_sitemap(xml))
        triples = list(dict.fromkeys(triples))
        if triples and complete:
            pd.DataFrame(triples, columns=["slug", "brand_id", "category_id"]).to_csv(path, index=False)
        print(f"   🗂️  {len(triples):,} brand-in-category pages known" + ("" if complete else " (list incomplete)"))
    combos: Dict[int, List[Tuple[int, str]]] = {}
    for slug, bid, cid in triples:
        combos.setdefault(int(cid), []).append((int(bid), str(slug)))
    return combos


def site_checkpoint_summary() -> Optional[dict]:
    """What an earlier whole-site run left: {'rows', 'products', 'listings_done', 'last_collected'}."""
    path = Path(_out.temp_dir) / f"{_CHECKPOINT_FILES['site']}.csv"
    if not path.exists():
        return None
    try:
        df = pd.read_csv(path, usecols=["product_id", "collected_at"], dtype=str)
    except Exception:
        return None
    if df.empty:
        return None
    done = {k for k in _out.read_done(_CHECKPOINT_FILES["site"]) if k.startswith("c")}
    return {"rows": len(df), "products": df["product_id"].nunique(), "listings_done": len(done),
            "last_collected": df["collected_at"].max()}


class _SiteCrawl:
    """One whole-site run. New products are appended to a CSV as each page set is read; a category (and each of its
    brand-in-category pages) is noted in a side file only once it is finished, so a stop at any moment is safe."""

    def __init__(self, resume: bool, split_by_brand: bool):
        self.prefix = _CHECKPOINT_FILES["site"]
        self.rows_path = Path(_out.temp_dir) / f"{self.prefix}.csv"
        self.cov_path = Path(_out.temp_dir) / f"{_CHECKPOINT_FILES['site_coverage']}.csv"
        self.split_by_brand = split_by_brand
        self.seen: set = set()
        self.units_run = 0
        self.combos: Optional[Dict[int, List[Tuple[int, str]]]] = None
        if resume:
            self.done = _out.read_done(self.prefix)
            self._load_seen()
        else:
            self.done = set()
            _out.reset_done(self.prefix)
            for p in (self.rows_path, self.cov_path):
                p.unlink(missing_ok=True)

    def _mark(self, key: str) -> None:
        _out.mark_done(self.prefix, key)
        self.done.add(key)

    def _load_seen(self) -> None:
        if not self.rows_path.exists():
            return
        try:
            self.seen = set(pd.read_csv(self.rows_path, usecols=["product_id"], dtype=str)["product_id"].dropna())
        except Exception as e:
            print(f"⚠️  Could not read the earlier rows {self.rows_path}: {e}")
            return
        print(f"🔁 Resuming: {len(self.seen):,} product(s) already collected, "
              f"{len([k for k in self.done if k.startswith('c')]):,} categor(ies) done")

    def add_rows(self, rows: List[dict], slug: str, cid: int) -> int:
        """Append the rows whose product is new; returns how many were new."""
        fresh = []
        for r in rows:
            pid = r.get("product_id")
            if pid and pid not in self.seen:
                self.seen.add(pid)
                r["site_category"], r["site_category_id"] = slug, cid
                fresh.append(r)
        if fresh:
            pd.DataFrame(fresh).to_csv(self.rows_path, mode="a", header=not self.rows_path.exists(),
                                       index=False, encoding="utf-8-sig")
        return len(fresh)

    def cover(self, unit: str, action: str, total=None, pages=None, rows: int = 0, note: str = "") -> None:
        row = {"collected_at": collected_at(), "listing": unit, "action": action, "site_total": total,
               "pages_read": pages, "new_products": rows, "note": note}
        pd.DataFrame([row]).to_csv(self.cov_path, mode="a", header=not self.cov_path.exists(),
                                   index=False, encoding="utf-8-sig")

    async def _read_listing(self, slug: str, cid: int, label: str) -> Tuple[bool, dict, int]:
        """Read one listing's pages and keep the new products. Returns (all pages read, info, new products)."""
        rows: List[dict] = []
        info: dict = {}
        complete, new = False, 0
        try:
            complete = await _collect_listing(slug, f"{SITE}/{slug}", slug, None, rows, info)
        finally:                                 # keeps the rows even when the run stops inside this listing
            new = self.add_rows(rows, label, cid)
        return complete, info, new

    async def process_category(self, slug: str, cid: int, i: int, n: int) -> None:
        key, base_key = f"c{cid}", f"base|c{cid}"
        if key in self.done:
            return
        if self.units_run >= SITE_MAX_UNITS:
            raise RunStopped(f"opened {SITE_MAX_UNITS:,} listings in one run — stopping (resume to continue)")
        self.units_run += 1
        print(f"\n📂 [{i}/{n}] {slug}  ({len(self.seen):,} products so far)")

        if base_key in self.done:                              # its pages were read before; only the total is needed
            text = await _get_text(f"{SITE}/{slug}", f"{slug} p1")
            data = parse_listing_page(text) if text else None
            if data is None:
                self.cover(slug, "failed", note="page 1 could not be read on resume")
                return
            total, pages, new = int(to_number(data.get("total")) or 0), None, 0
        else:
            complete, info, new = await self._read_listing(slug, cid, slug)
            if info.get("missing"):
                self.cover(slug, "not found", note="404")
                return
            total, pages = info.get("total") or 0, info.get("pages")
            if not complete:
                self.cover(slug, "partial", total, pages, new, "stopped before the last page — read again on resume")
                return
            self._mark(base_key)

        if total <= SITE_WINDOW_ITEMS:
            self._mark(key)
            self.cover(slug, "read", total, pages, new)
            print(f"   ✅ {slug}: {new:,} new product(s), {total:,} on the site")
            return

        # More than the 138 readable pages show: only the first ~5,000 (the site's own order) are in. Split by brand.
        if not self.split_by_brand:
            self._mark(key)
            self.cover(slug, "capped", total, pages, new, f"site counts {total:,}; only {SITE_WINDOW_ITEMS:,} are readable")
            return
        if self.combos is None:
            self.combos = await _load_combos()
        brands = self.combos.get(cid) or []
        todo = [(bid, bslug) for bid, bslug in brands if f"b{bid}c{cid}" not in self.done]
        print(f"   ✂️  the site counts {total:,} (only {SITE_WINDOW_ITEMS:,} readable) — {len(brands)} brand-in-category "
              f"page(s) known, {len(todo)} to read")
        added, failed, capped_units = new, 0, 0
        for j, (bid, bslug) in enumerate(todo, 1):
            if self.units_run >= SITE_MAX_UNITS:
                raise RunStopped(f"opened {SITE_MAX_UNITS:,} listings in one run — stopping (resume to continue)")
            self.units_run += 1
            complete, binfo, bnew = await self._read_listing(bslug, cid, slug)
            added += bnew
            if binfo.get("missing"):
                self.cover(bslug, "not found", note="404")
            elif not complete:
                failed += 1
                self.cover(bslug, "partial", binfo.get("total"), binfo.get("pages"), bnew, "read again on resume")
                continue
            elif (binfo.get("total") or 0) > SITE_WINDOW_ITEMS:
                capped_units += 1
                self.cover(bslug, "capped", binfo.get("total"), binfo.get("pages"), bnew,
                           f"site counts {binfo.get('total'):,} — only {SITE_WINDOW_ITEMS:,} readable")
            self._mark(f"b{bid}c{cid}")
            if j % 25 == 0:
                print(f"   …{j}/{len(todo)} brand pages of {slug}, {len(self.seen):,} products so far")
        note = f"{len(brands)} brand-in-category page(s); {capped_units} still capped; {failed} failed"
        if not brands:
            note = "no brand-in-category pages known for this category — only the first readable pages were taken"
        action = "split by brand" if brands else "capped"
        if not failed:
            self._mark(key)
        self.cover(slug, action if not failed else "partial", total, pages, added, note)
        print(f"   ✅ {slug}: {added:,} new product(s) — {note}")

    async def check_scope(self, categories: List[Tuple[str, int]]) -> None:
        for i, (slug, cid) in enumerate(categories, 1):
            await self.process_category(slug, cid, i, len(categories))

    def finish(self) -> pd.DataFrame:
        if not self.rows_path.exists():
            print("   ⚠️  No data to save: trendyol_site")
            return pd.DataFrame()
        df = pd.read_csv(self.rows_path, dtype={c: str for c in ("product_id", "merchant_id", "barcode")})
        if df.empty:
            print("   ⚠️  No data to save: trendyol_site")
            return pd.DataFrame()
        df = df.drop_duplicates(subset=["product_id"]).reset_index(drop=True)
        stamp = make_timestamp()
        csv_path = Path(_out.output_dir) / f"trendyol_site_{stamp}.csv"
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        xlsx_paths = write_xlsx_parts(df, _out.output_dir, f"trendyol_site_{stamp}", SITE_XLSX_ROWS, "trendyol")

        cov_path, outcomes = None, ""
        if self.cov_path.exists():
            cov = pd.read_csv(self.cov_path)
            cov["note"] = cov["note"].fillna("")
            cov = cov.drop_duplicates(subset=["listing"], keep="last")          # a resumed run re-visits listings
            outcomes = ", ".join(f"{k}: {v:,}" for k, v in cov["action"].value_counts().to_dict().items())
            cov_path = Path(_out.output_dir) / f"trendyol_site_coverage_{stamp}.xlsx"
            sanitize_for_excel(cov).to_excel(cov_path, index=False)
            problems = cov[cov["action"].isin(["capped", "partial", "failed", "not found"])]
            if len(problems):
                print(f"\n⚠️  {len(problems):,} listing(s) are not complete (see the coverage file):")
                for _, r in problems.head(15).iterrows():
                    print(f"   • {r['listing']}: {r['action']} — {r['note']}")
                if len(problems) > 15:
                    print(f"   … and {len(problems) - 15:,} more")

        print("\n" + "=" * 60)
        print("✅ WHOLE-SITE FILE SAVED : trendyol_site")
        print(f"📊 Distinct products    : {len(df):,}")
        print(f"💾 CSV (everything)     : {csv_path}")
        print(f"💾 XLSX                 : {len(xlsx_paths)} part(s) of ≤ {SITE_XLSX_ROWS:,} rows in {_out.output_dir}")
        if cov_path:
            print(f"🧭 Coverage             : {cov_path}")
            print(f"   listings by outcome  : {outcomes}")
        print("=" * 60)
        return df


async def run_whole_site(
    scope: Optional[List[str]] = None,
    split_by_brand: bool = True,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """A sweep over many Trendyol categories, driven by the site's own sitemaps.

    scope          : what to cover — ["BEAUTY"] (BEAUTY_KEYWORDS matched on category slugs; the default),
                     ["ALL"] (every one of the ~3,700 categories), or slugs / ids / URLs / keywords
                     ("sampuan", "makyaj-x-c100", 100). One request lists the matches.
    split_by_brand : a category showing more than 4,968 products is also read as its brand-in-category pages
                     (from the combinations sitemaps, ~100 MB downloaded once, kept for a week)
    resume         : True = continue an earlier run (finished categories / brand pages are skipped)

    Honest size: this is NOT the whole catalogue (tens of millions of products; the site lets a listing be read
    only to its 138th page). Each category yields up to ~5,000 products, a big one more through its brand pages;
    the coverage file names every listing that stayed capped. Pages are 36 products, ~0.3 MB, 3–6 s apart:
    a beauty sweep is many hours, ALL is weeks. Stop any time and resume. Trendyol's terms are reported to
    forbid automated extraction without written consent — not read; check before using the data.
    """
    use_resume = RESUME_FROM_BACKUP if resume is None else resume
    categories = await list_site_categories(scope or ["BEAUTY"])
    if not categories:
        print("❌ Whole site: no categories matched the scope (or the category sitemap could not be read).")
        return pd.DataFrame()
    stamp = make_timestamp()
    list_path = Path(_out.output_dir) / f"trendyol_site_categories_{stamp}.csv"
    pd.DataFrame(categories, columns=["slug", "category_id"]).to_csv(list_path, index=False, encoding="utf-8-sig")
    crawl = _SiteCrawl(use_resume, split_by_brand)

    print(f"\n🌐 Trendyol — SWEEP of {len(categories):,} categor(ies) (list saved: {list_path})")
    print(f"   Brand split for big categories: {'yes' if split_by_brand else 'no'}.  Each finished category is saved —")
    print("   press Ctrl+C or close the window at any time and continue later with 'resume'.")
    try:
        await crawl.check_scope(categories)
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
        print("   Everything read so far is saved — run again and answer 'continue' to carry on from here.")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")
        print("   Everything read so far is saved — run again and answer 'continue' to carry on from here.")
    return crawl.finish()


# ════════════════════════════════════════════════════════════════
# Product page (detail + sample reviews)
# ════════════════════════════════════════════════════════════════
def parse_product_page(html: str, url: str) -> Optional[dict]:
    """Product page HTML → {'detail': row, 'reviews': [rows]}; None when the page has no product."""
    ld = extract_ld_json(html)
    product = next((o for o in ld if o.get("@type") == "Product"), None)
    if not product:
        return None
    page = next((o for o in ld if o.get("@type") == "WebPage"), None)
    crumbs = (page or {}).get("breadcrumb") or next((o for o in ld if o.get("@type") == "BreadcrumbList"), {})
    crumb_names = [str((e.get("item") or {}).get("name") or e.get("name") or "")
                   for e in (crumbs or {}).get("itemListElement", [])]
    crumb_names = [n for n in crumb_names if n and n != "Trendyol"]

    pid = _product_id(url) or str(product.get("sku") or "")
    props = json_after(html, _PDP_KEY) or {}
    proofs = (((props.get("socialProof") or {}).get("data") or {}).get("socialProofs") or {})
    entries = proofs.get(pid) or next(iter(proofs.values()), [])
    layer = json_after(html, _DATALAYER_KEY) or {}

    offers = product.get("offers") or {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    rating = product.get("aggregateRating") or {}
    brand = product.get("brand")
    brand = brand.get("name") if isinstance(brand, dict) else brand
    images = (product.get("image") or {})
    images = images.get("contentUrl") if isinstance(images, dict) else images
    images = [images] if isinstance(images, str) else (images or [])
    attrs = [f"{a.get('name')}: {a.get('unitText')}" for a in (product.get("additionalProperty") or [])
             if isinstance(a, dict) and a.get("name")]
    audience = product.get("audience") or {}
    tree = str(layer.get("product_cat_tree") or "")

    detail = {
        "platform": "Trendyol",
        "country": "Türkiye",
        "product_id": pid,
        "product_url": url,
        "product_name": str(layer.get("product_pname") or product.get("name") or "").strip(),
        "brand": str(brand or layer.get("product_brand") or "").strip(),
        "merchant": str(layer.get("product_merchant") or ""),
        "merchant_id": str(layer.get("product_merchantid") or ""),
        "barcode": str(layer.get("product_sku") or ""),
        "currency": str(offers.get("priceCurrency") or ""),
        "price_try": to_number(offers.get("price")),
        "original_price_try": to_number(layer.get("product_original_price")),
        "availability": str(offers.get("availability") or "").rsplit("/", 1)[-1],
        "rating": to_number(rating.get("ratingValue")),
        "rating_count": to_number(rating.get("ratingCount")),
        "review_count": to_number(rating.get("reviewCount")),
        "category_path": " > ".join(tree.split("/")) if tree else " > ".join(crumb_names),
        "breadcrumb": " > ".join(crumb_names),
        "gender": str(audience.get("suggestedGender") or ""),
        "color_or_size": str(product.get("color") or ""),
        "attributes": "; ".join(attrs),
        "images": " | ".join(images),
        "reviews_on_page": len(product.get("review") or []),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }
    detail.update({c: None for c in _SOCIAL_COLS})
    detail.update(_social(entries))

    reviews = []
    for n, r in enumerate(product.get("review") or [], 1):
        rr = r.get("reviewRating") or {}
        author = r.get("author")
        reviews.append({
            "platform": "Trendyol",
            "product_id": pid,
            "product_name": detail["product_name"],
            "product_url": url,
            "review_no": n,
            "reviewer": (author.get("name") if isinstance(author, dict) else author) or "",
            "rating": to_number(rr.get("ratingValue")),
            "review_date": str(r.get("datePublished") or ""),
            "comment": str(r.get("reviewBody") or "").strip(),
            "scraped_date": scraped_date(),
            "collected_at": collected_at(),
        })
    return {"detail": detail, "reviews": reviews}


def _targets_from_input(product_urls: Optional[List[str]], df_product: Optional[pd.DataFrame]) -> Dict[str, dict]:
    """{clean product URL: its input row (or {})} from URLs and/or a DataFrame with a product_url column."""
    targets: Dict[str, dict] = {}
    if df_product is not None and not df_product.empty and "product_url" in df_product.columns:
        for row in df_product.to_dict(orient="records"):
            u = _clean_product_url(row.get("product_url"))
            if _product_id(u):
                targets.setdefault(u, row)
    for value in product_urls or []:
        u = _clean_product_url(value)
        if _product_id(u):
            targets.setdefault(u, {})
    return targets


async def _run_pages(targets: Dict[str, dict], kind: str, label: str, final_prefix: str, dedupe: List[str],
                     resume: Optional[bool], max_reviews: Optional[int] = None) -> pd.DataFrame:
    prefix = _CHECKPOINT_FILES[kind]
    all_rows: List[dict] = _out.load_backup(prefix, RESUME_FROM_BACKUP if resume is None else resume)
    done = {r.get("product_url") for r in all_rows}
    todo = [u for u in targets if u not in done]
    _http().reset_run()
    minutes = len(todo) * sum(REQUEST_DELAY) / 2 / 60

    print(f"\n{label}  ({len(todo):,} to fetch, {len(targets) - len(todo):,} already done, ~{minutes:.0f} min)")
    try:
        for i, url in enumerate(todo, 1):
            resp = await _fetch_page(url, f"product {i}")
            parsed = None
            if resp is not None and resp.status_code == 200:
                parsed = parse_product_page(resp.text, url)
                if parsed is None:
                    print(f"   ⚠️  [{i}/{len(todo)}] no product data on the page")
                    _out.dump_debug(f"no_product_{i}", resp.text)
            elif resp is not None:
                print(f"   ⚠️  [{i}/{len(todo)}] HTTP {resp.status_code}")
            if parsed:
                d = parsed["detail"]
                if kind == "detail":
                    all_rows.append(d)
                    print(f"   ✅ [{i}/{len(todo)}] {d['product_name'][:55]}  {d['price_try']} TL  "
                          f"rating {d['rating']} ({d['rating_count']})  orders3d {d['order_count_3d_text'] or '-'}")
                else:
                    revs = parsed["reviews"][:max_reviews] if max_reviews else parsed["reviews"]
                    all_rows.extend(revs)
                    print(f"   ✅ [{i}/{len(todo)}] {d['product_id']} {d['product_name'][:50]}  →  {len(revs)} review(s)")
            if i % CHECKPOINT_EVERY == 0:
                _out.save_checkpoint(all_rows, prefix, dedupe, "auto")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(all_rows, prefix, dedupe, "final")
    return _out.save_final(all_rows, final_prefix, dedupe)


async def run_product_detail(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Per product: brand, seller, barcode, price, rating + review count, rounded sales proxies
    (orders in the last 3 days, baskets, favourites, page views), category path, attributes.

    product_urls / df_product : either or both (df needs a 'product_url' column; URLs must contain -p-<id>)
    resume                    : True = start from the checkpoint and skip products in it
    """
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_detail: no Trendyol product URLs (…-p-<id>) provided.")
        return pd.DataFrame()
    return await _run_pages(targets, "detail", "📝 Trendyol — Product Detail", "trendyol_detail",
                            DETAIL_DEDUPE_COLS, resume)


async def run_product_reviews(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    max_reviews_per_product: Optional[int] = None,
    resume: Optional[bool] = None,
    only_rated: bool = True,
) -> pd.DataFrame:
    """The first reviews a product page carries (up to 20, Turkish text). With only_rated=True, products
    whose input row shows a rating_count / review_count of 0 are skipped without a call."""
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_reviews: no Trendyol product URLs (…-p-<id>) provided.")
        return pd.DataFrame()
    if only_rated:
        def unrated(row: dict) -> bool:
            for col in ("review_count", "rating_count"):
                if col in row and row[col] is not None and not pd.isna(row[col]):
                    return not (to_number(row[col]) or 0)
            return False
        skip = [u for u, row in targets.items() if unrated(row)]
        if skip:
            print(f"   ℹ️  {len(skip):,} product(s) show no ratings — skipped ({len(targets) - len(skip):,} left).")
            targets = {u: r for u, r in targets.items() if u not in skip}
    return await _run_pages(targets, "review", "💬 Trendyol — Reviews (≤ 20 per product)", "trendyol_review",
                            REVIEW_DEDUPE_COLS, resume, max_reviews_per_product)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="Trendyol (trendyol.com) scraper — categories and brand pages, no search")
    parser.add_argument("--categories", default="",
                        help=f"presets ({', '.join(CATEGORY_PRESETS)}), slugs or URLs, comma separated")
    parser.add_argument("--brands", default="", help="brand-category slugs / URLs, comma separated")
    parser.add_argument("--max", type=int, default=0, help="max products per target (0 = until the listing ends)")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the first N listed products (-1 = all)")
    parser.add_argument("--reviews", action="store_true", help="also save the reviews on those product pages")
    parser.add_argument("--site", action="store_true",
                        help="sweep many categories chosen by --scope (default BEAUTY) — hours to weeks, resumable")
    parser.add_argument("--scope", default="BEAUTY",
                        help="with --site / --list-categories: BEAUTY, ALL, or slugs / ids / keywords, comma separated")
    parser.add_argument("--list-categories", action="store_true",
                        help="only list the categories --scope matches (one request) and exit")
    parser.add_argument("--no-brand-split", action="store_true",
                        help="with --site: do not read big categories as brand-in-category pages")
    parser.add_argument("--resume", action="store_true", help="with --site: continue the earlier sweep")
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
        if args.list_categories or args.site:
            if args.list_categories:
                found = await list_site_categories(split(args.scope))
                for slug, cid in found:
                    print(f"{cid}\t{slug}")
                print(f"{len(found):,} categor(ies)")
            else:
                await run_whole_site(split(args.scope), split_by_brand=not args.no_brand_split, resume=args.resume)
            return
        frames = []
        limit = args.max or None
        if args.categories:
            frames.append(await run_category_products(split(args.categories), limit))
        if args.brands:
            frames.append(await run_brand_products(split(args.brands), limit))
        frames = [f for f in frames if f is not None and not f.empty]
        if args.detail and frames:
            subset = pd.concat(frames, ignore_index=True).drop_duplicates("product_url")
            if args.detail > 0:
                subset = subset.head(args.detail)
            await run_product_detail(df_product=subset)
            if args.reviews:
                await run_product_reviews(df_product=subset)
        if not (args.categories or args.brands):
            parser.print_help()
            print("\nSweep:  python -m scrapers.cloak_trendyol --list-categories --scope BEAUTY   (then)   --site --scope BEAUTY")

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
