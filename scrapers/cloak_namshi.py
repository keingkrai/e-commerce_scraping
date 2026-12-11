"""
cloak_namshi.py
────────────────────────────────────────────────────────────────
Namshi (www.namshi.com — GCC fashion + beauty retailer, owned by noon) scraper:
category / brand listings and product details. No login, no browser window:
plain `requests` (see _plain_common.py — robots.txt is read first and obeyed).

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
  • One listing is capped at 500 products (9 pages). To go deeper the scraper
    follows the page's own sub-category carousel (expand=True) and keeps the
    deepest category for each product.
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

Test status (2026-12-09): the parsers are tested offline against pages rebuilt from what was
captured in a browser that day. A live plain-HTTP run could NOT be completed from the developer's
PC — Namshi accepted the connection but never answered an HTTP request from Python or curl (even
robots.txt timed out), while a normal browser worked. With robots.txt unreadable this module
fetches nothing and stops ("can't read … robots.txt"). If that happens on your network too, try
again later; nothing here works around it. Please run it once on your PC and report what you see.

Not done on purpose:
  • Keyword search (robots.txt), reviews (only the rating summary is on the page),
    stock (the page shows a cap `maxQty`, not real stock — kept as max_qty).
  • Nothing tries to get around a block: on 403 / 429 / a challenge the run waits,
    retries, and stops (saving what it has) if blocks repeat.

Public entry-points:
  run_category_products(targets)          →  pd.DataFrame  listing rows ("women-beauty-skincare", URLs)
  run_brand_products(targets)             →  pd.DataFrame  listing rows ("skin1004", "men-beauty/clinique", URLs)
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  fetch_subcategories(target)             →  list of (code, name) the page offers
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail")
"""

import asyncio
import json
import re
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd

from scrapers._plain_common import (
    Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, json_after,
    next_flight_text, scraped_date, to_number, where,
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
MAX_PAGES_PER_TARGET = 9          # 500 products max per listing ≈ 9 pages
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
}

_out = Outputs("namshi", text_cols=["product_sku", "variant_sku"])
_client: Optional[PlainClient] = None

_SKU_RE = re.compile(r"/([A-Za-z0-9]{8,})/p/?$")
_TITLE_TAIL_RE = re.compile(r"\s*\|\s*Best Price.*$", re.I)


def _http() -> PlainClient:
    global _client
    if _client is None:
        _client = PlainClient(_out, delay=REQUEST_DELAY)
    return _client


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' checkpoint holds, so a caller can offer to resume."""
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


def parse_listing_page(html: str) -> dict:
    """Listing HTML → {'products': [productBox dicts], 'meta': searchMeta, 'subcategories': [(code, name)],
    'category_name': str, 'breadcrumb': [names]}."""
    flight = next_flight_text(html)
    products = _product_boxes(flight)
    meta = json_after(flight, '"searchMeta":') or {}
    pills = json_after(flight, '"pills":') or {}
    subs = [(c.get("code"), c.get("name")) for c in (pills.get("categoryCarousel") or [])
            if isinstance(c, dict) and c.get("code")]
    ld = extract_ld_json(html)
    return {
        "products": products,
        "meta": meta,
        "subcategories": subs,
        "category_name": str(pills.get("category") or ""),
        "breadcrumb": _breadcrumb_names(ld),
    }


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
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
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

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
