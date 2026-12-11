"""
cloak_trendyol.py
────────────────────────────────────────────────────────────────
Trendyol (www.trendyol.com, Türkiye — also sells cosmetics at scale: category
"Kozmetik & Kişisel Bakım" lists 378,000+ items) scraper: category / brand-category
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
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  run_product_reviews(product_urls | df)  →  pd.DataFrame  review rows (≤ 20 per product)
  parse_count_text(text)                  →  int | None    "3000+" / "5B+" / "105,1B" / "1M" → number
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "review")
"""

import asyncio
import re
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd

from scrapers._plain_common import (
    Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, json_after,
    scraped_date, to_number, where,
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
}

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
    """What the 'listing' / 'detail' / 'review' checkpoint holds, so a caller can offer to resume."""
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
                           rows: List[dict]) -> bool:
    """Read the pages of one listing into `rows` (filled as it goes, so a stopped run keeps them).
    Returns False when a page could not be read — the listing is then not finished."""
    page = 1
    while page <= MAX_PAGES_PER_TARGET:
        url = base_url + (f"?pi={page}" if page > 1 else "")
        resp = await _fetch_page(url, f"{slug} p{page}")
        if resp is None:
            return False
        if resp.status_code == 404:
            print(f"   ℹ️  {slug} p{page}: no such page — the listing ends here" if page > 1
                  else f"   ⚠️  {slug}: page not found (wrong category slug?)")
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
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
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

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
