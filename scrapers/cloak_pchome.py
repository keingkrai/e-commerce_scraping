"""
cloak_pchome.py
────────────────────────────────────────────────────────────────
PChome 24h (24h.pchome.com.tw, Taiwan) scraper — keyword / brand listings,
product details and the sample reviews. No login, no browser window: plain
`requests` (see _plain_common.py — robots.txt is read first and obeyed).

Confirmed on the live site (survey 2026-12-09, parser written 2026-12-09):
  • Search is a public JSON API that answers a bare GET:
      https://ecshweb.pchome.com.tw/search/v3.3/all/results?q=<kw>&page=<n>&sort=<sort>
    20 products per page, `totalRows` / `totalPage` in the answer, and at most
    100 pages (2,000 products) per query. robots.txt of that host allows it.
  • A listing row has: Id, name, describe, price, originPrice, cateId, pictures.
    `brand` is empty there, and there is NO sold count anywhere on the site.
  • Product page https://24h.pchome.com.tw/prod/<Id> is server-rendered:
      - schema.org JSON-LD Product  → name, brand, price, rating, review count,
        the 10 newest reviews; BreadcrumbList → category path
      - the page's streamed payload carries `prodDetail` → market price (市價),
        site price, stock Qty, brand list, tagline, category ids.

Prices (all TWD) — the three places show different numbers for the same product:
  • listing `price_twd`        = the search API's price (網路價).
  • detail  `price_twd`        = the headline price on the product page (lowest, e.g. after
                                 the site's own discount); `site_price_twd` = the same 網路價
                                 as the listing; `market_price_twd` = the crossed-out 市價.

Not done on purpose:
  • Reviews beyond the 10 in the page's JSON-LD. The rest load from
    ecapi.pchome.com.tw, whose robots.txt says `Disallow: /` — so it is not called.
  • Category listing by id: the `cateid` parameter was not confirmed, so the
    listing modes are keyword and brand (a brand = a keyword search, flagged with
    `title_mentions_target` because the search matches full text).
  • Nothing tries to get around a block: on 403 / 429 / a challenge the run waits,
    retries, and stops (saving what it has) if blocks repeat.

Public entry-points:
  run_search_keyword(keywords)            →  pd.DataFrame  listing rows
  run_brand_products(brands)              →  pd.DataFrame  listing rows (brand-name search)
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  run_product_reviews(product_urls | df)  →  pd.DataFrame  review rows (≤ 10 per product)
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "review")
"""

import asyncio
import re
from typing import Dict, List, Optional

import pandas as pd

from scrapers._plain_common import (
    Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, json_after,
    next_flight_text, scraped_date, to_number, where,
)

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════
SITE       = "https://24h.pchome.com.tw"
SEARCH_API = "https://ecshweb.pchome.com.tw/search/v3.3/all/results"
IMG_BASE   = "https://img.pchome.com.tw/cs"

PAGE_SIZE = 20             # fixed by the API
MAX_PAGES = 100            # the API stops there (2,000 products per query)
DEFAULT_MAX_PRODUCTS_PER_TARGET = None   # None = as many as the API gives
DEFAULT_MAX_REVIEWS_PER_PRODUCT = None   # None = every review the page carries (≤ 10)

# key → (API `sort` value, label). best_seller / relevance / price_asc / price_desc were
# checked live on 2026-12-09 (the order of the returned items changes as expected);
# "new" is the value PChome's own sort menu sends but was NOT checked.
SORTS = {
    "best_seller": ("sale/dc", "銷量高到低 (best sellers first)"),
    "relevance":   ("rnk/dc",  "相關度 (relevance)"),
    "price_asc":   ("prc/ac",  "價格低到高"),
    "price_desc":  ("prc/dc",  "價格高到低"),
    "new":         ("new/dc",  "新上市 (newest first)"),
}
DEFAULT_SORT = "best_seller"

REQUEST_DELAY = (1.5, 3.0)     # seconds between calls to the same host
CHECKPOINT_EVERY = 25          # products between detail / review checkpoints

RESUME_FROM_BACKUP = False

LISTING_DEDUPE_COLS = ["target", "product_id"]
DETAIL_DEDUPE_COLS  = ["product_url"]
REVIEW_DEDUPE_COLS  = ["product_id", "reviewer", "review_date", "comment"]

_CHECKPOINT_FILES = {
    "listing": "temp_pchome_listing",
    "detail":  "temp_pchome_detail",
    "review":  "temp_pchome_review",
}

_out = Outputs("pchome", text_cols=["product_id"])
_client: Optional[PlainClient] = None

_ID_RE = re.compile(r"[A-Z0-9]{4,}-[A-Z0-9]{6,}(?:-[A-Z0-9]+)?", re.I)


def _http() -> PlainClient:
    global _client
    if _client is None:
        _client = PlainClient(_out, headers={"Accept-Language": "zh-TW,zh;q=0.9,en;q=0.5"},
                              delay=REQUEST_DELAY)
    return _client


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' / 'review' checkpoint holds, so a caller can offer to resume."""
    return _out.checkpoint_summary(_CHECKPOINT_FILES[kind])


# ════════════════════════════════════════════════════════════════
# Helpers
# ════════════════════════════════════════════════════════════════
def product_url(product_id: str) -> str:
    return f"{SITE}/prod/{product_id}"


def _product_id(value) -> Optional[str]:
    """'https://24h.pchome.com.tw/prod/DDAD2P-A900HIKQQ?fq=…' or 'DDAD2P-A900HIKQQ' → the id."""
    text = str(value or "").strip()
    m = re.search(r"/prod/([A-Za-z0-9\-]+)", text)
    if m:
        return m.group(1).upper()
    return text.upper() if _ID_RE.fullmatch(text) else None


def _norm(text) -> str:
    return re.sub(r"[^0-9a-z一-鿿]+", "", str(text or "").lower())


def _clean_desc(text) -> str:
    # The API double-escapes line breaks: the text contains a literal backslash-r-backslash-n.
    return re.sub(r"(?:\\r)?\\n", "\n", str(text or "")).replace("\r", "").strip()


def _image(path) -> str:
    path = str(path or "")
    if not path:
        return ""
    return path if path.startswith("http") else IMG_BASE + path


def _listing_row(target: str, sort_key: str, rank: int, page: int, total_rows, p: dict) -> dict:
    pid = str(p.get("Id") or "")
    price, original = to_number(p.get("price")), to_number(p.get("originPrice"))
    discount = round((1 - price / original) * 100, 1) if price and original and original > price else 0
    name = str(p.get("name") or "").strip()
    return {
        "platform": "PChome 24h",
        "country": "Taiwan",
        "target": target,
        "sort": sort_key,
        "rank": rank,
        "page": page,
        "product_id": pid,
        "product_name": name,
        "product_url": product_url(pid),
        "brand": str(p.get("brand") or "").strip(),
        "price_twd": price,
        "original_price_twd": original,
        "discount_pct": discount,
        "category_id": str(p.get("cateId") or ""),
        "is_pchome_sold": bool(p.get("isPChome")),
        "title_mentions_target": bool(_norm(target) and _norm(target) in _norm(name + " " + str(p.get("describe") or ""))),
        "description": _clean_desc(p.get("describe")),
        "image_url": _image(p.get("picB") or p.get("picS")),
        "search_total_rows": total_rows,
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }


# ════════════════════════════════════════════════════════════════
# Listing (search API)
# ════════════════════════════════════════════════════════════════
async def _collect_search(keyword: str, sort_key: str, max_products: Optional[int], rows: List[dict]) -> bool:
    """Read the search pages of `keyword` into `rows` (filled as it goes, so a stopped run keeps them).
    Returns False when a page could not be read — the keyword is then not finished."""
    api_sort = SORTS[sort_key][0]
    page = 1
    while True:
        resp = await _http().get(SEARCH_API, f"search '{keyword}' p{page}",
                                 params={"q": keyword, "page": page, "sort": api_sort})
        if resp is None or resp.status_code != 200:
            if resp is not None:
                print(f"   ⚠️  search '{keyword}' p{page}: HTTP {resp.status_code}")
            return False
        try:
            data = resp.json()
        except ValueError:
            print(f"   ⚠️  search '{keyword}' p{page}: answer is not JSON")
            _out.dump_debug(f"not_json_search_{keyword}_{page}", resp.text)
            return False
        prods = data.get("prods") or []
        total_rows, total_pages = data.get("totalRows"), int(data.get("totalPage") or 0)
        for p in prods:
            if max_products and len(rows) >= max_products:
                break
            rows.append(_listing_row(keyword, sort_key, len(rows) + 1, page, total_rows, p))
        print(f"   📄 '{keyword}' page {page}/{min(total_pages, MAX_PAGES) or '?'}: "
              f"{len(prods)} item(s)  ({len(rows):,} so far, site says {total_rows:,} match)"
              if isinstance(total_rows, int) else f"   📄 '{keyword}' page {page}: {len(prods)} item(s)")
        if not prods or page >= min(total_pages, MAX_PAGES) or (max_products and len(rows) >= max_products):
            return True
        page += 1


async def _run_listing(targets: List[str], final_prefix: str, title: str, sort_key: str,
                       max_products: Optional[int], resume: Optional[bool]) -> pd.DataFrame:
    targets = [t.strip() for t in targets if t and t.strip()]
    targets = list(dict.fromkeys(targets))
    if not targets:
        print(f"❌ {title}: nothing to search.")
        return pd.DataFrame()
    if sort_key not in SORTS:
        print(f"⚠️  Unknown sort '{sort_key}' — using {DEFAULT_SORT}.")
        sort_key = DEFAULT_SORT

    prefix = _CHECKPOINT_FILES["listing"]
    use_resume = RESUME_FROM_BACKUP if resume is None else resume
    all_rows: List[dict] = _out.load_backup(prefix, use_resume)
    if use_resume:
        done = _out.read_done(prefix)
    else:
        done = set()
        _out.reset_done(prefix)
    todo = [t for t in targets if t not in done]
    _http().reset_run()

    print(f"\n🛍️  PChome 24h — {title}  ({len(todo)} to search, {len(targets) - len(todo)} already done; "
          f"sort: {SORTS[sort_key][1]})")
    try:
        for i, target in enumerate(todo, 1):
            print(f"\n🔎 [{i}/{len(todo)}] {target}")
            rows: List[dict] = []
            complete = False
            try:
                complete = await _collect_search(target, sort_key, max_products, rows)
            finally:                    # keeps the rows even when the run stops inside this target
                if complete:            # a full re-read replaces what a cut-short run had left
                    all_rows = [r for r in all_rows if r.get("target") != target]
                all_rows.extend(rows)
            if complete:
                _out.mark_done(prefix, target)
            else:
                print(f"   ⚠️  '{target}' is not finished — it will be read again if you resume")
            _out.save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, f"after {target}")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(all_rows, prefix, LISTING_DEDUPE_COLS, "final")
    return _out.save_final(all_rows, final_prefix, LISTING_DEDUPE_COLS)


async def run_search_keyword(
    keywords: List[str],
    max_products_per_keyword: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    sort: str = DEFAULT_SORT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Search PChome by keyword (Chinese works best, e.g. 精華液 / 防曬 / 面膜)."""
    return await _run_listing(keywords, "pchome_listing_keyword", "Keyword search", sort,
                              max_products_per_keyword, resume)


async def run_brand_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    sort: str = DEFAULT_SORT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Search PChome for brand names. The search matches full text, so check the
    `title_mentions_target` column to keep rows that really carry the brand."""
    return await _run_listing(targets, "pchome_listing_brand", "Brand search", sort,
                              max_products_per_target, resume)


# ════════════════════════════════════════════════════════════════
# Product page (detail + sample reviews)
# ════════════════════════════════════════════════════════════════
def _parse_product_page(html: str, pid: str) -> Optional[dict]:
    """Product page HTML → {'detail': row, 'reviews': [rows]}; None when the page has no product."""
    ld = extract_ld_json(html)
    product = next((o for o in ld if o.get("@type") == "Product"), None)
    crumbs = next((o for o in ld if o.get("@type") == "BreadcrumbList"), None)
    if not product:
        return None

    flight = next_flight_text(html)
    pd_obj = json_after(flight, '"prodDetail":') or {}
    price_obj = pd_obj.get("Price") or {}

    offers = product.get("offers") or {}
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    rating = product.get("aggregateRating") or {}
    brand = product.get("brand")
    brand_name = brand.get("name") if isinstance(brand, dict) else (brand or "")

    path_names = [str(e.get("name") or "") for e in (crumbs or {}).get("itemListElement", [])]
    path_names = [n for n in path_names if n and n != "線上購物"]
    category_path = " > ".join(dict.fromkeys(path_names))        # the site repeats a level

    url = product_url(pid)
    name = str(product.get("name") or "").strip()
    detail = {
        "platform": "PChome 24h",
        "country": "Taiwan",
        "product_id": pid,
        "product_url": url,
        "product_name": name,
        "nickname": str(pd_obj.get("Nick") or "").strip(),
        "brand": str(brand_name or "").strip(),
        "brand_list": " / ".join(pd_obj.get("BrandList") or []),
        "tagline": str(pd_obj.get("Tagline") or "").strip(),
        "price_twd": to_number(offers.get("price")),
        "site_price_twd": to_number(price_obj.get("P")),
        "market_price_twd": to_number(price_obj.get("M")),
        "availability": str(offers.get("availability") or "").rsplit("/", 1)[-1],
        "stock_qty": to_number(pd_obj.get("Qty")),
        "rating": to_number(rating.get("ratingValue")),
        "review_count": to_number(rating.get("reviewCount")),
        "category_path": category_path,
        "category_ids": " | ".join(pd_obj.get("CategoryIds") or []),
        "store_id": str(pd_obj.get("Store") or ""),
        "description": str(product.get("description") or "").strip(),
        "images": " | ".join(product.get("image") or []) if isinstance(product.get("image"), list)
                  else str(product.get("image") or ""),
        "reviews_on_page": len(product.get("review") or []),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }

    reviews = []
    for n, r in enumerate(product.get("review") or [], 1):
        rr = r.get("reviewRating") or {}
        author = r.get("author")
        reviews.append({
            "platform": "PChome 24h",
            "product_id": pid,
            "product_name": name,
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


async def _fetch_product(pid: str) -> Optional[dict]:
    resp = await _http().get(product_url(pid), f"product {pid}")
    if resp is None:
        return None
    if resp.status_code == 404:
        print(f"   ⚠️  {pid}: page not found (removed?)")
        return None
    if resp.status_code != 200:
        print(f"   ⚠️  {pid}: HTTP {resp.status_code}")
        return None
    parsed = _parse_product_page(resp.text, pid)
    if parsed is None:
        print(f"   ⚠️  {pid}: no product data on the page")
        _out.dump_debug(f"no_product_{pid}", resp.text)
    return parsed


def _targets_from_input(product_urls: Optional[List[str]], df_product: Optional[pd.DataFrame]) -> Dict[str, dict]:
    """{product id: its input row (or {})} from URLs / ids and/or a DataFrame with product_url / product_id."""
    targets: Dict[str, dict] = {}
    if df_product is not None and not df_product.empty:
        for row in df_product.to_dict(orient="records"):
            pid = _product_id(row.get("product_url")) or _product_id(row.get("product_id"))
            if pid:
                targets.setdefault(pid, row)
    for value in product_urls or []:
        pid = _product_id(value)
        if pid:
            targets.setdefault(pid, {})
    return targets


async def _run_pages(targets: Dict[str, dict], kind: str, label: str, final_prefix: str, dedupe: List[str],
                     resume: Optional[bool], max_reviews: Optional[int] = None) -> pd.DataFrame:
    prefix = _CHECKPOINT_FILES[kind]
    all_rows: List[dict] = _out.load_backup(prefix, RESUME_FROM_BACKUP if resume is None else resume)
    done = {_product_id(r.get("product_url")) for r in all_rows}
    todo = [pid for pid in targets if pid not in done]
    _http().reset_run()
    minutes = len(todo) * sum(REQUEST_DELAY) / 2 / 60

    print(f"\n{label}  ({len(todo):,} to fetch, {len(targets) - len(todo):,} already done, ~{minutes:.0f} min)")
    try:
        for i, pid in enumerate(todo, 1):
            parsed = await _fetch_product(pid)
            if parsed:
                if kind == "detail":
                    d = parsed["detail"]
                    all_rows.append(d)
                    print(f"   ✅ [{i}/{len(todo)}] {d['product_name'][:60]}  NT${d['price_twd']}  "
                          f"rating {d['rating']} ({d['review_count']} reviews)")
                else:
                    revs = parsed["reviews"][:max_reviews] if max_reviews else parsed["reviews"]
                    all_rows.extend(revs)
                    print(f"   ✅ [{i}/{len(todo)}] {pid} {parsed['detail']['product_name'][:55]}  →  {len(revs)} review(s)")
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
    """Per product: brand, price / market price, stock, rating + review count, category path, images.

    product_urls / df_product : either or both (df needs a product_url or product_id column)
    resume                    : True = start from the checkpoint and skip products in it
    """
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_detail: no PChome product URLs / ids provided.")
        return pd.DataFrame()
    return await _run_pages(targets, "detail", "📝 PChome 24h — Product Detail",
                            "pchome_detail", DETAIL_DEDUPE_COLS, resume)


async def run_product_reviews(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    max_reviews_per_product: Optional[int] = DEFAULT_MAX_REVIEWS_PER_PRODUCT,
    resume: Optional[bool] = None,
    only_rated: bool = True,
) -> pd.DataFrame:
    """The reviews a product page carries (the 10 newest — the rest sit behind a path robots.txt forbids).

    With only_rated=True, products whose input row shows review_count 0 are skipped without a call.
    """
    targets = _targets_from_input(product_urls, df_product)
    if not targets:
        print("❌ run_product_reviews: no PChome product URLs / ids provided.")
        return pd.DataFrame()
    if only_rated:
        skip = [pid for pid, row in targets.items()
                if "review_count" in row and not (to_number(row.get("review_count")) or 0)]
        if skip:
            print(f"   ℹ️  {len(skip):,} product(s) show no reviews — skipped ({len(targets) - len(skip):,} left).")
            targets = {pid: r for pid, r in targets.items() if pid not in skip}
    return await _run_pages(targets, "review", "💬 PChome 24h — Reviews (≤ 10 per product)",
                            "pchome_review", REVIEW_DEDUPE_COLS, resume, max_reviews_per_product)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="PChome 24h (24h.pchome.com.tw) scraper")
    parser.add_argument("--keywords", default="", help="search keywords, comma separated (e.g. 精華液,防曬)")
    parser.add_argument("--brands", default="", help="brand names, comma separated")
    parser.add_argument("--sort", default=DEFAULT_SORT, choices=list(SORTS))
    parser.add_argument("--max", type=int, default=0, help="max products per keyword / brand (0 = all)")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the first N listed products (-1 = all)")
    parser.add_argument("--reviews", action="store_true", help="also save the reviews on those product pages")
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    async def main():
        frames = []
        limit = args.max or None
        if args.keywords:
            frames.append(await run_search_keyword(split(args.keywords), max_products_per_keyword=limit, sort=args.sort))
        if args.brands:
            frames.append(await run_brand_products(split(args.brands), max_products_per_target=limit, sort=args.sort))
        frames = [f for f in frames if f is not None and not f.empty]
        if args.detail and frames:
            subset = pd.concat(frames, ignore_index=True).drop_duplicates("product_url")
            if args.detail > 0:
                subset = subset.head(args.detail)
            await run_product_detail(df_product=subset)
            if args.reviews:
                await run_product_reviews(df_product=subset)
        if not (args.keywords or args.brands):
            parser.print_help()

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
