"""
cloak_noon.py
────────────────────────────────────────────────────────────────
Noon (www.noon.com — GCC marketplace, large Beauty & Fragrance department)
scraper: category / brand listings, product details and the reviews printed on
the product page. No login, no browser window: plain `requests`
(see _plain_common.py — robots.txt is read first and obeyed).

Confirmed on the live site (2026-12-11, read in a normal browser, /uae-en/ only):
  • Category pages  /uae-en/beauty/skin-care-16813/moisturizers/
    brand pages     /uae-en/skin1004/
    brand in a category  /uae-en/beauty/skin-care-16813/cerave/
    Paging is `?page=N`, 50 products per page, 50 pages at most (2,500 per
    listing). Default order is the site's "popularity". An unknown code is a 404.
  • The data is the page's own streamed state: JavaScript literals (`hits:`,
    `nbHits:`, `facets:` …), not JSON — read here by the small _JsData parser.
      listing hit: sku, catalog_sku, offer_code, name, brand, brand_code, price,
      sale_price, url, product_rating{value,count}, stock (capped at 10),
      is_buyable, is_bestseller, best_seller_rank, nudges ("#1 in …"),
      store_name, partner_ratings_sellerlab, plp_specifications …
  • Product page: `catalog:{product:{…}}` (description, specifications, variants,
    offers per seller) and `productReviews:{…}` with the first 5 reviews.

NO SALES FIGURE: noon shows no units sold. What it does give is the category
best-seller rank on some products ("#1 in Face Moisturizers") and the listing's
popularity order (`rank` column).

robots.txt (read live every run): `*` disallows /_svc/, /_vs/, /_serverFn/, cart,
checkout, wishlist, account pages and SEARCH — so search is not used, categories
and brands only.

Test status (2026-12-11): the parsers are tested offline against pieces of the
real page structure. A live plain-HTTP run could NOT be completed from the
developer's PC — noon.com reset or never answered the requests (even for
robots.txt), while a normal browser worked. With robots.txt unreadable this
module fetches nothing and stops. If that happens on your network too, try again
later; nothing here works around it.

Not done on purpose:
  • Keyword search (robots.txt), the /_svc/ JSON API (robots.txt), reviews past
    the 5 on the product page, reviewer names (personal data, not needed).
  • Nothing tries to get around a block: on 403 / 429 / a challenge the run waits,
    retries, and stops (saving what it has) if blocks repeat.

Public entry-points:
  run_category_products(targets)          →  pd.DataFrame  listing rows ("skincare", paths, URLs)
  run_brand_products(targets)             →  pd.DataFrame  listing rows ("cerave", "SKIN1004", URLs)
  run_product_detail(product_urls | df)   →  pd.DataFrame  detail rows
  run_product_reviews(product_urls | df)  →  pd.DataFrame  review rows (≤ 5 per product)
  fetch_subcategories(target)             →  list of (path, name) the page offers
  checkpoint_summary(kind)                →  what a checkpoint holds ("listing" / "detail" / "review")
"""

import asyncio
import html as html_lib
import re
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd

from scrapers._plain_common import (
    Outputs, PlainClient, RunStopped, collected_at, extract_ld_json, scraped_date, to_number, where,
)

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════
SITE = "https://www.noon.com"

DEFAULT_STOREFRONT = "uae-en"
# storefront → (currency, country label). Only uae-en has been looked at.
STOREFRONTS = {
    "uae-en":   ("AED", "UAE"),
    "saudi-en": ("SAR", "Saudi Arabia"),
    "egypt-en": ("EGP", "Egypt"),
}

# Short names for the beauty departments (paths read from the site on 2026-12-11).
CATEGORY_PRESETS = {
    "beauty":        "beauty",
    "skincare":      "beauty/skin-care-16813",
    "makeup":        "beauty/makeup-16142",
    "haircare":      "beauty/hair-care",
    "fragrance":     "beauty/fragrance",
    "personal-care": "beauty/personal-care-16343",
}

PAGE_SIZE = 50
MAX_PAGES_PER_LISTING = 50        # 2,500 products max per listing
EXPAND_DEPTH = 2                  # how many levels of sub-categories to follow
MAX_CATEGORIES_PER_TARGET = 60    # safety cap on the sub-category crawl
DEFAULT_MAX_PRODUCTS_PER_TARGET = None   # None = everything the listing gives
MAX_REVIEWS_ON_PAGE = 5
MAX_FAILED_PAGES_IN_A_ROW = 2     # each already retried; more means the site isn't answering

REQUEST_DELAY = (3.0, 6.0)        # seconds between calls to the same host
CHECKPOINT_EVERY = 20             # products between detail / review checkpoints

RESUME_FROM_BACKUP = False

LISTING_DEDUPE_COLS = ["storefront", "product_sku"]
DETAIL_DEDUPE_COLS  = ["product_url"]
REVIEW_DEDUPE_COLS  = ["product_url", "review_index"]

_CHECKPOINT_FILES = {
    "listing": "temp_noon_listing",
    "detail":  "temp_noon_detail",
    "review":  "temp_noon_review",
}

_out = Outputs("noon", text_cols=["product_sku", "variant_sku", "offer_code"])
_client: Optional[PlainClient] = None
_failed_in_a_row = 0
_pages: Dict[str, Tuple[dict, List[dict]]] = {}   # product pages read this run → (detail, reviews)


def _http() -> PlainClient:
    global _client
    if _client is None:
        _client = PlainClient(_out, delay=REQUEST_DELAY)
    return _client


def _start_run() -> None:
    global _failed_in_a_row
    _failed_in_a_row = 0
    _http().reset_run()


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'listing' / 'detail' / 'review' checkpoint holds, so a caller can offer to resume."""
    return _out.checkpoint_summary(_CHECKPOINT_FILES[kind], key_col="product_url")


async def _fetch(url: str, what: str):
    """GET → (status, response): "ok" / "skipped" (robots.txt, 404, odd status) / "failed" (no answer).
    Stops the run when the site keeps not answering."""
    global _failed_in_a_row
    if not await _http().allowed(url):
        print(f"   🤖 {what}: robots.txt disallows this URL — skipped ({url[:110]})")
        return "skipped", None
    resp = await _http().get(url, what)
    if resp is None:
        _failed_in_a_row += 1
        if _failed_in_a_row >= MAX_FAILED_PAGES_IN_A_ROW:
            raise RunStopped(f"{SITE} stopped answering ({_failed_in_a_row} pages in a row) — try again later")
        return "failed", None
    _failed_in_a_row = 0
    if resp.status_code != 200:
        print(f"   ⚠️  {what}: " + ("page not found (wrong category / brand code?)"
                                    if resp.status_code == 404 else f"HTTP {resp.status_code}"))
        return "skipped", None
    return "ok", resp


# ════════════════════════════════════════════════════════════════
# Reading the page state (JavaScript literals)
# ════════════════════════════════════════════════════════════════
class _JsData:
    """Reads values out of the JavaScript literals noon streams its page state in:
    unquoted keys, !0 / !1, void 0, and `$R[n]=…` / `$R[n]` back-references."""

    _WS = re.compile(r"\s*")
    _NUM = re.compile(r"-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
    _KEY = re.compile(r"[A-Za-z_$][\w$]*|\d+")
    _REF = re.compile(r"\$R\[(\d+)\]")
    _STR = re.compile(r'"([^"\\]*(?:\\.[^"\\]*)*)"', re.S)
    _ESC = re.compile(r"\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|u\{[0-9a-fA-F]+\}|.)", re.S)
    _SIMPLE = {"n": "\n", "r": "\r", "t": "\t", "b": "\b", "f": "\f", "v": "\v", "0": "\0"}
    _WORDS = (("!0", True), ("!1", False), ("null", None), ("undefined", None), ("void 0", None),
              ("true", True), ("false", False), ("NaN", None), ("-Infinity", None), ("Infinity", None))

    def __init__(self, source: str):
        self.s = source or ""
        self.refs: dict = {}

    def after(self, pattern: str):
        """The value that follows the first match of regex `pattern` (None when absent or unreadable)."""
        m = re.search(pattern, self.s)
        if not m:
            return None
        try:
            return self._value(m.end())[0]
        except (ValueError, IndexError, RecursionError):
            return None

    def _skip(self, i: int) -> int:
        return self._WS.match(self.s, i).end()

    def _value(self, i: int, ref: Optional[str] = None):
        s = self.s
        i = self._skip(i)
        c = s[i]
        if c == "{":
            return self._object(i + 1, ref)
        if c == "[":
            return self._array(i + 1, ref)
        if c == '"':
            return self._string(i)
        if c == "$":
            m = self._REF.match(s, i)
            if m:
                number, j = m.group(1), m.end()
                if s[j:j + 1] == "=":
                    value, end = self._value(j + 1, number)
                    self.refs[number] = value
                    return value, end
                return self._lookup(number), j
        for word, value in self._WORDS:
            if s.startswith(word, i):
                return value, i + len(word)
        m = self._NUM.match(s, i)
        if m:
            text = m.group(0)
            return (float(text) if any(x in text for x in ".eE") else int(text)), m.end()
        raise ValueError(f"unreadable value at {i}: {s[i:i + 40]!r}")

    def _lookup(self, number: str):
        """A back-reference to a value defined outside the part being read."""
        if number not in self.refs:
            self.refs[number] = None          # guards against a loop
            m = re.search(r"\$R\[%s\]=" % number, self.s)
            if m:
                self.refs[number] = self._value(m.end(), number)[0]
        return self.refs[number]

    def _string(self, i: int):
        m = self._STR.match(self.s, i)
        if not m:
            raise ValueError("unterminated string")
        text = self._ESC.sub(self._unescape, m.group(1))
        if any("\ud800" <= ch <= "\udfff" for ch in text):      # \ud83d\ude00 → one character
            text = text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
        return text, m.end()

    def _unescape(self, m) -> str:
        e = m.group(1)
        if len(e) > 1 and e[0] in "xu":
            return chr(int(e[1:].strip("{}"), 16))
        return self._SIMPLE.get(e, e)

    def _object(self, i: int, ref: Optional[str] = None):
        s, out = self.s, {}
        if ref is not None:
            self.refs[ref] = out
        while True:
            i = self._skip(i)
            if s[i] == "}":
                return out, i + 1
            if s[i] == '"':
                key, i = self._string(i)
            else:
                m = self._KEY.match(s, i)
                if not m:
                    raise ValueError(f"bad object key at {i}: {s[i:i + 40]!r}")
                key, i = m.group(0), m.end()
            i = self._skip(i)
            if s[i] != ":":
                raise ValueError(f"missing ':' at {i}")
            out[key], i = self._value(i + 1)
            i = self._skip(i)
            if s[i] == ",":
                i += 1
            elif s[i] != "}":
                raise ValueError(f"bad object at {i}: {s[i:i + 40]!r}")

    def _array(self, i: int, ref: Optional[str] = None):
        s, out = self.s, []
        if ref is not None:
            self.refs[ref] = out
        while True:
            i = self._skip(i)
            if s[i] == "]":
                return out, i + 1
            if s[i] == ",":                  # a hole
                out.append(None)
                i += 1
                continue
            value, i = self._value(i)
            out.append(value)
            i = self._skip(i)
            if s[i] == ",":
                i += 1
            elif s[i] != "]":
                raise ValueError(f"bad array at {i}: {s[i:i + 40]!r}")


_SCRIPT_RE = re.compile(r"<script\b[^>]*>(.*?)</script>", re.S | re.I)


def page_state(html: str) -> str:
    """The inline scripts that carry the page's state, joined (back-references span them)."""
    return "\n;".join(m.group(1) for m in _SCRIPT_RE.finditer(html or "") if "$R[" in m.group(1))


def _crumb_path(crumbs) -> str:
    return " > ".join(str(c.get("name")).strip() for c in (crumbs or [])
                      if isinstance(c, dict) and c.get("code") and c.get("name"))


def _children_of(tree, code: str) -> Optional[List[Tuple[str, str]]]:
    """(path, name) of the categories directly under `code` in the page's category tree;
    None when `code` is not a category (a brand page)."""
    for node in tree or []:
        if not isinstance(node, dict):
            continue
        if node.get("code") == code:
            return [(c["code"], str(c.get("name") or "")) for c in (node.get("children") or [])
                    if isinstance(c, dict) and c.get("code")]
        found = _children_of(node.get("children"), code)
        if found is not None:
            return found
    return None


def parse_listing_page(html: str, code: str = "") -> dict:
    """Listing HTML → {'found', 'products': [hit dicts], 'total', 'pages', 'category_path', 'subcategories'}.
    `code` is the listing's path; its child categories are returned when the page lists them."""
    data = _JsData(page_state(html))
    total = re.search(r"\bnbHits:(\d+)", data.s)
    pages = re.search(r"\bnbPages:(\d+)", data.s)
    # Only an array of objects: the ad block has its own `hits:["id", …]`.
    hits = data.after(r"\bhits:(?=\$R\[\d+\]=\[\$R\[\d+\]=\{)") or []
    tree = data.after(r'code:"category",name:"[^"]*",type:"category",data:')
    return {
        "found": bool(total or hits),
        "products": [h for h in hits if isinstance(h, dict) and h.get("sku")],
        "total": int(total.group(1)) if total else None,
        "pages": int(pages.group(1)) if pages else 1,
        "category_path": _crumb_path(data.after(r"\bbreadcrumbs:(?=\$R\[)")),
        "subcategories": _children_of(tree, code) or [],
    }


# ════════════════════════════════════════════════════════════════
# URLs & targets
# ════════════════════════════════════════════════════════════════
_STOREFRONT_RE = re.compile(r"[a-z]+-[a-z]{2}")


def _storefront_info(storefront: str) -> Tuple[str, str]:
    return STOREFRONTS.get(storefront, ("", storefront))


def listing_url(storefront: str, path: str, page: int = 1) -> str:
    """https://www.noon.com/uae-en/beauty/skin-care-16813/?page=2"""
    url = f"{SITE}/{storefront}/{path.strip('/')}/"
    return url + (f"?page={page}" if page > 1 else "")


def _resolve_target(text: str, default_storefront: str, brand: bool = False) -> Optional[Tuple[str, str]]:
    """'skincare' / 'beauty/hair-care' / 'cerave' / a noon.com URL → (storefront, path)."""
    text = (text or "").strip()
    if not text:
        return None
    if not brand and text.lower() in CATEGORY_PRESETS:
        return default_storefront, CATEGORY_PRESETS[text.lower()]
    query = ""
    if text.startswith("http"):
        parts = urlsplit(text)
        if "noon.com" not in parts.netloc:
            print(f"⚠️  Not a noon.com URL — ignored: {text}")
            return None
        text, query = parts.path, parts.query
    elif brand and "/" not in text and re.search(r"[^a-z0-9_-]", text):
        text = re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")      # "Dr. Althea" → dr_althea
    segments = [s for s in text.split("/") if s]
    storefront = default_storefront
    if segments and _STOREFRONT_RE.fullmatch(segments[0]) and (segments[0] in STOREFRONTS or len(segments) > 1):
        storefront, segments = segments[0], segments[1:]
    if not segments:
        print("⚠️  No category / brand in that address — ignored.")
        return None
    if segments[-1] == "p" or segments[0] == "search":
        print(f"⚠️  Not a category or brand page — ignored: {'/'.join(segments)[:80]}")
        return None
    if query and not re.fullmatch(r"(page=\d+|utm_[^&]*)(&(page=\d+|utm_[^&]*))*", query):
        print(f"ℹ️  Filters in the address (?{query[:60]}) are not applied — the whole page is read.")
    return storefront, "/".join(segments)


def product_url(storefront: str, hit: dict) -> str:
    slug, sku = str(hit.get("url") or "").strip("/"), str(hit.get("sku") or "")
    offer = str(hit.get("offer_code") or "")
    return f"{SITE}/{storefront}/{slug}/{sku}/p/" + (f"?o={offer}" if offer else "")


def _sku_from_url(url: str) -> str:
    segments = [s for s in urlsplit(url).path.split("/") if s]
    return segments[-2] if len(segments) >= 2 and segments[-1] == "p" else ""


# ════════════════════════════════════════════════════════════════
# Rows
# ════════════════════════════════════════════════════════════════
def _plain_text(value) -> str:
    """HTML / markup → one line of text."""
    text = re.sub(r"<[^>]+>", " ", str(value or ""))
    return re.sub(r"\s+", " ", html_lib.unescape(text)).strip()


def _price_cols(offer: dict) -> dict:
    """price = what is charged now; normal_price = the price before the discount."""
    normal, sale = to_number(offer.get("price")), to_number(offer.get("sale_price"))
    price = sale or normal
    discount = round((normal - price) / normal * 100) if normal and price and price < normal else None
    return {"price": price, "normal_price": normal, "discount_pct": discount}


def _nudge_texts(offer: dict) -> List[str]:
    return [str(n.get("text")) for n in (offer.get("nudges") or []) if isinstance(n, dict) and n.get("text")]


def _best_seller(offer: dict) -> str:
    """'#1 in Face Moisturizers' ('' when the product has no rank badge)."""
    return next((str(n.get("text")) for n in (offer.get("nudges") or [])
                 if isinstance(n, dict) and n.get("code") == "cbs"), "")


def _seller_cols(offer: dict) -> dict:
    seller = offer.get("partner_ratings_sellerlab") or {}
    return {
        "seller": str(offer.get("store_name") or ""),
        "seller_rating": to_number(seller.get("partner_rating")),
        "seller_rating_count": to_number(seller.get("num_of_rating")),
        "seller_positive_pct": to_number(seller.get("positive_seller_rating")),
    }


def _listing_row(storefront: str, target: str, code: str, category_path: str, rank: int, page: int, p: dict) -> dict:
    currency, country = _storefront_info(storefront)
    rating = p.get("product_rating") or {}
    images = p.get("image_keys") or []
    specs = p.get("plp_specifications") or {}
    row = {
        "platform": "Noon",
        "country": country,
        "storefront": storefront,
        "target": target,
        "category_code": code,
        "category_path": category_path,
        "rank": rank,
        "page": page,
        "product_sku": str(p.get("sku") or ""),
        "variant_sku": str(p.get("catalog_sku") or ""),
        "offer_code": str(p.get("offer_code") or ""),
        "product_name": str(p.get("name") or "").strip(),
        "brand": str(p.get("brand") or "").strip(),
        "brand_code": str(p.get("brand_code") or ""),
        "product_url": product_url(storefront, p),
        "currency": currency,
        **_price_cols(p),
        "rating": to_number(rating.get("value")),
        "rating_count": to_number(rating.get("count")),
        "best_seller_rank": _best_seller(p),
        "nudges": " | ".join(_nudge_texts(p)),
        "deal_tag": str((p.get("deal_tag") or {}).get("text") or ""),
        "is_bestseller": bool(p.get("is_bestseller")),
        "is_buyable": bool(p.get("is_buyable")),
        "stock_shown": to_number(p.get("stock")),
        **_seller_cols(p),
        "flags": " | ".join(str(f) for f in (p.get("flags") or [])),
        "size_info": _plain_text(p.get("key_highlights")),
        "specifications": " | ".join(f"{k}: {v}" for k, v in specs.items()),
        "image_url": str(p.get("image_url") or ""),
        "images_count": len(images),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }
    return row


# ════════════════════════════════════════════════════════════════
# Listing
# ════════════════════════════════════════════════════════════════
async def _get_listing_page(storefront: str, code: str, page: int) -> Tuple[str, Optional[dict]]:
    status, resp = await _fetch(listing_url(storefront, code, page), f"{code} p{page}")
    if status != "ok":
        return status, None
    parsed = parse_listing_page(resp.text, code)
    if not parsed["found"]:
        print(f"   ⚠️  {code} p{page}: no product list on the page (the site may have changed)")
        _out.dump_debug(f"no_products_{code}_{page}", resp.text)
        return "failed", None
    return "ok", parsed


async def fetch_subcategories(target: str, storefront: str = DEFAULT_STOREFRONT) -> List[Tuple[str, str]]:
    """The sub-categories under `target` (path, name) — handy for choosing targets."""
    resolved = _resolve_target(target, storefront)
    if not resolved:
        return []
    _start_run()
    try:
        _, parsed = await _get_listing_page(resolved[0], resolved[1], 1)
    except RunStopped as e:
        print(f"🛑 {e}")
        return []
    return parsed["subcategories"] if parsed else []


async def _crawl_target(sf: str, code: str, target: str, expand: bool, max_products: Optional[int],
                        best: Dict[str, dict]) -> bool:
    """Collect `code` into `best` (sku → row); when the listing is cut off at 2,500 and expand=True,
    its sub-categories too (the deepest category wins). max_products limits the whole target.
    Returns True when every page that was asked for was read."""
    queue: List[Tuple[str, int]] = [(code, 0)]
    visited, mine, complete = set(), set(), True

    def full() -> bool:
        return bool(max_products) and len(mine) >= max_products

    while queue and not full() and len(visited) < MAX_CATEGORIES_PER_TARGET:
        current, depth = queue.pop(0)
        if current in visited:
            continue
        visited.add(current)
        page, rank = 1, 0
        while not full():
            status, parsed = await _get_listing_page(sf, current, page)
            if status != "ok":
                complete = complete and status == "skipped"
                break
            total_pages = min(parsed["pages"], MAX_PAGES_PER_LISTING)
            if page == 1 and (parsed["total"] or 0) > total_pages * PAGE_SIZE:
                if expand and depth < EXPAND_DEPTH and parsed["subcategories"]:
                    queue.extend((child, depth + 1) for child, _ in parsed["subcategories"])
                    print(f"   ℹ️  {current}: {parsed['total']:,} products, more than the "
                          f"{total_pages * PAGE_SIZE:,} one listing shows — its sub-categories are read too")
                elif not max_products or max_products > total_pages * PAGE_SIZE:
                    print(f"   ℹ️  {current}: {parsed['total']:,} products, only the first "
                          f"{total_pages * PAGE_SIZE:,} can be listed")
            for p in parsed["products"]:
                rank += 1
                key = f"{sf}|{p.get('sku')}"
                if key not in mine and full():
                    break
                row = _listing_row(sf, target, current, parsed["category_path"], rank, page, p)
                old = best.get(key)
                if old is None:
                    best[key] = row
                elif len(row["category_code"]) > len(old["category_code"]):
                    row["rank"], row["page"] = old["rank"], old["page"]   # keep the broadest position
                    row["target"] = old["target"]
                    best[key] = row
                mine.add(key)
            print(f"   📄 {current} page {page}/{total_pages}: {len(parsed['products'])} item(s)  "
                  f"({len(mine):,} so far, site says {parsed['total'] or '?'})")
            if not parsed["products"] or page >= total_pages:
                break
            page += 1
    return complete


async def _run_listing(targets: List[str], final_prefix: str, title: str, storefront: str, expand: bool,
                       max_products: Optional[int], resume: Optional[bool], brand: bool) -> pd.DataFrame:
    if storefront != DEFAULT_STOREFRONT:
        print(f"⚠️  Only {DEFAULT_STOREFRONT} has been looked at — '{storefront}' may differ.")
    resolved = []
    for t in targets:
        r = _resolve_target(t, storefront, brand)
        if r and r not in resolved:
            resolved.append(r)
    if not resolved:
        print(f"❌ {title}: no Noon targets given.")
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
    _start_run()

    print(f"\n🛍️  Noon — {title}  ({len(todo)} to collect, {len(resolved) - len(todo)} already done)")
    try:
        for i, (sf, code) in enumerate(todo, 1):
            print(f"\n📂 [{i}/{len(todo)}] {sf}/{code}")
            if await _crawl_target(sf, code, f"{sf}/{code}", expand, max_products, best):
                _out.mark_done(prefix, f"{sf}/{code}")       # a cut-short target is read again on resume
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
    """Products of categories — presets ('skincare'), paths or noon.com category URLs.
    expand=True also reads the sub-categories of a listing that holds more than 2,500 products."""
    return await _run_listing(targets, "noon_listing_category", "Category products", storefront, expand,
                              max_products_per_target, resume, brand=False)


async def run_brand_products(
    targets: List[str],
    max_products_per_target: Optional[int] = DEFAULT_MAX_PRODUCTS_PER_TARGET,
    storefront: str = DEFAULT_STOREFRONT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Products of brand pages — brand codes ('cerave', 'SKIN1004'), 'category path/brand' or URLs."""
    return await _run_listing(targets, "noon_listing_brand", "Brand products", storefront, False,
                              max_products_per_target, resume, brand=True)


# ════════════════════════════════════════════════════════════════
# Product page
# ════════════════════════════════════════════════════════════════
def parse_product_page(html: str, url: str, storefront: str) -> Optional[Tuple[dict, List[dict]]]:
    """Product page → (detail row, review rows), or None when the page holds no product."""
    data = _JsData(page_state(html))
    product = data.after(r"\bcatalog:\$R\[\d+\]=\{product:") or {}
    if not product.get("sku") and not product.get("product_title"):
        return None
    reviews = data.after(r"\bproductReviews:(?=\$R\[)") or {}
    currency, country = _storefront_info(storefront)

    # The offer the page is about: the one with the product's offer_code, else the first.
    variants = [v for v in (product.get("variants") or []) if isinstance(v, dict) and v.get("offers")]
    offer_code = str(product.get("offer_code") or "")
    variant, offer = (variants[0], variants[0]["offers"][0]) if variants else ({}, {})
    for v in variants:
        match = next((o for o in v["offers"] if str(o.get("offer_code")) == offer_code), None)
        if match:
            variant, offer = v, match
            break
    offers = variant.get("offers") or []
    other_sellers = [f"{o.get('store_name')} {currency} {_price_cols(o)['price']}"
                     for o in offers if o is not offer and o.get("store_name") != offer.get("store_name")]
    options = [f"{g.get('name')}: " + ", ".join(str(o.get("name")) for o in (g.get("options") or []))
               for g in (product.get("groups") or []) if isinstance(g, dict)]

    specs = {str(s.get("name")): str(s.get("value")) for s in (product.get("specifications") or [])
             if isinstance(s, dict) and s.get("name")}
    rating = product.get("product_rating") or {}
    ld = next((o for o in extract_ld_json(html) if o.get("@type") == "Product"), {})
    description = _plain_text(product.get("long_description")) or _plain_text(ld.get("description"))
    name = str(product.get("product_title") or ld.get("name") or "").strip()
    brand = str(product.get("brand") or "").strip()
    sku = str(product.get("sku") or "") or _sku_from_url(url)

    row = {
        "platform": "Noon",
        "country": country,
        "storefront": storefront,
        "product_sku": sku,
        "variant_sku": str(variant.get("sku") or ""),
        "offer_code": str(offer.get("offer_code") or offer_code),
        "product_url": url,
        "product_name": name,
        "brand": brand,
        "brand_code": str(product.get("brand_code") or ""),
        "currency": currency,
        **_price_cols(offer),
        "rating": to_number(rating.get("value")),
        "rating_count": to_number(rating.get("count")),
        "best_seller_rank": _best_seller(offer),
        "nudges": " | ".join(_nudge_texts(offer)),
        "category_path": _crumb_path(product.get("breadcrumbs")),
        **_seller_cols(offer),
        "seller_code": str(offer.get("partner_code") or ""),
        "offers_count": len(offers),
        "other_sellers": " | ".join(other_sellers),
        "stock_shown": to_number(offer.get("stock")),
        "is_buyable": bool(offer.get("is_buyable")),
        "options": " | ".join(options),
        "highlights": " | ".join(_plain_text(b) for b in (product.get("feature_bullets") or []) if b),
        "specifications": " | ".join(f"{k}: {v}" for k, v in specs.items()),
        "size": specs.get("Size", ""),
        "country_of_origin": specs.get("Country of Origin", ""),
        "description": description,
        "images": " | ".join(str(i) for i in (product.get("image_urls") or [])),
        "scraped_date": scraped_date(),
        "collected_at": collected_at(),
    }

    review_rows = []
    for index, r in enumerate(reviews.get("reviews") or [], 1):
        if not isinstance(r, dict):
            continue
        review_rows.append({
            "platform": "Noon",
            "country": country,
            "storefront": storefront,
            "product_sku": sku,
            "product_url": url,
            "product_name": name,
            "brand": brand,
            "review_index": index,
            "review_rating": to_number(r.get("rating")),
            "review_title": str(r.get("title") or "").strip(),
            "review_text": str(r.get("comment") or "").strip(),
            "review_date": str(r.get("updatedAt") or "")[:10],
            "product_rating": to_number(reviews.get("rating")),
            "product_review_total": to_number(reviews.get("count")),
            "scraped_date": scraped_date(),
            "collected_at": collected_at(),
        })
    return row, review_rows


def _targets_from_input(product_urls: Optional[List[str]], df_product: Optional[pd.DataFrame],
                        storefront: str) -> Dict[str, str]:
    """{product URL: storefront} from URLs and/or a DataFrame with a product_url column."""
    targets: Dict[str, str] = {}
    values = list(product_urls or [])
    if df_product is not None and not df_product.empty and "product_url" in df_product.columns:
        values += df_product["product_url"].dropna().astype(str).tolist()
    for v in values:
        v = str(v).strip()
        if not v.startswith("http") or "noon.com" not in v or not _sku_from_url(v):
            continue
        first = urlsplit(v).path.strip("/").split("/")[0]
        targets.setdefault(v, first if _STOREFRONT_RE.fullmatch(first) else storefront)
    return targets


async def _get_product(url: str, storefront: str, what: str) -> Optional[Tuple[dict, List[dict]]]:
    """(detail row, review rows) of one product page; pages already read in this run are reused."""
    if url in _pages:
        return _pages[url]
    status, resp = await _fetch(url, what)
    if status != "ok":
        return None
    parsed = parse_product_page(resp.text, url, storefront)
    if parsed is None:
        print(f"   ⚠️  {what}: no product data on the page")
        _out.dump_debug(f"no_{what}", resp.text)
        return None
    _pages[url] = parsed
    return parsed


async def run_product_detail(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    storefront: str = DEFAULT_STOREFRONT,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """Per product: price, rating, category path, seller(s), specifications, description, images.

    product_urls / df_product : either or both (df needs a 'product_url' column)
    resume                    : True = start from the checkpoint and skip products in it
    """
    targets = _targets_from_input(product_urls, df_product, storefront)
    if not targets:
        print("❌ run_product_detail: no Noon product URLs provided.")
        return pd.DataFrame()

    prefix = _CHECKPOINT_FILES["detail"]
    rows: List[dict] = _out.load_backup(prefix, RESUME_FROM_BACKUP if resume is None else resume)
    done = {r.get("product_url") for r in rows}
    todo = [u for u in targets if u not in done]
    _start_run()
    _pages.clear()          # a new detail run reads fresh pages; the reviews run after it reuses them
    minutes = len(todo) * sum(REQUEST_DELAY) / 2 / 60

    print(f"\n📝 Noon — Product Detail  ({len(todo):,} to fetch, {len(targets) - len(todo):,} already done, "
          f"~{minutes:.0f} min)")
    try:
        for i, url in enumerate(todo, 1):
            parsed = await _get_product(url, targets[url], f"product {i}")
            if parsed:
                row = parsed[0]
                rows.append(row)
                print(f"   ✅ [{i}/{len(todo)}] {row['product_name'][:60]}  {row['currency']} {row['price']}  "
                      f"rating {row['rating']} ({row['rating_count']})")
            if i % CHECKPOINT_EVERY == 0:
                _out.save_checkpoint(rows, prefix, DETAIL_DEDUPE_COLS, "auto")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(rows, prefix, DETAIL_DEDUPE_COLS, "final")
    return _out.save_final(rows, "noon_detail", DETAIL_DEDUPE_COLS)


async def run_product_reviews(
    product_urls: Optional[List[str]] = None,
    df_product: Optional[pd.DataFrame] = None,
    max_reviews_per_product: Optional[int] = None,
    storefront: str = DEFAULT_STOREFRONT,
    resume: Optional[bool] = None,
    only_rated: bool = True,
) -> pd.DataFrame:
    """The reviews printed on each product page — 5 at most; noon's full review list is not fetched.

    only_rated : skip products whose df_product 'rating_count' is empty or 0 (no request made)
    """
    unrated = set()
    if only_rated and df_product is not None and {"product_url", "rating_count"} <= set(df_product.columns):
        counts = pd.to_numeric(df_product["rating_count"], errors="coerce").fillna(0)
        unrated = set(df_product.loc[counts <= 0, "product_url"].dropna().astype(str))
    targets = {u: sf for u, sf in _targets_from_input(product_urls, df_product, storefront).items()
               if u not in unrated}
    if not targets:
        print("❌ run_product_reviews: no Noon products with reviews to read.")
        return pd.DataFrame()

    prefix = _CHECKPOINT_FILES["review"]
    rows: List[dict] = _out.load_backup(prefix, RESUME_FROM_BACKUP if resume is None else resume)
    done = {r.get("product_url") for r in rows}
    todo = [u for u in targets if u not in done]
    _start_run()

    print(f"\n💬 Noon — Reviews  ({len(todo):,} product(s), up to {MAX_REVIEWS_ON_PAGE} reviews each"
          + (f"; {len(unrated):,} without ratings skipped" if unrated else "") + ")")
    try:
        for i, url in enumerate(todo, 1):
            parsed = await _get_product(url, targets[url], f"reviews {i}")
            if parsed:
                found = parsed[1][:max_reviews_per_product] if max_reviews_per_product else parsed[1]
                rows.extend(found)
                print(f"   ✅ [{i}/{len(todo)}] {len(found)} review(s)  {parsed[0]['product_name'][:60]}")
            if i % CHECKPOINT_EVERY == 0:
                _out.save_checkpoint(rows, prefix, REVIEW_DEDUPE_COLS, "auto")
    except RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {where(e)}")

    _out.save_checkpoint(rows, prefix, REVIEW_DEDUPE_COLS, "final")
    return _out.save_final(rows, "noon_reviews", REVIEW_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="Noon (noon.com) scraper — categories and brands only")
    parser.add_argument("--categories", default="", help="presets / paths / URLs, comma separated "
                        f"(presets: {', '.join(CATEGORY_PRESETS)})")
    parser.add_argument("--brands", default="", help="brand codes / URLs, comma separated (e.g. cerave,skin1004)")
    parser.add_argument("--storefront", default=DEFAULT_STOREFRONT, help="uae-en (checked), saudi-en, egypt-en")
    parser.add_argument("--no-expand", action="store_true", help="don't read sub-categories of cut-off listings")
    parser.add_argument("--max", type=int, default=0, help="max products per target (0 = all)")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the first N listed products (-1 = all)")
    parser.add_argument("--reviews", type=int, default=0,
                        help="also collect reviews for the first N listed products (-1 = all)")
    parser.add_argument("--subcategories", default="", help="just list the sub-categories of this category")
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
        if frames:
            listed = pd.concat(frames, ignore_index=True).drop_duplicates("product_url")
            if args.detail:
                subset = listed.head(args.detail) if args.detail > 0 else listed
                await run_product_detail(df_product=subset, storefront=args.storefront)
            if args.reviews:
                subset = listed.head(args.reviews) if args.reviews > 0 else listed
                await run_product_reviews(df_product=subset, storefront=args.storefront)
        if not (args.categories or args.brands):
            parser.print_help()

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
