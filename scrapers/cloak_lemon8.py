"""
cloak_lemon8.py
────────────────────────────────────────────────────────────────
Lemon8 (www.lemon8-app.com, Thailand) scraper — posts from the site's feed
tabs (บิวตี้, แฟชั่น, …), each post's full detail, and its comments + replies.

Confirmed on the live site (2026-11-24):
  • robots.txt: `User-agent: *` with an empty Disallow — every path is open to
    agents that aren't named (only Baidu / 360 / Sogou-type bots are blocked).
  • The site is Remix, rendered on the server. Each page carries its data as
    URL-encoded JSON in a <script type="application/json"> tag
    (__remixContext → state.loaderData[<route id>]). "Load more" calls the same
    URL with `method=…&_data=<route id>` and gets JSON back. Plain HTTPS calls
    answer normally (no login, no cookies, no browser), so this module uses
    `requests` — no CloakBrowser window opens.
  • Feed  /feed/<slug>?region=th  → "$FeedData+<slug>": 10 posts, hasMore,
    maxBeHotTime. More posts: ?method=stream-loadmore&max_behot_time=<that
    value>&min_behot_time=undefined&_data=routes/feed.$category_name
    → "$FeedDateLoadmore+<slug>" (10 more).
  • Post  /@<user>/<post id>?region=th → "$ArticleDetail+<id>" (full text with
    hashtags, views, likes, saves, comment count, publish time, text read from
    each image), "$UserDetail+<user id>" (followers, …), "$ArticleGPTInfo+<id>"
    (the site's own AI title / summary). A wrong user name in the URL redirects
    to the right one, so a bare post id is enough. A deleted post answers 404
    with "unavailableReason".
  • Comments: the post page carries the first 2 ("$ArticleComments+<id>": items,
    cursor, hasMore). More: ?method=comment-loadmore&media_id=<post author's user
    id>&offset=<cursor>&_data=routes/$user_link_name_.$article_id
    → "$ArticleCommentsLoadmore+<id>" — always 2 per call (size parameters are
    ignored). Replies of one comment: ?method=comment-detail&media_id=…&comment_id
    =<id>&offset=<cursor> → "$ArticleCommentDetailLoadmore+<comment id>".replies.
    Top-level comments come in the site's ranking (not by time). The post's
    comment count = top-level + replies (101 = 47 + 54 on a test post).
  • Load-more answers are sent as "text/remix-deferred" with no charset, so they
    are decoded as UTF-8 here (requests would read them as Latin-1 → broken Thai).
  • Hashtag  /topic/<name> redirects to /topic/<hashtag id>; 404 when no such
    hashtag. Names are case-sensitive and can't hold spaces ('MISTINE' and
    'faris by naris' → 404; 'mistine', 'farisbynaris' work), so names are tried
    lower-cased without spaces. "$HashtagInfo+<id>": views_count (all time),
    follower_count; "$HashtagPopularPost" 10 posts (no paging on the web);
    "$HashtagRecentPost" 10 newest + ?method=hashtag-post-load-more&session_impr_id
    &max_behot_time&min_behot_time&_data=routes/topic.$hashtag_id (10 more, going
    back in time). Thai and English names are separate hashtags with very
    different reach (#srichand 30 views, #ศรีจันทร์ 3.8 M).
  • Keyword  /discover/<keyword> → the site's search page: up to ~40 posts by
    relevance (any age, often off-topic for short / common names) with views,
    likes, saves, comments and OCR, streamed as "$DiscoverData" (deferred script).
    When the site has written an AI "experience" page for the keyword it
    redirects to /experience/<slug> instead (~50 + ~50 posts, plus total
    reads / likes / comments of the page).

Data quirks:
  • The feed is a recommendation stream, not a list: it never ends, the cursor
    only counts down by one per page, and the same cursor returns different
    posts each time. "Every post in บิวตี้" doesn't exist — a run collects N
    posts (default 500 per feed) and drops repeats. In a 20-page test all 200
    posts were different and went back ~3 months.
  • The สกินแคร์ (skincare) tab is broken on the web (Nov 2026): it returns 2 posts
    — both KBank money tips, not skincare — and then "no more". Skincare posts
    show up inside บิวตี้, so the default is บิวตี้ only. Other tabs (fashion,
    health, foryou, …) page normally.
  • Feed rows have likes but no views / saves / comments / date — those come
    from the detail pass (action 3). created_at_approx is read from the post id
    (its top 32 bits are a Unix time, ~minutes before the real publish time).
  • image_text_ocr is the site's own text recognition of each image — brand and
    product names printed on packs show up there even when the caption doesn't
    name them. It is raw OCR (typos, mixed Thai / English).
  • cover_url links are signed and stop working after some days.

Not done on purpose:
  • Nothing tries to get around a block: on 403 / 429 / a challenge page the run
    waits, retries, and stops (saving what it has) if blocks repeat.

Public entry-points:
  run_feed_posts(feeds)                 →  pd.DataFrame  one row per post per feed
  run_post_detail(post_urls | df)       →  pd.DataFrame  one row per post (full detail)
  run_post_comments(post_urls | df)     →  pd.DataFrame  one row per comment / reply
  run_keyword_scan(keywords | file)     →  pd.DataFrame  posts found per brand / keyword
                                           (the saved file also has a per-brand summary sheet)
  read_brand_file(path)                 →  brand entries from brand_master.xlsx or a list file
  feed_menu_text()                      →  the feed tabs as text (for menus)
  checkpoint_summary(kind)              →  what a checkpoint holds ("feed" / "detail" /
                                           "comment" / "scan")
"""

import asyncio
import html
import json
import random
import re
import traceback
import urllib.parse
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════

OUTPUT_DIR = "./data/lemon8/collected_data"
TEMP_DIR   = "./data/lemon8/collected_data/temp"
LOG_DIR    = "./data/lemon8/log"

SITE   = "https://www.lemon8-app.com"
REGION = "th"

# The site's feed tabs, Nov 2026: URL slug → (category id, Thai name).
FEEDS: Dict[str, Tuple[str, str]] = {
    "beauty":      ("569", "บิวตี้"),
    "skincare":    ("668", "สกินแคร์"),
    "fashion":     ("570", "แฟชั่น"),
    "health":      ("2",   "สุขภาพ"),
    "food":        ("12",  "อาหาร"),
    "travel":      ("20",  "การท่องเที่ยว"),
    "lifestyle":   ("19",  "การตกแต่งบ้าน"),
    "photography": ("669", "ถ่ายรูป"),
    "self_growth": ("673", "การพัฒนาตน"),
    "pet":         ("37",  "สัตว์เลี้ยง"),
    "foryou":      ("0",   "สำหรับคุณ"),
}
DEFAULT_FEEDS = ["beauty"]     # สกินแคร์ (skincare) is nearly empty on the web — see the docstring
DEFAULT_MAX_POSTS_PER_FEED = 500
MAX_FEED_PAGES   = 1000    # safety stop (10 posts a page)
FEED_STALE_PAGES = 5       # stop a feed when this many pages in a row bring no new post

DEFAULT_SCAN_DAYS = 30     # hashtag "recent" posts this many days back are kept and counted
MAX_RECENT_PAGES  = 20     # per hashtag (10 posts a page) — the count is marked capped past it
DEFAULT_MAX_COMMENTS_PER_POST = 100   # comment + reply rows per post (None = all)
MAX_COMMENT_PAGES = 1000   # safety stop (2 comments a page)
MAX_REPLY_PAGES   = 100

FEED_DELAY_MIN,    FEED_DELAY_MAX    = 1.0, 2.0  # seconds between feed pages
DETAIL_DELAY_MIN,  DETAIL_DELAY_MAX  = 1.0, 2.0  # seconds between posts
COMMENT_DELAY_MIN, COMMENT_DELAY_MAX = 1.0, 2.0  # seconds between comment / reply calls
SCAN_DELAY_MIN,    SCAN_DELAY_MAX    = 1.5, 3.0  # seconds between hashtag / keyword pages
FEED_PAUSE_MIN,    FEED_PAUSE_MAX    = 2.0, 4.0  # seconds between feeds

BLOCK_BACKOFF_MIN, BLOCK_BACKOFF_MAX = 60, 120   # wait after a 403 / 429 / challenge
MAX_BLOCKS_PER_RUN    = 3                        # then stop instead of pushing on
MAX_BAD_PAGES_PER_RUN = 5                        # pages without the site's data (layout change?)
API_RETRIES     = 2                              # retries for network / 5xx errors
REQUEST_TIMEOUT = 30
CHECKPOINT_EVERY = 25                            # posts between detail checkpoints
FEED_CHECKPOINT_PAGES = 10                       # feed pages between checkpoints

RESUME_FROM_BACKUP = False

FEED_DEDUPE_COLS    = ["feed", "post_id"]
DETAIL_DEDUPE_COLS  = ["post_id"]
COMMENT_DEDUPE_COLS = ["post_id", "comment_id"]
SCAN_DEDUPE_COLS    = ["brand", "post_id"]

_TEXT_COLS = {c: str for c in ("post_id", "author_id", "hashtag_ids", "comment_id",
                               "parent_comment_id", "reply_to_id", "commenter_id", "hashtag_id")}

_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
    "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
    "Accept-Language": "th-TH,th;q=0.9,en;q=0.8",
}

_FEED_ROUTE = "routes/feed.$category_name"
_POST_ROUTE = "routes/$user_link_name_.$article_id"
_POST_ROUTE_PREFIX = "routes/$user_link_name_."

_POST_URL_RE  = re.compile(r"/@([^/?#\s]+)/(\d{6,})")
_FEED_URL_RE  = re.compile(r"/feed/([A-Za-z_]+)")
_SCRIPT_RE    = re.compile(r"<script\b[^>]*>(.*?)</script>", re.S | re.I)
_DEFERRED_RE  = re.compile(r'\{\s*"fn"\s*:\s*"r"\s*,')
_FORUM_TAG_RE = re.compile(r"<a\b[^>]*\bl8editor-forum\b[^>]*>", re.I)
_ATTR_RE      = re.compile(r'\b(data-name|data-id)\s*=\s*"([^"]*)"', re.I)
_TEXT_TAG_RE  = re.compile(r"#[^\s#]+")
_BR_RE        = re.compile(r"<\s*br\s*/?\s*>|</\s*(p|li|div|h\d)\s*>", re.I)
_TAG_RE       = re.compile(r"<[^>]+>")
_CHALLENGE_MARKS = ("captcha", "verify-bar", "access denied", "too many requests", "just a moment")

for _folder in [OUTPUT_DIR, TEMP_DIR, LOG_DIR]:
    Path(_folder).mkdir(parents=True, exist_ok=True)

TZ_THAI = timezone(timedelta(hours=7))

_blocks = 0
_bad_pages = 0
_session: Optional[requests.Session] = None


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
    """'ValueError: … (cloak_lemon8.py:123 in _detail_row)' for unexpected-error messages."""
    frames = traceback.extract_tb(e.__traceback__)
    last = frames[-1] if frames else None
    at = f" ({Path(last.filename).name}:{last.lineno} in {last.name})" if last else ""
    return f"{type(e).__name__}: {e}{at}"


def _clean_text(value) -> str:
    """HTML fragment → plain text (line breaks kept, zero-width spaces dropped)."""
    if value is None:
        return ""
    text = str(value)
    if text.strip().lower() in ("undefined", "null", "none"):
        return ""
    text = _TAG_RE.sub("", _BR_RE.sub("\n", text))
    text = html.unescape(text).replace("​", "")
    lines = [re.sub(r"[ \t\xa0]+", " ", line).strip() for line in text.splitlines()]
    return "\n".join(line for line in lines if line)


def _short(text, n: int) -> str:
    """One-line, quoted, cut to n characters — for progress lines."""
    return "'" + re.sub(r"\s+", " ", str(text or ""))[:n] + "'"


def _plain_text(value) -> str:
    """Plain user text (titles, comments, names): tidy spaces, keep '<3' and the like
    — only the post body is HTML."""
    if value is None:
        return ""
    text = str(value).replace("​", "")
    if text.strip().lower() in ("undefined", "null", "none"):
        return ""
    lines = [re.sub(r"[ \t\xa0]+", " ", line).strip() for line in text.splitlines()]
    return "\n".join(line for line in lines if line)


def _json_body(resp: requests.Response):
    """A load-more answer as JSON. They come as 'text/remix-deferred' without a charset,
    so the bytes are decoded as UTF-8 here; only the first JSON value is read."""
    try:
        text = resp.content.decode("utf-8", errors="replace").lstrip()
        return json.JSONDecoder().raw_decode(text)[0]
    except (ValueError, AttributeError):
        return None


def _num(value) -> Optional[float]:
    """Numbers come as int, float, str or missing. Whole numbers stay int."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        number = float(str(value).replace(",", ""))
    except ValueError:
        return None
    return int(number) if number.is_integer() else number


def _ts(value) -> str:
    """Unix seconds → 'YYYY-MM-DD HH:MM' Thai time; '' when missing."""
    number = _num(value)
    if not number:
        return ""
    try:
        return datetime.fromtimestamp(number, TZ_THAI).strftime("%Y-%m-%d %H:%M")
    except (OverflowError, OSError, ValueError):
        return ""


def _id_time(post_id) -> str:
    """A post id's top 32 bits are a Unix time (minutes before the real publish time)."""
    try:
        seconds = int(post_id) >> 32
    except (TypeError, ValueError):
        return ""
    if not 1_500_000_000 < seconds < datetime.now().timestamp() + 86_400:
        return ""
    return _ts(seconds)


def _text_hashtags(text: str) -> List[str]:
    out: List[str] = []
    for tag in _TEXT_TAG_RE.findall(text or ""):
        tag = tag.rstrip(".,!?;:)]}…")
        if len(tag) > 1 and tag not in out:
            out.append(tag)
    return out


def _content_hashtags(content_html: str) -> List[Tuple[str, str]]:
    """[(#name, hashtag id)] from the post body's <a class="l8editor-forum" …> tags."""
    out: List[Tuple[str, str]] = []
    for tag in _FORUM_TAG_RE.findall(content_html or ""):
        attrs = {k.lower(): html.unescape(v).strip() for k, v in _ATTR_RE.findall(tag)}
        name = attrs.get("data-name", "")
        if name and not name.startswith("#"):
            name = "#" + name
        pair = (name, attrs.get("data-id", ""))
        if name and pair not in out:
            out.append(pair)
    return out


def _auth_info(value) -> dict:
    """authInfo is a dict on post pages but a JSON string in feed items."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip().startswith("{"):
        try:
            return json.loads(value)
        except ValueError:
            return {}
    return {}


def post_url(user_link: str, post_id) -> str:
    """https://www.lemon8-app.com/@<user>/<post id> — the site's own canonical form.
    Any user name opens the post (a wrong one redirects to the author)."""
    user = urllib.parse.quote(str(user_link or "lemon8").lstrip("@"), safe="._-")
    return f"{SITE}/@{user}/{post_id}"


def _post_target(value) -> Optional[Tuple[str, str]]:
    """'https://www.lemon8-app.com/@user/7710…?region=th', '/@user/7710…' or a bare
    post id → (post id, user link or '')."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip().strip('"')
    if re.fullmatch(r"\d+\.0", text):          # an id read from Excel as a float string
        text = text[:-2]
    match = _POST_URL_RE.search(text)
    if match:
        return match.group(2), urllib.parse.unquote(match.group(1))
    if re.fullmatch(r"\d{15,20}", text):
        return text, ""
    return None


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
    "feed": "temp_lemon8_feed",
    "detail": "temp_lemon8_detail",
    "comment": "temp_lemon8_comment",
    "scan": "temp_lemon8_scan_summary",      # + temp_lemon8_scan_posts
}


def checkpoint_summary(kind: str) -> Optional[dict]:
    """What the 'feed' / 'detail' / 'comment' checkpoint holds, so a caller can offer to resume."""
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
        "posts": df["post_id"].nunique() if "post_id" in df.columns else len(df),
        "last_collected": df["collected_at"].max() if "collected_at" in df.columns else "",
    }
    if kind == "feed" and "feed" in df.columns:
        summary["feeds"] = df["feed"].value_counts().to_dict()
    if kind == "scan" and "brand" in df.columns:
        summary["brands"] = df["brand"].nunique()
    return summary


# ════════════════════════════════════════════════════════════════
# HTTP & page data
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
        path.write_text(text or "", encoding="utf-8")
        print(f"   📝 Response saved: {path}")
    except Exception:
        pass


def _is_block(status: int, text: str) -> bool:
    if status in (403, 429):
        return True
    body = text or ""
    if "%22loaderData%22" in body or body.lstrip().startswith("{"):
        return False   # the site's own page data / JSON
    low = body[:20000].lower()
    return any(mark in low for mark in _CHALLENGE_MARKS)


async def _request(url: str, what: str, params: Optional[dict] = None) -> Optional[requests.Response]:
    """One GET with retries for network / 5xx errors and a back-off on blocks.
    Raises _RunStopped after MAX_BLOCKS_PER_RUN blocks in one run."""
    global _blocks
    failures = 0
    while True:
        try:
            resp = await asyncio.to_thread(
                _http().request, "GET", url, params=params, timeout=REQUEST_TIMEOUT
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


def _bad_page(what: str, text: str, why: str) -> None:
    """A page without the site's data: save it, count it, stop if it keeps happening."""
    global _bad_pages
    _bad_pages += 1
    print(f"   ⚠️  {what}: {why} ({_bad_pages}/{MAX_BAD_PAGES_PER_RUN})")
    _dump_debug(f"no_data_{what}", text)
    if _bad_pages >= MAX_BAD_PAGES_PER_RUN:
        raise _RunStopped(f"the site's page data was missing {_bad_pages} times — "
                          f"the page layout may have changed (see {LOG_DIR})")


def _loader_data(page_html: str) -> Optional[dict]:
    """state.loaderData from the page's URL-encoded __remixContext script, with any
    streamed (deferred) parts — <script>{"fn":"r","args":[route, key, data]}</script> —
    filled in."""
    data = None
    deferred = []
    for match in _SCRIPT_RE.finditer(page_html or ""):
        body = match.group(1).strip()
        if data is None and body.startswith("%7B") and "%22loaderData%22" in body:
            try:
                ctx = json.loads(urllib.parse.unquote(body))
                data = (ctx.get("state") or {}).get("loaderData")
            except (ValueError, AttributeError):
                continue
        elif _DEFERRED_RE.match(body):
            try:
                args = json.loads(body).get("args") or []
            except ValueError:
                continue
            if len(args) >= 3 and isinstance(args[0], str) and isinstance(args[1], str):
                deferred.append(args[:3])
    if not isinstance(data, dict):
        return None
    for route, key, value in deferred:
        if isinstance(data.get(route), dict):
            data[route][key] = value
    return data


def _route(loader: Optional[dict], prefix: str) -> Optional[dict]:
    for key, value in (loader or {}).items():
        if key.startswith(prefix) and isinstance(value, dict):
            return value
    return None


def _pick(block: Optional[dict], prefix: str):
    for key, value in (block or {}).items():
        if key.startswith(prefix):
            return value
    return None


# ════════════════════════════════════════════════════════════════
# Feeds
# ════════════════════════════════════════════════════════════════
def feed_menu_text() -> str:
    return "\n".join(f"  {slug:<12} {name}" for slug, (_, name) in FEEDS.items())


def _resolve_feeds(inputs: Optional[List[str]]) -> List[str]:
    """'beauty', 'บิวตี้', '/feed/beauty?region=th' URLs or 'ALL' (every tab but
    สำหรับคุณ) → feed slugs. Nothing given = DEFAULT_FEEDS."""
    if not inputs:
        return list(DEFAULT_FEEDS)

    def norm(text: str) -> str:
        return re.sub(r"[\s_-]+", "", text).lower()

    lookup = {norm(slug): slug for slug in FEEDS}
    lookup.update({norm(name): slug for slug, (_, name) in FEEDS.items()})
    lookup[norm("การตกเเต่งบ้าน")] = "lifestyle"   # the site's own spelling
    out: List[str] = []
    for raw in inputs:
        text = str(raw).strip().strip('"')
        if not text:
            continue
        if text.upper() in ("ALL", "*"):
            out.extend(s for s in FEEDS if s != "foryou")
            continue
        match = _FEED_URL_RE.search(text)
        slug = lookup.get(norm(match.group(1) if match else text))
        if slug:
            out.append(slug)
        else:
            print(f"   ⚠️  Unknown feed '{text}' — skipped. Feeds on the site:\n{feed_menu_text()}")
    return list(dict.fromkeys(out))


def _feed_row(slug: str, rank: int, item: dict) -> dict:
    gid = str(item.get("groupId") or "")
    author = item.get("author") or {}
    link = str(author.get("linkName") or "")
    title = _plain_text(item.get("title"))
    preview = _plain_text(item.get("shortContent"))
    images = item.get("imageList") or []
    cover = (item.get("largeImage") or {}).get("url") or ((images[0] or {}).get("url") if images else "")
    return {
        "feed": slug,
        "feed_name": FEEDS.get(slug, ("", slug))[1],
        "rank": rank,
        "post_id": gid,
        "title": title,
        "text_preview": preview,
        "hashtags_in_preview": " ".join(_text_hashtags(f"{title} {preview}")),
        "post_type": str(item.get("articleClass") or ""),
        "likes": _num(item.get("articleLikes")),
        "image_count": len(images),
        "created_at_approx": _id_time(gid),
        "author_id": str(author.get("userId") or ""),
        "author_link": link,
        "author_name": _plain_text(author.get("nickName")),
        "author_verified_badge": bool(_auth_info(author.get("authInfo")).get("show_auth_symbol")),
        "author_bio": _plain_text(author.get("description")),
        "cover_url": cover or "",
        "post_url": post_url(link, gid),
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


async def _feed_first_page(slug: str) -> Optional[dict]:
    what = f"feed {slug} page 1"
    resp = await _request(f"{SITE}/feed/{slug}", what, params={"region": REGION})
    if resp is None:
        return None
    if resp.status_code == 404:
        print(f"   ⚠️  {what}: the site has no feed '{slug}' (HTTP 404).")
        return None
    block = _pick(_route(_loader_data(resp.text), _FEED_ROUTE), "$FeedData")
    if not isinstance(block, dict):
        _bad_page(what, resp.text, "no feed data on the page")
        return None
    return block


async def _feed_more(slug: str, cursor, page_no: int) -> Optional[dict]:
    what = f"feed {slug} page {page_no}"
    params = {
        "method": "stream-loadmore",
        "max_behot_time": cursor,
        "min_behot_time": "undefined",
        "_data": _FEED_ROUTE,
        "region": REGION,
    }
    resp = await _request(f"{SITE}/feed/{slug}", what, params=params)
    if resp is None:
        return None
    data = _json_body(resp)
    if data is None:
        _bad_page(what, resp.text, f"answer is not JSON (HTTP {resp.status_code})")
        return None
    block = _pick(data if isinstance(data, dict) else {}, "$Feed")
    if not isinstance(block, dict):
        _bad_page(what, resp.text, "no feed data in the answer")
        return None
    return block


async def _collect_feed(slug: str, max_posts: Optional[int], all_rows: List[dict],
                        prefix: str) -> int:
    """Page through one feed until max_posts new posts, the end, or a stale stretch.
    Appends rows to all_rows; returns how many posts this feed now has."""
    seen = {str(r.get("post_id")) for r in all_rows if r.get("feed") == slug}
    have = len(seen)
    if max_posts and have >= max_posts:
        print(f"   ⏭️  Already {have:,} post(s) — nothing to add.")
        return have

    block = await _feed_first_page(slug)
    stale = 0
    page_no = 1
    while block is not None:
        items = block.get("items") or []
        new = 0
        for item in items:
            gid = str((item or {}).get("groupId") or "")
            if not gid or gid in seen:
                continue
            seen.add(gid)
            new += 1
            have += 1
            all_rows.append(_feed_row(slug, have, item))
            if max_posts and have >= max_posts:
                break
        print(f"   📄 Page {page_no}: {len(items)} post(s), {new} new  (total {have:,})")
        if page_no % FEED_CHECKPOINT_PAGES == 0:
            _save_checkpoint(all_rows, prefix, FEED_DEDUPE_COLS, "auto")
        if max_posts and have >= max_posts:
            print(f"   ⏹️  Reached the limit of {max_posts:,} post(s).")
            break
        stale = 0 if new else stale + 1
        if stale >= FEED_STALE_PAGES:
            print(f"   ⏹️  {stale} pages in a row brought no new post — stopping this feed.")
            break
        cursor = block.get("maxBeHotTime")
        if block.get("hasMore") is False or cursor in (None, ""):
            print("   ⏹️  The site says there are no more posts.")
            break
        if page_no >= MAX_FEED_PAGES:
            print(f"   ⏹️  Safety stop at {MAX_FEED_PAGES:,} pages.")
            break
        await _human_delay(FEED_DELAY_MIN, FEED_DELAY_MAX)
        page_no += 1
        block = await _feed_more(slug, cursor, page_no)
    return have


async def run_feed_posts(
    feeds: Optional[List[str]] = None,
    max_posts_per_feed: Optional[int] = DEFAULT_MAX_POSTS_PER_FEED,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Posts from Lemon8 feed tabs (TH).

    feeds              : slugs ('beauty', 'skincare', …), Thai tab names ('บิวตี้'),
                         feed URLs, or 'ALL' (every tab except สำหรับคุณ);
                         nothing = DEFAULT_FEEDS (beauty)
    max_posts_per_feed : posts to collect per feed (None = until the feed stops
                         giving new posts — the feed is endless, so set a number)
    resume             : True = keep the checkpoint's posts and only top each feed up

    Rows: feed, feed_name, rank (order collected), post_id, title, text_preview,
    hashtags_in_preview, post_type, likes, image_count, created_at_approx,
    author_id, author_link, author_name, author_verified_badge, author_bio,
    cover_url, post_url, scraped_date, collected_at.
    """
    slugs = _resolve_feeds(feeds)
    if not slugs:
        print("❌ run_feed_posts: no feed could be resolved.")
        return pd.DataFrame()

    global _blocks, _bad_pages
    _blocks = _bad_pages = 0
    prefix = _CHECKPOINT_FILES["feed"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    limit = f"{max_posts_per_feed:,} post(s) each" if max_posts_per_feed else "no limit"

    print(f"\n🍋 Lemon8 — Feed posts  ({', '.join(slugs)}; {limit})")
    try:
        for i, slug in enumerate(slugs, 1):
            print(f"\n📰 [{i}/{len(slugs)}] {slug} ({FEEDS[slug][1]})")
            await _collect_feed(slug, max_posts_per_feed, all_rows, prefix)
            _save_checkpoint(all_rows, prefix, FEED_DEDUPE_COLS, "auto")
            if i < len(slugs):
                await _human_delay(FEED_PAUSE_MIN, FEED_PAUSE_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, FEED_DEDUPE_COLS, "final")
    return _save_final(all_rows, "lemon8_feed", FEED_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Post detail
# ════════════════════════════════════════════════════════════════
def _detail_row(pid: str, route: dict, art: dict) -> dict:
    author = art.get("author") or {}
    user = _pick(route, "$UserDetail") or {}
    gpt = _pick(route, "$ArticleGPTInfo") or {}
    content_html = art.get("content") or ""
    tags = _content_hashtags(content_html)
    ocr = [t for t in (_plain_text(x).replace("\n", " ") for x in art.get("ocrText") or []) if t]
    images = art.get("imageList") or []
    views = _num(art.get("readCount"))
    likes = _num(art.get("diggCount"))
    saves = _num(art.get("favoriteCount"))
    comments = _num(art.get("commentCount"))
    engagement = (round(((likes or 0) + (saves or 0) + (comments or 0)) / views, 4)
                  if views else None)
    link = str(author.get("linkName") or user.get("linkName") or "")
    followers = user.get("followerCount") if user else None
    return {
        "post_id": pid,
        "status": "ok",
        "title": _plain_text(art.get("title")),
        "content": _clean_text(content_html),
        "hashtags": " ".join(name for name, _ in tags),
        "hashtag_ids": " ".join(tag_id for _, tag_id in tags if tag_id),
        "post_type": str(art.get("articleClass") or ""),
        "publish_time": _ts(art.get("publishTime")),
        "views": views,
        "likes": likes,
        "saves": saves,
        "comments": comments,
        "engagement_rate": engagement,
        "image_count": len(images),
        "image_text_ocr": " || ".join(ocr),
        "ai_title": _plain_text((gpt or {}).get("title")),
        "ai_summary": _plain_text((gpt or {}).get("description")),
        "post_region": str(art.get("articleRegion") or ""),
        "author_id": str(author.get("userId") or user.get("userId") or ""),
        "author_link": link,
        "author_name": _plain_text(author.get("nickName") or user.get("nickName")),
        "author_followers": _num(followers if followers is not None else author.get("followerCount")),
        "author_posts": _num(user.get("postCount")),
        "author_total_likes": _num(user.get("dugCount")),
        "author_total_saves": _num(user.get("favoredCount")),
        "author_verified_badge": bool(_auth_info(author.get("authInfo")).get("showAuthSymbol")),
        "author_bio": _plain_text(user.get("description")),
        "cover_url": ((images[0] or {}).get("url") if images else "") or "",
        "post_url": post_url(link, pid),
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


def _unavailable_row(pid: str, link: str, reason: str) -> dict:
    return {
        "post_id": pid,
        "status": f"unavailable ({reason})" if reason else "unavailable",
        "post_url": post_url(link, pid),
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


def _targets_from_input(post_urls: Optional[List[str]],
                        df_posts: Optional[pd.DataFrame]) -> Dict[str, dict]:
    """{post id: {'link': user link, 'title': …, 'comments': …}} in first-seen order,
    from post URLs / ids and / or a dataframe with a post_url, product_url or post_id
    column (title / comments are read when the dataframe has them)."""
    targets: Dict[str, dict] = {}
    if df_posts is not None and not df_posts.empty:
        cols = [c for c in ("post_url", "product_url", "post_id") if c in df_posts.columns]
        for row in df_posts.to_dict(orient="records"):
            found = next((t for t in (_post_target(row.get(c)) for c in cols) if t), None)
            if found and found[0] not in targets:
                link = row.get("author_link")
                title = row.get("title")
                targets[found[0]] = {
                    "link": found[1] or (str(link) if isinstance(link, str) else ""),
                    "title": _plain_text(title) if isinstance(title, str) else "",
                    "comments": _num(row.get("comments")) if "comments" in row and not pd.isna(row.get("comments")) else None,
                }
    for value in post_urls or []:
        found = _post_target(value)
        if not found:
            print(f"   ⚠️  Skipping — not a Lemon8 post URL / id: {value}")
            continue
        targets.setdefault(found[0], {"link": found[1], "title": "", "comments": None})
    return targets


async def run_post_detail(
    post_urls: Optional[List[str]] = None,
    df_posts: Optional[pd.DataFrame] = None,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Full detail per post: text, hashtags, publish time, views, likes, saves,
    comment count, engagement rate, text read from the images (OCR), the site's
    AI title / summary, and the author's followers / posts / total likes.

    post_urls / df_posts : either or both; URLs like
                           https://www.lemon8-app.com/@user/7710501473062339073
                           or bare post ids; df needs post_url, product_url or post_id
    resume               : True = start from the checkpoint and skip posts in it
    """
    targets = _targets_from_input(post_urls, df_posts)
    if not targets:
        print("❌ run_post_detail: no Lemon8 post URLs / ids provided.")
        return pd.DataFrame()

    global _blocks, _bad_pages
    _blocks = _bad_pages = 0
    prefix = _CHECKPOINT_FILES["detail"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    done = {str(r.get("post_id")) for r in all_rows}
    todo = [pid for pid in targets if pid not in done]
    minutes = len(todo) * (DETAIL_DELAY_MIN + DETAIL_DELAY_MAX + 1.0) / 2 / 60

    print(f"\n📝 Lemon8 — Post detail  ({len(todo):,} to fetch, "
          f"{len(targets) - len(todo):,} already done, ~{minutes:.0f} min)")
    try:
        for i, pid in enumerate(todo, 1):
            link = targets[pid].get("link") or ""
            what = f"post {pid}"
            resp = await _request(post_url(link, pid), what, params={"region": REGION})
            if resp is None:
                print(f"   ⚠️  [{i}/{len(todo)}] {pid}: no answer — skipped.")
            else:
                route = _route(_loader_data(resp.text), _POST_ROUTE_PREFIX)
                art = _pick(route, "$ArticleDetail")
                if not isinstance(art, dict):
                    _bad_page(what, resp.text, f"no post data on the page (HTTP {resp.status_code})")
                elif art.get("unavailableReason") or resp.status_code == 404 or not (
                        art.get("title") or art.get("content") or art.get("imageList")):
                    reason = str(art.get("unavailableReason") or f"HTTP {resp.status_code}")
                    all_rows.append(_unavailable_row(pid, link, reason))
                    print(f"   ⚠️  [{i}/{len(todo)}] {pid}: post unavailable ({reason}).")
                else:
                    row = _detail_row(pid, route, art)
                    all_rows.append(row)
                    print(f"   ✅ [{i}/{len(todo)}] {_short(row['title'] or row['content'], 55)}  "
                          f"views {row['views'] or 0:,} · likes {row['likes'] or 0:,} · "
                          f"saves {row['saves'] or 0:,} · {row['publish_time']}")
            if i % CHECKPOINT_EVERY == 0:
                _save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "auto")
            if i < len(todo):
                await _human_delay(DETAIL_DELAY_MIN, DETAIL_DELAY_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, DETAIL_DEDUPE_COLS, "final")
    return _save_final(all_rows, "lemon8_post_detail", DETAIL_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Comments
# ════════════════════════════════════════════════════════════════
def _comment_row(post: dict, c: dict, no: int, parent: str = "") -> dict:
    author = c.get("author") or {}
    uid = str(author.get("userId") or "")
    return {
        "post_id": post["post_id"],
        "post_title": post["title"],
        "comment_no": no,
        "comment_id": str(c.get("commentId") or ""),
        "is_reply": bool(parent),
        "parent_comment_id": parent,
        "reply_to_id": str(c.get("replyToReplyId") or ""),
        "comment": _plain_text(c.get("text")),
        "likes": _num(c.get("diggCount")),
        "reply_count": None if parent else _num(c.get("replyCount")) or 0,
        "image_count": len(c.get("imageList") or []),
        "comment_time": _ts(c.get("createTime")),
        "commenter_id": uid,
        "commenter_link": str(author.get("linkName") or ""),
        "commenter_name": _plain_text(author.get("nickName")),
        "is_post_author": bool(uid) and uid == post["author_id"],
        "post_url": post["post_url"],
        "collected_at": _collected_at(),
    }


async def _comment_call(post: dict, params: dict, what: str) -> Optional[dict]:
    """One load-more call on the post's URL → the "$Article…" block of the answer."""
    resp = await _request(post["post_url"], what,
                          params={**params, "_data": _POST_ROUTE, "region": REGION})
    if resp is None:
        return None
    data = _json_body(resp)
    block = _pick(data if isinstance(data, dict) else {}, "$Article")
    if not isinstance(block, dict):
        _bad_page(what, resp.text, f"no comment data in the answer (HTTP {resp.status_code})")
        return None
    return block


async def _replies(post: dict, comment_id: str, room: Optional[int]) -> List[dict]:
    """Every reply of one comment (up to `room`), in the site's order (newest first, Nov 2026)."""
    out: List[dict] = []
    seen = set()
    offset = 0
    for _ in range(MAX_REPLY_PAGES):
        await _human_delay(COMMENT_DELAY_MIN, COMMENT_DELAY_MAX)
        block = await _comment_call(
            post, {"method": "comment-detail", "media_id": post["author_id"],
                   "comment_id": comment_id, "offset": offset},
            f"replies {comment_id}")
        if block is None:
            break
        items = block.get("replies") or block.get("items") or []
        new = [r for r in items if str(r.get("commentId") or "") not in seen]
        seen.update(str(r.get("commentId") or "") for r in new)
        out.extend(new)
        if (room and len(out) >= room) or not block.get("hasMore") or not new:
            break
        cursor = block.get("cursor")
        offset = cursor if cursor not in (None, "") else offset + len(items)
    return out[:room] if room else out


async def _post_comments(pid: str, target: dict, max_rows: Optional[int],
                         with_replies: bool) -> Tuple[List[dict], str]:
    """(rows, note) for one post: its page first (author id, first 2 comments), then
    2 more comments per call; each comment's replies right after it."""
    what = f"post {pid}"
    resp = await _request(post_url(target.get("link"), pid), what, params={"region": REGION})
    if resp is None:
        return [], "no answer"
    route = _route(_loader_data(resp.text), _POST_ROUTE_PREFIX)
    art = _pick(route, "$ArticleDetail")
    if not isinstance(art, dict):
        _bad_page(what, resp.text, f"no post data on the page (HTTP {resp.status_code})")
        return [], "no post data"
    if art.get("unavailableReason") or resp.status_code == 404:
        return [], f"post unavailable ({art.get('unavailableReason') or resp.status_code})"

    author = art.get("author") or {}
    post = {
        "post_id": pid,
        "title": _plain_text(art.get("title")) or target.get("title") or "",
        "author_id": str(author.get("userId") or ""),
        "post_url": post_url(author.get("linkName") or target.get("link"), pid),
    }
    shown = _num(art.get("commentCount")) or 0
    block = _pick(route, "$ArticleComments") or {}
    rows: List[dict] = []
    seen = set()
    page_no = 1

    def full() -> bool:
        return bool(max_rows) and len(rows) >= max_rows

    while True:
        new = 0
        for c in block.get("items") or []:
            cid = str(c.get("commentId") or "")
            if not cid or cid in seen:
                continue
            seen.add(cid)
            new += 1
            rows.append(_comment_row(post, c, len(rows) + 1))
            if full():
                break
            if with_replies and (_num(c.get("replyCount")) or 0) > 0 and post["author_id"]:
                room = (max_rows - len(rows)) if max_rows else None
                for r in await _replies(post, cid, room):
                    rows.append(_comment_row(post, r, len(rows) + 1, parent=cid))
                if full():
                    break
        if full():
            return rows[:max_rows], f"limit {max_rows} reached ({shown:,} on the post)"
        cursor = block.get("cursor")
        if not block.get("hasMore") or cursor in (None, "") or not post["author_id"]:
            break
        if page_no > 1 and not new:
            break   # the site keeps answering with comments we already have
        if page_no >= MAX_COMMENT_PAGES:
            print(f"   ⏹️  Safety stop at {MAX_COMMENT_PAGES:,} comment pages.")
            break
        await _human_delay(COMMENT_DELAY_MIN, COMMENT_DELAY_MAX)
        page_no += 1
        block = await _comment_call(
            post, {"method": "comment-loadmore", "media_id": post["author_id"], "offset": cursor},
            f"comments {pid} page {page_no}")
        if block is None:
            break
    return rows, f"{shown:,} on the post"


async def run_post_comments(
    post_urls: Optional[List[str]] = None,
    df_posts: Optional[pd.DataFrame] = None,
    max_comments_per_post: Optional[int] = DEFAULT_MAX_COMMENTS_PER_POST,
    include_replies: bool = True,
    resume: Optional[bool] = None,
    skip_no_comments: bool = True,
) -> pd.DataFrame:
    """
    Comments (and their replies) per post.

    post_urls / df_posts  : either or both; a detail file (action 3) lets posts with
                            0 comments be skipped without a call
    max_comments_per_post : comment + reply rows per post (None = all). The site gives
                            2 comments per call (~1.5 s), so 100 rows ≈ 1–2 min a post
    include_replies       : also open each comment's replies (one more call per comment
                            that has any); replies follow their comment in the rows
    resume                : True = start from the checkpoint and skip posts in it

    Rows: post_id, post_title, comment_no, comment_id, is_reply, parent_comment_id,
    reply_to_id, comment, likes, reply_count, image_count, comment_time,
    commenter_id, commenter_link, commenter_name, is_post_author, post_url, collected_at.
    """
    targets = _targets_from_input(post_urls, df_posts)
    if not targets:
        print("❌ run_post_comments: no Lemon8 post URLs / ids provided.")
        return pd.DataFrame()
    if skip_no_comments:
        empty = [pid for pid, t in targets.items() if t.get("comments") == 0]
        if empty:
            print(f"   ℹ️  {len(empty):,} post(s) show 0 comments — skipped "
                  f"({len(targets) - len(empty):,} left).")
            targets = {pid: t for pid, t in targets.items() if t.get("comments") != 0}

    global _blocks, _bad_pages
    _blocks = _bad_pages = 0
    prefix = _CHECKPOINT_FILES["comment"]
    all_rows: List[dict] = _load_backup(prefix, enabled=resume)
    done = {str(r.get("post_id")) for r in all_rows}
    todo = [pid for pid in targets if pid not in done]
    cap = f"up to {max_comments_per_post:,} rows a post" if max_comments_per_post else "every comment"
    replies = "with replies" if include_replies else "no replies"

    print(f"\n💬 Lemon8 — Comments  ({len(todo):,} post(s) to fetch, {cap}, {replies})")
    try:
        for i, pid in enumerate(todo, 1):
            rows, note = await _post_comments(pid, targets[pid], max_comments_per_post, include_replies)
            all_rows.extend(rows)
            n_replies = sum(1 for r in rows if r["is_reply"])
            title = (rows[0]["post_title"] if rows else targets[pid].get("title")) or pid
            print(f"   ✅ [{i}/{len(todo)}] {_short(title, 50)}  →  {len(rows) - n_replies} comment(s) "
                  f"+ {n_replies} repl(ies)  ({note})")
            if i % CHECKPOINT_EVERY == 0:
                _save_checkpoint(all_rows, prefix, COMMENT_DEDUPE_COLS, "auto")
            if i < len(todo):
                await _human_delay(DETAIL_DELAY_MIN, DETAIL_DELAY_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(all_rows, prefix, COMMENT_DEDUPE_COLS, "final")
    return _save_final(all_rows, "lemon8_comments", COMMENT_DEDUPE_COLS)


# ════════════════════════════════════════════════════════════════
# Brand / keyword scan (hashtags + the site's keyword page)
# ════════════════════════════════════════════════════════════════
_NAME_SPLIT_RE = re.compile(r"\s*[|,;/\n]\s*")


def _norm_name(text) -> str:
    """'Faris by Naris' → 'farisbynaris' — for matching names inside post text."""
    return re.sub(r"[\s'’.\-&!+_#]+", "", str(text or "")).lower()


def _tag_variants(name: str) -> List[str]:
    """Hashtag spellings to try for one name: lower case, no spaces (hashtags have none,
    and /topic/ is case-sensitive), then also without punctuation."""
    base = str(name or "").strip().lstrip("#").lower()
    out: List[str] = []
    for v in (re.sub(r"\s+", "", base), _norm_name(base)):
        if v and v not in out:
            out.append(v)
    return out


def _brand_entry(label: str, names: List[str], extra: Optional[dict] = None) -> Optional[dict]:
    clean = []
    for n in [label] + list(names):
        n = str(n or "").strip().strip('"').lstrip("#").strip()
        if n and n.lower() not in ("nan", "none") and n.lower() not in (c.lower() for c in clean):
            clean.append(n)
    if not clean:
        return None
    return {"brand": clean[0], "names": clean, "extra": extra or {}}


def read_brand_file(path: str) -> List[dict]:
    """Brand entries from brand_master.xlsx (sheet 'brands': brand, keyword_en, keyword_th,
    aliases, search_risk) or any .xlsx / .csv with a brand / keyword / name column.
    Several names in one cell can be separated by | , ; or new lines."""
    p = Path(str(path).strip().strip('"').strip("'"))
    if p.suffix.lower() in (".xlsx", ".xls"):
        book = pd.ExcelFile(p)
        sheet = "brands" if "brands" in book.sheet_names else book.sheet_names[0]
        df = pd.read_excel(book, sheet, dtype=str)
    else:
        df = pd.read_csv(p, dtype=str)
    cols = {c.lower().strip(): c for c in df.columns}
    label_col = next((cols[c] for c in ("brand", "keyword", "name", "brand_name") if c in cols), None)
    if label_col is None:
        raise ValueError(f"{p.name}: no brand / keyword / name column (found {list(df.columns)})")
    name_cols = [cols[c] for c in ("keyword_en", "keyword_th", "aliases") if c in cols]
    entries: List[dict] = []
    for row in df.to_dict(orient="records"):
        names: List[str] = []
        for c in name_cols:
            if isinstance(row.get(c), str):
                names.extend(x for x in _NAME_SPLIT_RE.split(row[c]) if x)
        risk = row.get(cols["search_risk"]) if "search_risk" in cols else None
        extra = {"search_risk": risk.strip()} if isinstance(risk, str) and risk.strip() else {}
        entry = _brand_entry(row.get(label_col), names, extra)
        if entry:
            entries.append(entry)
    return entries


def _resolve_scan_inputs(keywords: Optional[List[str]], brands_file: Optional[str]) -> List[dict]:
    """Typed keywords ('mistine|มิสทีน' = one brand with two names) and / or a brand file."""
    entries: List[dict] = []
    for raw in keywords or []:
        parts = [x for x in re.split(r"\s*\|\s*", str(raw).strip()) if x]
        entry = _brand_entry(parts[0], parts[1:]) if parts else None
        if entry:
            entries.append(entry)
    if brands_file:
        entries.extend(read_brand_file(brands_file))
    unique: Dict[str, dict] = {}
    for e in entries:
        unique.setdefault(e["brand"].lower(), e)
    return list(unique.values())


def _scan_post_row(brand: dict, via: str, item: dict) -> dict:
    """One post found for a brand — hashtag / keyword-page items share the feed's shape;
    search ('discover') items wrap it as {'article': …, 'author': …} with more stats."""
    art = item.get("article") if isinstance(item.get("article"), dict) else item
    author = item.get("author") if isinstance(item.get("author"), dict) else (art.get("author") or {})
    if not isinstance(author, dict):
        author = {}
    gid = str(art.get("groupId") or "")
    title = _plain_text(art.get("title"))
    preview = _plain_text(art.get("shortContent"))
    ocr_raw = art.get("ocrText") or art.get("ocrTextArr") or []
    ocr = [t for t in (_plain_text(x).replace("\n", " ") for x in ocr_raw) if t]
    images = art.get("imageList") or []
    cover = (art.get("largeImage") or {}).get("url") or ((images[0] or {}).get("url") if images else "")
    link = str(author.get("linkName") or "")
    likes = _num(art.get("diggCount")) if art.get("diggCount") is not None else _num(art.get("articleLikes"))
    text = _norm_name(" ".join([title, preview, " ".join(ocr)]))
    mentions = via.startswith("hashtag") or any(
        len(n) >= 3 and n in text for n in (_norm_name(x) for x in brand["names"]))
    return {
        "brand": brand["brand"],
        "post_id": gid,
        "found_via": via,
        "mentions_brand": mentions,
        "title": title,
        "text_preview": preview,
        "post_type": str(art.get("articleClass") or ""),
        "likes": likes,
        "views": _num(art.get("readCount")),
        "saves": _num(art.get("favoriteCount")),
        "comments": _num(art.get("commentCount")),
        "publish_time": _ts(art.get("publishTime")),
        "created_at_approx": _id_time(gid),
        "image_text_ocr": " || ".join(ocr),
        "author_id": str(author.get("userId") or ""),
        "author_link": link,
        "author_name": _plain_text(author.get("nickName")),
        "author_followers": _num(author.get("followerCount")) or None,
        "cover_url": cover or "",
        "post_url": post_url(link, gid),
        "scraped_date": _scraped_date(),
        "collected_at": _collected_at(),
    }


async def _hashtag_page(tag: str) -> Optional[dict]:
    """/topic/<tag> → {'tag', 'id', 'url', 'info', 'recent', 'popular', 'related'} or None (no hashtag)."""
    what = f"hashtag #{tag}"
    resp = await _request(f"{SITE}/topic/{urllib.parse.quote(tag)}", what, params={"region": REGION})
    if resp is None:
        return None
    route = _route(_loader_data(resp.text), "routes/topic.")
    if route is None:
        if resp.status_code != 404:
            _bad_page(what, resp.text, f"no hashtag data on the page (HTTP {resp.status_code})")
        return None
    info = _pick(route, "$HashtagInfo")
    if resp.status_code == 404 or not isinstance(info, dict) or not info.get("id"):
        return None
    related = _pick(route, "$HashtagRelated") or {}
    return {
        "tag": tag,
        "name": _plain_text(info.get("name")) or tag,
        "id": str(info.get("id")),
        "url": f"{SITE}/topic/{info.get('id')}",
        "info": info,
        "recent": _pick(route, "$HashtagRecentPost") or {},
        "popular": _pick(route, "$HashtagPopularPost") or {},
        "related": [_plain_text(x.get("topicName")) for x in related.get("items") or [] if x.get("topicName")],
    }


async def _hashtag_recent(page: dict, since: datetime) -> Tuple[List[dict], bool]:
    """Newest-first posts of a hashtag back to `since` (by the post id's time).
    Returns (items, capped) — capped = MAX_RECENT_PAGES hit before reaching `since`."""
    since_s = since.timestamp()

    def when(item) -> float:
        try:
            return int(item.get("groupId")) >> 32
        except (TypeError, ValueError):
            return 0

    block = page["recent"]
    items = list(block.get("items") or [])
    pages = 1
    capped = False
    session_id = block.get("sessionImprId")
    while items and when(items[-1]) >= since_s and block.get("hasMore"):
        if pages >= MAX_RECENT_PAGES:
            capped = True
            break
        await _human_delay(SCAN_DELAY_MIN, SCAN_DELAY_MAX)
        pages += 1
        what = f"hashtag #{page['tag']} recent page {pages}"
        params = {
            "region": REGION,
            "method": "hashtag-post-load-more",
            "_data": "routes/topic.$hashtag_id",
            "session_impr_id": session_id,
            "max_behot_time": block.get("maxBehotTime"),
            "min_behot_time": block.get("minBehotTime"),
        }
        resp = await _request(page["url"], what, params=params)
        data = _json_body(resp) if resp is not None else None
        nxt = _pick(data if isinstance(data, dict) else {}, "$Hashtag")
        if not isinstance(nxt, dict):
            if resp is not None:
                _bad_page(what, resp.text, f"no posts in the answer (HTTP {resp.status_code})")
            break
        have = {x.get("groupId") for x in items}
        new = [i for i in nxt.get("items") or [] if i.get("groupId") not in have]
        if not new:
            break
        items.extend(new)
        block = nxt
        session_id = nxt.get("sessionImprId") or session_id
    return [i for i in items if when(i) >= since_s], capped


async def _keyword_page(keyword: str) -> dict:
    """/discover/<keyword> → {'kind': 'experience' | 'search' | 'none', 'url', 'title',
    'reads', 'likes', 'comments', 'posts': [(via, item)]}."""
    what = f"keyword '{keyword}'"
    out = {"kind": "none", "url": "", "title": "", "reads": None, "likes": None, "comments": None, "posts": []}
    resp = await _request(f"{SITE}/discover/{urllib.parse.quote(keyword)}", what, params={"region": REGION})
    if resp is None:
        return out
    out["url"] = str(getattr(resp, "url", "") or "").split("?")[0]
    loader = _loader_data(resp.text)
    if loader is None:
        if resp.status_code != 404:
            _bad_page(what, resp.text, f"no page data (HTTP {resp.status_code})")
        return out
    exp = _route(loader, "routes/experience.")
    if exp is not None:
        ans = _pick(exp, "$ExperienceGPTAnswer") or {}
        rel = _pick(exp, "$ExperienceRelatedPost") or {}
        title = _plain_text(ans.get("aigcTitle"))
        out.update({
            "kind": "experience",
            "title": title if title and title.lower() != "sorry" else _plain_text(ans.get("question")),
            "reads": _num(ans.get("readCount")),
            "likes": _num(ans.get("diggCount")),
            "comments": _num(ans.get("commentCount")),
            "posts": [("keyword page", i) for i in ans.get("articleInfoList") or [] if isinstance(i, dict)]
                     + [("keyword page (related)", i) for i in rel.get("items") or [] if isinstance(i, dict)],
        })
        return out
    data = _pick(_route(loader, "routes/discover."), "$DiscoverData") or {}
    arts = [i for i in ((data.get("article_v2") or {}).get("items") or []) if isinstance(i, dict)]
    if arts:
        out.update({"kind": "search", "posts": [("search", i) for i in arts]})
    return out


async def _scan_brand(brand: dict, days: int, use_hashtags: bool, use_search: bool) -> Tuple[dict, List[dict]]:
    since = datetime.now(TZ_THAI) - timedelta(days=days)
    posts: Dict[str, dict] = {}

    def add(via: str, item: dict):
        row = _scan_post_row(brand, via, item)
        if not row["post_id"]:
            return
        if row["post_id"] in posts:
            old = posts[row["post_id"]]
            if via not in old["found_via"].split(" | "):
                old["found_via"] += f" | {via}"
            for k, v in row.items():   # search rows carry views / saves / OCR the others lack
                if old.get(k) in (None, "") and v not in (None, ""):
                    old[k] = v
            old["mentions_brand"] = old["mentions_brand"] or row["mentions_brand"]
        else:
            posts[row["post_id"]] = row

    found_tags: List[dict] = []
    recent_count = 0
    recent_capped = False
    latest = ""
    calls = 0
    if use_hashtags:
        tried = []
        for name in brand["names"]:
            for tag in _tag_variants(name):
                if tag in tried:
                    continue
                tried.append(tag)
                if calls:
                    await _human_delay(SCAN_DELAY_MIN, SCAN_DELAY_MAX)
                calls += 1
                page = await _hashtag_page(tag)
                if page is None or page["id"] in {t["id"] for t in found_tags}:
                    continue
                found_tags.append(page)
                recent, capped = await _hashtag_recent(page, since)
                recent_capped = recent_capped or capped
                recent_count += sum(1 for i in recent if str(i.get("groupId")) not in posts)
                for item in recent:
                    add(f"hashtag #{page['name']} (recent)", item)
                for item in page["popular"].get("items") or []:
                    add(f"hashtag #{page['name']} (popular)", item)
                if recent:
                    newest = _id_time(recent[0].get("groupId"))
                    latest = max(latest, newest)
    pages: List[dict] = []
    if use_search:
        for name in brand["names"]:
            if calls:
                await _human_delay(SCAN_DELAY_MIN, SCAN_DELAY_MAX)
            calls += 1
            kp = await _keyword_page(name)
            kp["keyword"] = name
            pages.append(kp)
            for via, item in kp["posts"]:
                add(f"{via}: {name}", item)
            if kp["kind"] == "experience":
                break   # one AI page per brand is enough; it already spans the brand's names

    best = max(found_tags, key=lambda t: _num(t["info"].get("views_count")) or 0, default=None)
    kp = next((p for p in pages if p["kind"] == "experience"), None) or next(
        (p for p in pages if p["kind"] == "search"), None)
    rows = list(posts.values())
    summary = {
        "brand": brand["brand"],
        "names_tried": " | ".join(brand["names"]),
        "search_risk": brand["extra"].get("search_risk") or "",
        "hashtags_found": " | ".join(
            f"#{t['name']} ({int(_num(t['info'].get('views_count')) or 0):,} views)" for t in found_tags),
        "hashtag": f"#{best['name']}" if best else "",
        "hashtag_id": best["id"] if best else "",
        "hashtag_views_total": sum(int(_num(t["info"].get("views_count")) or 0) for t in found_tags)
                               if found_tags else None,
        "hashtag_followers_total": sum(int(_num(t["info"].get("follower_count")) or 0) for t in found_tags)
                                   if found_tags else None,
        f"hashtag_posts_last_{days}d": recent_count if found_tags else None,
        "hashtag_count_capped": recent_capped,
        "hashtag_latest_post": latest,
        "related_hashtags": " | ".join(dict.fromkeys(r for t in found_tags for r in t["related"])),
        "keyword_page": kp["kind"] if kp else ("none" if use_search else ""),
        "keyword_page_title": kp["title"] if kp else "",
        "keyword_page_reads": kp["reads"] if kp else None,
        "keyword_page_likes": kp["likes"] if kp else None,
        "keyword_page_comments": kp["comments"] if kp else None,
        "keyword_page_posts": len(kp["posts"]) if kp else 0,
        "posts_found": len(rows),
        "posts_mentioning_brand": sum(1 for r in rows if r["mentions_brand"]),
        "hashtag_url": best["url"] if best else "",
        "keyword_url": kp["url"] if kp else "",
        "collected_at": _collected_at(),
    }
    return summary, rows


def _save_scan(summary_rows: List[dict], post_rows: List[dict]) -> pd.DataFrame:
    """One .xlsx with 'summary' (one row per brand) and 'posts' sheets; returns the posts."""
    if not summary_rows:
        print("   ⚠️  No data to save: lemon8_keyword_scan")
        return pd.DataFrame()
    summary = _sanitize_for_excel(pd.DataFrame(summary_rows).drop_duplicates(subset=["brand"]))
    posts = _sanitize_for_excel(pd.DataFrame(post_rows).drop_duplicates(subset=SCAN_DEDUPE_COLS)) \
        if post_rows else pd.DataFrame(columns=["brand", "post_id", "post_url"])
    xlsx = Path(OUTPUT_DIR) / f"lemon8_keyword_scan_{_make_timestamp()}.xlsx"
    with pd.ExcelWriter(xlsx, engine="openpyxl") as writer:
        summary.to_excel(writer, sheet_name="summary", index=False)
        posts.to_excel(writer, sheet_name="posts", index=False)
    print("\n" + "=" * 60)
    print("✅ FINAL FILE SAVED : lemon8_keyword_scan")
    print(f"📊 Brands / keywords: {len(summary):,}   Posts: {len(posts):,}")
    print(f"💾 XLSX             : {xlsx}  (sheets: summary, posts)")
    print("=" * 60)
    return posts


async def run_keyword_scan(
    keywords: Optional[List[str]] = None,
    brands_file: Optional[str] = None,
    days: int = DEFAULT_SCAN_DAYS,
    use_hashtags: bool = True,
    use_search: bool = True,
    max_brands: Optional[int] = None,
    resume: Optional[bool] = None,
) -> pd.DataFrame:
    """
    Brand / keyword buzz on Lemon8 TH.

    keywords     : brand names or topics; 'mistine|มิสทีน' = one brand with two names
    brands_file  : brand_master.xlsx (sheet 'brands': brand + keyword_en / keyword_th /
                   aliases) or any .xlsx / .csv with a brand / keyword / name column
    days         : hashtag posts this many days back are kept and counted
    use_hashtags : try #<name> for every name (lower case, no spaces)
    use_search   : open the site's keyword page for each name (search results, or
                   its AI "experience" page when there is one)
    max_brands   : brands to scan in this run (None = all; resume continues)

    Saves lemon8_keyword_scan_<time>.xlsx with a 'summary' sheet (one row per brand:
    hashtags found + all-time views, posts in the last `days`, keyword page totals,
    posts found) and a 'posts' sheet; returns the posts (post_id / post_url / likes,
    so actions 3 and 4 can follow). mentions_brand = found through the hashtag, or
    a name appears in the title / preview / image text (search results can be
    off-topic for short or common names).
    """
    try:
        brands = _resolve_scan_inputs(keywords, brands_file)
    except Exception as e:
        print(f"❌ run_keyword_scan: could not read the brand file — {e}")
        return pd.DataFrame()
    if not brands:
        print("❌ run_keyword_scan: no keywords / brands given.")
        return pd.DataFrame()

    global _blocks, _bad_pages
    _blocks = _bad_pages = 0
    sum_prefix, post_prefix = _CHECKPOINT_FILES["scan"], "temp_lemon8_scan_posts"
    summary_rows: List[dict] = _load_backup(sum_prefix, enabled=resume)
    post_rows: List[dict] = _load_backup(post_prefix, enabled=resume) if summary_rows else []
    done = {str(r.get("brand")).lower() for r in summary_rows}
    todo = [b for b in brands if b["brand"].lower() not in done]
    if max_brands:
        todo = todo[:max_brands]
    parts = (["hashtags"] if use_hashtags else []) + (["keyword pages"] if use_search else [])
    print(f"\n🔎 Lemon8 — Keyword / brand scan  ({len(todo):,} to scan, {len(brands) - len(todo):,} "
          f"skipped/done; {' + '.join(parts)}; hashtag posts from the last {days} days)")
    try:
        for i, brand in enumerate(todo, 1):
            summary, rows = await _scan_brand(brand, days, use_hashtags, use_search)
            summary_rows.append(summary)
            post_rows.extend(rows)
            views = summary["hashtag_views_total"]
            print(f"   ✅ [{i}/{len(todo)}] {brand['brand'][:30]:<30} "
                  f"{summary['hashtags_found'] or 'no hashtag'}"
                  + (f" · {summary[f'hashtag_posts_last_{days}d']} post(s)/{days}d" if views is not None else "")
                  + f" · keyword page: {summary['keyword_page'] or '-'}"
                  + f" · {len(rows)} post(s) found")
            if i % 10 == 0:
                _save_checkpoint(summary_rows, sum_prefix, ["brand"], "auto")
                _save_checkpoint(post_rows, post_prefix, SCAN_DEDUPE_COLS, "auto")
            if i < len(todo):
                await _human_delay(SCAN_DELAY_MIN, SCAN_DELAY_MAX)
    except _RunStopped as e:
        print(f"\n🛑 Stopped: {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by unexpected error — saving what was collected: {_where(e)}")

    _save_checkpoint(summary_rows, sum_prefix, ["brand"], "final")
    _save_checkpoint(post_rows, post_prefix, SCAN_DEDUPE_COLS, "final")
    return _save_scan(summary_rows, post_rows)


# ════════════════════════════════════════════════════════════════
# Command line
# ════════════════════════════════════════════════════════════════
def _cli() -> None:
    import argparse
    parser = argparse.ArgumentParser(description="Lemon8 (lemon8-app.com, TH) feed / post scraper")
    parser.add_argument("--feeds", default="",
                        help="feed slugs / Thai names / URLs or ALL, comma separated "
                             f"(default: {','.join(DEFAULT_FEEDS)})")
    parser.add_argument("--max", type=int, default=DEFAULT_MAX_POSTS_PER_FEED,
                        help=f"posts per feed (default {DEFAULT_MAX_POSTS_PER_FEED})")
    parser.add_argument("--detail", type=int, default=0,
                        help="also fetch details for the N most-liked feed posts (-1 = all)")
    parser.add_argument("--comments", type=int, default=0,
                        help="also fetch comments for N posts (-1 = all; most commented first "
                             "when details were fetched, else most liked)")
    parser.add_argument("--max-comments", type=int, default=DEFAULT_MAX_COMMENTS_PER_POST,
                        help=f"comment + reply rows per post (default {DEFAULT_MAX_COMMENTS_PER_POST}, 0 = all)")
    parser.add_argument("--no-replies", action="store_true", help="skip replies to comments")
    parser.add_argument("--posts", default="",
                        help="post URLs / ids, comma separated: details (and comments with --comments)")
    parser.add_argument("--keywords", default="",
                        help="brand / keyword scan: names comma separated, 'mistine|มิสทีน' = one brand")
    parser.add_argument("--brands-file", default="",
                        help="brand scan from brand_master.xlsx (or a .xlsx/.csv with a brand column)")
    parser.add_argument("--days", type=int, default=DEFAULT_SCAN_DAYS,
                        help=f"scan: hashtag posts this many days back (default {DEFAULT_SCAN_DAYS})")
    parser.add_argument("--max-brands", type=int, default=0, help="scan: brands in this run (0 = all)")
    parser.add_argument("--resume", action="store_true", help="continue from the checkpoint")
    args = parser.parse_args()

    def split(text: str) -> List[str]:
        return [s.strip() for s in text.split(",") if s.strip()]

    def top(df: pd.DataFrame, col: str, n: int) -> pd.DataFrame:
        df = df.drop_duplicates("post_id")
        if col in df.columns:
            df = df.sort_values(col, ascending=False, na_position="last", kind="mergesort")
        return df.head(n) if n > 0 else df

    async def main():
        if args.keywords or args.brands_file:
            feed_df = await run_keyword_scan(
                keywords=[k.strip() for k in args.keywords.split(",") if k.strip()],
                brands_file=args.brands_file or None, days=args.days,
                max_brands=args.max_brands or None, resume=args.resume)
            detail_df = pd.DataFrame()
            if args.detail and not feed_df.empty:
                detail_df = await run_post_detail(df_posts=top(feed_df, "likes", args.detail))
        elif args.posts:
            detail_df = await run_post_detail(post_urls=split(args.posts), resume=args.resume)
            feed_df = pd.DataFrame()
        else:
            feed_df = await run_feed_posts(split(args.feeds) or None,
                                           max_posts_per_feed=args.max or None, resume=args.resume)
            detail_df = pd.DataFrame()
            if args.detail and not feed_df.empty:
                detail_df = await run_post_detail(df_posts=top(feed_df, "likes", args.detail))
        if args.comments:
            source = detail_df if not detail_df.empty else feed_df
            if source.empty and args.posts:
                source = pd.DataFrame({"post_url": split(args.posts)})
            if source.empty:
                return
            picked = (top(source, "comments" if "comments" in source.columns else "likes", args.comments)
                      if "post_id" in source.columns else source)
            await run_post_comments(df_posts=picked, max_comments_per_post=args.max_comments or None,
                                    include_replies=not args.no_replies)

    asyncio.run(main())


if __name__ == "__main__":
    _cli()
