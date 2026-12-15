"""
cloak_tiktok_videos.py
────────────────────────────────────────────────────────────────
TikTok trending videos (Creative Center → Trends → Video, served by TikTok One
at ads.tiktok.com/creative/creativeCenter/trends/video). The top 100 videos
for a country / period, sorted by views, engagement or 6-second views,
optionally per content category.

Things specific to this page, confirmed on the live page (2026-11-20, logged in):
  • Same login as Top Ads / hashtags (this module uses the Top Ads profile).
  • Only 5 countries: US, JP, VN, TH, ID. Periods: 7 or 30 days.
  • The list comes from GET /CreativeOne/Report/CreativeCenterGetTopContentsList
    ?countryCode=TH&periodDimension=5&orderByMetric=1&contentLabelIDs=&page=N
    &limit=20 → {entityInfos: […], pagination: {hasMore, page, pageCount: 5,
    totalCount: 100}}. periodDimension 3 = 7 days, 5 = 30 days; orderByMetric
    1 = video views, 2 = engagement, 3 = 6s views. This module never calls it:
    it reads the answers the page itself received (passive).
  • The page says "Go to TikTok One to view more", but scrolling (up a little,
    then to the bottom) still loads pages 2–5, so all 100 come through.
  • Page 1 of the URL's period (views order, no category) is rendered into the
    HTML, and switching back to a combination already shown fetches nothing.
    So every list is opened with the OTHER period in the URL, then the wanted
    period, sort button and category are picked on the page, each of which
    fetches a fresh page 1.
  • Categories: a multi-select of 5 content labels (ids below, each checked
    live). One category per list is picked here.
  • Per video: author handle / nickname / followers, title, post time, video
    views (period and lifetime), organic views, engagement rate, 6-second view
    rate. The TikTok link is built from the handle and item id. Avatars, bios,
    internal ids and signed CDN links are not kept. The page's embedded data
    also holds the signed-in account's info — this module never reads it.

Public entry-point:
  run_trending_videos(country, periods, sorts, categories)  →  pd.DataFrame  one row per video
"""

import asyncio
import random
import re
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import parse_qs, urlencode, urlparse

import pandas as pd

from scrapers.cloak_tiktok_topads import (
    DEFAULT_COUNTRY, TZ_THAI, _RunStopped, _collected_at, _create_browser_context,
    _dismiss_popups, _make_timestamp, _sanitize_for_excel,
)

# ════════════════════════════════════════════════════════════════
# Directories & Config
# ════════════════════════════════════════════════════════════════

OUTPUT_DIR = "./data/tiktok_videos/collected_data"
TEMP_DIR   = "./data/tiktok_videos/collected_data/temp"
LOG_DIR    = "./data/tiktok_videos/log"

PAGE_URL      = "https://ads.tiktok.com/creative/creativeCenter/trends/video"
LIST_API_PATH = "/CreativeOne/Report/CreativeCenterGetTopContentsList"

COUNTRIES      = ("US", "JP", "VN", "TH", "ID")
PERIODS        = (7, 30)
DEFAULT_PERIOD = 30
PERIOD_DIMENSION = {7: 3, 30: 5}            # API value per period

# sort key → (orderByMetric, button label)
SORTS: Dict[str, tuple] = {
    "views":      (1, "Highest video views"),
    "engagement": (2, "Highest engagement"),
    "6s_views":   (3, "Highest 6s views"),
}
DEFAULT_SORT = "views"                      # the page's own default

CATEGORIES: Dict[str, str] = {              # content label id → name in the dropdown
    "11002": "Beauty & Care",
    "11003": "Fashion",
    "11010": "Food & Beverage",
    "11013": "Lifestyle & Leisure",
    "11015": "Technology & Finance",
}

SCROLL_DELAY_MIN    = 2.5
SCROLL_DELAY_MAX    = 5.0
COMBO_PAUSE_MIN     = 8
COMBO_PAUSE_MAX     = 20
MAX_STALLED_SCROLLS = 4
MAX_SCROLL_ROUNDS   = 15                    # 100 videos / 20 per page = 5 pages
FIRST_PAGE_WAIT_S   = 20
FILTERS_WAIT_S      = 30                    # the filter bar loads after the table
MAX_LOGIN_PROMPTS   = 2
PAGE_TIMEOUT_MS     = 60000
CLICK_TIMEOUT_MS    = 10000
PICK_TRIES          = 3                     # tries per dropdown pick before reloading
OPEN_TRIES          = 2                     # page loads per list before skipping it
OPTION_WAIT_S       = 4                     # for the dropdown menu to open
PICK_CONFIRM_S      = 5                     # for the period dropdown to show the pick

DEDUPE_COLS = ["country", "period_days", "sort", "category_filter_id", "item_id"]

# Marks the period dropdown (its input shows "Last N days") or the category
# multi-select (class cc-multiple-select) so Playwright can click it for real.
_JS_MARK_FILTER = r"""(kind) => {
    document.querySelectorAll('[data-cc-vd]').forEach(e => e.removeAttribute('data-cc-vd'));
    const shown = (e) => e.getBoundingClientRect().height > 0;
    const value = (s) => [...s.querySelectorAll('input')].map(i => i.value).join('').trim();
    const sel = [...document.querySelectorAll('.byted-select')].filter(shown).find(s =>
        kind === 'period' ? /^Last \d+ days$/.test(value(s))
                          : /cc-multiple-select|byted-select-multiple/.test(s.className));
    if (!sel) return null;
    (sel.querySelector('.byted-popper-trigger') || sel).setAttribute('data-cc-vd', 'select');
    return kind === 'period' ? value(sel) : sel.innerText.trim();
}"""
_JS_MARK_OPTION = """(label) => {
    document.querySelectorAll('[data-cc-vd="option"]').forEach(e => e.removeAttribute('data-cc-vd'));
    const panels = [...document.querySelectorAll('.byted-select-popover-panel')]
        .filter(p => p.getBoundingClientRect().height > 0);
    for (const p of panels) {
        const opt = [...p.querySelectorAll('.byted-select-option-inner-wrapper')]
            .find(o => o.textContent.trim() === label);
        if (opt) { opt.setAttribute('data-cc-vd', 'option'); return true; }
    }
    return false;
}"""
_JS_MARK_SORT_BUTTON = """(label) => {
    document.querySelectorAll('[data-cc-vd="sort"]').forEach(e => e.removeAttribute('data-cc-vd'));
    const btn = [...document.querySelectorAll('button')]
        .find(b => b.getBoundingClientRect().height > 0 && b.innerText.trim() === label);
    if (!btn) return false;
    btn.setAttribute('data-cc-vd', 'sort');
    return true;
}"""
# Puts a marked control mid-screen: at 1366×900 the filter bar sits near the
# bottom edge, so the humanized click would wheel-scroll first and the menu
# would open above the box and flip below it as the page moves.
_JS_CENTER = """(selector) => {
    const e = document.querySelector(selector);
    if (e) e.scrollIntoView({block: 'center'});
    return !!e;
}"""
_JS_SCROLL_UP = "() => window.scrollBy(0, -800)"
_JS_SCROLL_BOTTOM = "() => window.scrollTo(0, document.documentElement.scrollHeight)"

for _folder in [OUTPUT_DIR, TEMP_DIR, LOG_DIR]:
    Path(_folder).mkdir(parents=True, exist_ok=True)


class _ListFailed(_RunStopped):
    """One list could not be opened; the other lists can still run."""


def _short(error: Exception) -> str:
    """First line of an error (Playwright adds a long call log below it)."""
    text = (str(error) or type(error).__name__).strip().splitlines()[0]
    return text[:200]


# ════════════════════════════════════════════════════════════════
# Helpers
# ════════════════════════════════════════════════════════════════
def page_url(country: str, period: int) -> str:
    return f"{PAGE_URL}?{urlencode({'region': country, 'period': period})}"


def period_label(period: int) -> str:
    return f"Last {period} days"


def resolve_category(text: str) -> Optional[str]:
    """Category id from an id or a name (case-insensitive; a unique 'contains'
    match also works, e.g. 'beauty')."""
    text = text.strip()
    if text in CATEGORIES:
        return text
    low = text.lower()
    for cid, name in CATEGORIES.items():
        if name.lower() == low:
            return cid
    hits = [cid for cid, name in CATEGORIES.items() if low in name.lower()]
    return hits[0] if len(hits) == 1 else None


def _to_int(value) -> Optional[int]:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def _pct(value) -> Optional[float]:
    return round(value * 100, 2) if isinstance(value, (int, float)) else None


def _video_to_row(entity: dict, rank: int, country: str, period: int, sort: str,
                  category_id: Optional[str]) -> dict:
    author = entity.get("itemAuthorInfo") or {}
    item = entity.get("itemInfo") or {}
    metrics = entity.get("itemMetrics") or {}
    handle = author.get("handlerName") or ""
    item_id = str(item.get("itemID") or "")
    created = _to_int(item.get("createTime"))
    return {
        "country": country,
        "period_days": period,
        "sort": sort,
        "category_filter_id": category_id or "",
        "category_filter": CATEGORIES.get(category_id or "", ""),
        "rank": rank,
        "tiktok_url": f"https://www.tiktok.com/@{handle}/video/{item_id}" if handle and item_id else "",
        "item_id": item_id,
        "title": (item.get("title") or "").strip(),
        "posted_at": datetime.fromtimestamp(created, TZ_THAI).strftime("%Y-%m-%d %H:%M") if created else "",
        "creator_handle": f"@{handle}" if handle else "",
        "creator_nickname": author.get("nickName") or "",
        "creator_followers": _to_int((entity.get("itemAuthorMetrics") or {}).get("followers")),
        "video_views": _to_int(metrics.get("videoViews")),
        "video_views_lifetime": _to_int(metrics.get("videoViewsLifeTime")),
        "organic_video_views": _to_int(metrics.get("organicVideoViews")),
        "organic_video_views_lifetime": _to_int(metrics.get("organicVideoViewsLifeTime")),
        "engagement_rate_pct": _pct(metrics.get("engagementRate")),
        "six_sec_view_rate_pct": _pct(metrics.get("sixSecondsVTR")),
        "collected_at": _collected_at(),
    }


def _save(rows: List[dict], prefix: str, final: bool) -> pd.DataFrame:
    if not rows:
        if final:
            print(f"   ⚠️  No data to save: {prefix}")
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df = df.drop_duplicates(subset=[c for c in DEDUPE_COLS if c in df.columns])
    if not final:
        path = Path(TEMP_DIR) / f"{prefix}.csv"
        df.to_csv(path, index=False, encoding="utf-8-sig")
        print(f"   💾 Checkpoint: {path}  ({len(df):,} rows)")
        return df
    xlsx = Path(OUTPUT_DIR) / f"{prefix}_{_make_timestamp()}.xlsx"
    _sanitize_for_excel(df).to_excel(xlsx, index=False)
    print("\n" + "=" * 60)
    print(f"✅ FINAL FILE SAVED : {prefix}")
    print(f"📊 Total Rows       : {len(df):,}")
    print(f"💾 XLSX             : {xlsx}")
    print("=" * 60)
    return df


# ════════════════════════════════════════════════════════════════
# Response capture (passive)
# ════════════════════════════════════════════════════════════════
class _VideoCapture:
    """Keeps the list pages the page itself fetched for the expected
    period / sort / category. Sends no requests of its own."""

    def __init__(self):
        self._tasks: set = set()
        self.expect(None, None, None)

    def expect(self, period: Optional[int], sort: Optional[str], category_id: Optional[str]) -> None:
        """Forget the list; keep only answers for this combination
        (period None = keep nothing, e.g. while the page loads)."""
        self.dimension = PERIOD_DIMENSION.get(period) if period else None
        self.metric = SORTS[sort][0] if sort else None
        self.category_id = category_id or ""
        self.items: Dict[str, dict] = {}       # item id → entity + _rank
        self.pages: Dict[int, dict] = {}
        self.errors = 0

    def attach(self, page) -> None:
        page.on("response", lambda response: self._spawn(self._read(response)))

    def _spawn(self, coroutine) -> None:
        task = asyncio.ensure_future(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def drain(self) -> None:
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

    async def _read(self, response) -> None:
        if urlparse(response.url).path != LIST_API_PATH or response.status != 200:
            return
        try:
            payload = await response.json()
        except Exception:
            self.errors += 1
            return
        self.ingest(response.url, payload)

    # Split out so it can be tested without a browser.
    def ingest(self, url: str, payload: dict) -> None:
        if self.dimension is None or not isinstance(payload, dict):
            return
        if (payload.get("BaseResp") or {}).get("StatusCode", 0) != 0:
            return
        q = {k: v[0] for k, v in parse_qs(urlparse(url).query, keep_blank_values=True).items()}
        if _to_int(q.get("periodDimension")) != self.dimension or _to_int(q.get("orderByMetric")) != self.metric:
            return
        if (q.get("contentLabelIDs") or "") != self.category_id:
            return
        page_no = _to_int(q.get("page")) or 1
        limit = _to_int(q.get("limit")) or 20
        self.pages[page_no] = payload.get("pagination") or {}
        for idx, entity in enumerate(payload.get("entityInfos") or []):
            item_id = str((entity.get("itemInfo") or {}).get("itemID") or "")
            if item_id and item_id not in self.items:
                self.items[item_id] = {**entity, "_rank": (page_no - 1) * limit + idx + 1}

    @property
    def has_more(self) -> bool:
        if not self.pages:
            return True
        return bool(self.pages[max(self.pages)].get("hasMore"))

    @property
    def total_count(self) -> Optional[int]:
        if not self.pages:
            return None
        return _to_int(self.pages[max(self.pages)].get("totalCount"))


# ════════════════════════════════════════════════════════════════
# Page actions
# ════════════════════════════════════════════════════════════════
async def _dump_debug(page, label: str, note: str = "") -> None:
    safe = re.sub(r"[^\w-]+", "_", label, flags=re.UNICODE)[:50]
    base = Path(LOG_DIR) / f"{datetime.now(TZ_THAI).strftime('%Y%m%d_%H%M%S')}_{safe}"
    try:
        # Screenshot only: the page's HTML embeds the signed-in account's info.
        await page.screenshot(path=str(base.with_suffix(".png")))
        print(f"   📸 Debug screenshot: {base}.png")
    except Exception as e:
        print(f"   ⚠️  Could not save debug screenshot: {e}")
    if note:   # the full error text (Playwright's call log), next to the screenshot
        try:
            base.with_suffix(".txt").write_text(f"{page.url}\n\n{note}\n", encoding="utf-8")
        except Exception:
            pass


async def _mark_filter(page, kind: str, wait_s: float = FILTERS_WAIT_S) -> Optional[str]:
    """Mark the period / category dropdown, waiting for the filter bar to load."""
    loop = asyncio.get_running_loop()
    end = loop.time() + wait_s
    while True:
        current = await page.evaluate(_JS_MARK_FILTER, kind)
        if current is not None or loop.time() >= end:
            return current
        await asyncio.sleep(1)


async def _poll(page, script: str, arg, wait_s: float, want=True):
    """Evaluate `script` until it returns `want` (or `wait_s` runs out)."""
    loop = asyncio.get_running_loop()
    end = loop.time() + wait_s
    while True:
        if await page.evaluate(script, arg) == want:
            return True
        if loop.time() >= end:
            return False
        await asyncio.sleep(0.4)


async def _pick_once(page, kind: str, label: str) -> None:
    current = await _mark_filter(page, kind)
    if current is None:
        raise _ListFailed(f"The {kind} dropdown did not appear within {FILTERS_WAIT_S}s "
                          "(page still loading, or its layout changed).")
    if kind == "period" and current == label:
        return                           # an earlier try got through after all
    await _dismiss_popups(page)
    await page.evaluate(_JS_CENTER, '[data-cc-vd="select"]')
    await asyncio.sleep(random.uniform(0.5, 0.9))
    await page.click('[data-cc-vd="select"]', timeout=CLICK_TIMEOUT_MS)
    if not await _poll(page, _JS_MARK_OPTION, label, OPTION_WAIT_S):
        raise _ListFailed(f"'{label}' not found in the {kind} dropdown (menu did not open?).")
    await page.click('[data-cc-vd="option"]', timeout=CLICK_TIMEOUT_MS)
    if kind == "category":
        await asyncio.sleep(random.uniform(0.4, 0.8))
        await _dismiss_popups(page)      # a multi-select stays open after a pick
        return
    if not await _poll(page, _JS_MARK_FILTER, "period", PICK_CONFIRM_S, want=label):
        raise _ListFailed(f"The period dropdown does not show '{label}' after the click.")


async def _pick(page, kind: str, label: str) -> None:
    """Open the period / category dropdown and click `label` (real clicks),
    re-finding the controls and trying again if a click does not land."""
    last: Optional[Exception] = None
    for attempt in range(1, PICK_TRIES + 1):
        try:
            await _pick_once(page, kind, label)
            return
        except Exception as e:
            last = e
            print(f"   ⚠️  Picking '{label}' failed (try {attempt}/{PICK_TRIES}): {_short(e)}")
            await _dismiss_popups(page)
            await asyncio.sleep(random.uniform(1.5, 3.0))
    raise _ListFailed(f"Could not pick '{label}' in the {kind} dropdown: {last}")


async def _click_sort(page, sort: str) -> None:
    label = SORTS[sort][1]
    last: Optional[Exception] = None
    for attempt in range(1, PICK_TRIES + 1):
        try:
            if not await page.evaluate(_JS_MARK_SORT_BUTTON, label):
                raise _ListFailed(f"Sort button '{label}' not found on the video page.")
            await page.evaluate(_JS_CENTER, '[data-cc-vd="sort"]')
            await asyncio.sleep(random.uniform(0.4, 0.8))
            await page.click('[data-cc-vd="sort"]', timeout=CLICK_TIMEOUT_MS)
            return
        except Exception as e:
            last = e
            print(f"   ⚠️  Clicking '{label}' failed (try {attempt}/{PICK_TRIES}): {_short(e)}")
            await asyncio.sleep(random.uniform(1.5, 3.0))
    raise _ListFailed(f"Could not click the sort button '{label}': {last}")


async def _wait_for_page_one(capture: _VideoCapture) -> bool:
    loop = asyncio.get_running_loop()
    end = loop.time() + FIRST_PAGE_WAIT_S
    while loop.time() < end:
        await capture.drain()
        if capture.pages:
            return True
        await asyncio.sleep(1)
    return False


async def _load_page(page, capture: _VideoCapture, country: str, period: int, ask_login) -> None:
    for attempt in range(MAX_LOGIN_PROMPTS + 1):
        capture.expect(None, None, None)
        await page.goto(page_url(country, period), wait_until="domcontentloaded", timeout=PAGE_TIMEOUT_MS)
        await asyncio.sleep(random.uniform(3.0, 4.5))
        if "login" not in page.url.lower():
            await _dismiss_popups(page)
            return
        if attempt == MAX_LOGIN_PROMPTS:
            break
        print("\n⏸️  TikTok asks to log in. Log in in the browser window, then come back here.")
        await ask_login("   Press Enter once you're logged in… ")
    raise _RunStopped("Still asked to log in — run action 0 to log in, then try again.")


async def _open_list(page, capture: _VideoCapture, country: str, period: int, sort: str,
                     category_id: Optional[str], ask_login) -> None:
    """Load the page with the other period in the URL, then pick the wanted
    period, sort and category so page 1 arrives as a request. Reloads and
    tries again once; raises _ListFailed if the list still won't open."""
    other = next(p for p in PERIODS if p != period)
    problem = ""
    for load in range(1, OPEN_TRIES + 1):
        await _load_page(page, capture, country, other, ask_login)
        # Only the last pick's answer counts; earlier picks fetch other combinations.
        capture.expect(period, sort, category_id)
        try:
            await _pick(page, "period", period_label(period))
            if sort != DEFAULT_SORT:
                await asyncio.sleep(random.uniform(2.0, 3.5))
                await _click_sort(page, sort)
            if category_id:
                await asyncio.sleep(random.uniform(2.0, 3.5))
                await _pick(page, "category", CATEGORIES[category_id])
        except Exception as e:
            problem = f"Could not pick the filters: {_short(e)}"
            await _dump_debug(page, "filter_click_failed", note=str(e))
        else:
            if await _wait_for_page_one(capture):
                return
            problem = ("The video list did not load after picking the filters "
                       "(signed out, or the page changed).")
            await _dump_debug(page, "no_list", note=problem)
        if load < OPEN_TRIES:
            print(f"   ↻ {problem}\n   ↻ Reloading the page and trying again…")
            await asyncio.sleep(random.uniform(4.0, 8.0))
    raise _ListFailed(f"{problem} See the screenshot / .txt in {LOG_DIR}.")


async def _scroll_to_end(page, capture: _VideoCapture, max_items: Optional[int]) -> None:
    stalled = 0
    for _ in range(MAX_SCROLL_ROUNDS):
        await capture.drain()
        if not capture.has_more or (max_items and len(capture.items) >= max_items):
            return
        before = len(capture.items)
        # Seen live: one page loads per "scroll up a little, then to the bottom".
        await page.evaluate(_JS_SCROLL_UP)
        await asyncio.sleep(random.uniform(0.5, 0.9))
        await page.evaluate(_JS_SCROLL_BOTTOM)
        await asyncio.sleep(random.uniform(SCROLL_DELAY_MIN, SCROLL_DELAY_MAX))
        await capture.drain()
        if len(capture.items) > before:
            stalled = 0
        else:
            stalled += 1
            if stalled >= MAX_STALLED_SCROLLS:
                print(f"   ⚠️  Scrolling stopped loading new videos ({stalled} tries). "
                      "Keep the browser window open on screen (not minimised) while it runs.")
                return


# ════════════════════════════════════════════════════════════════
# Public entry-point
# ════════════════════════════════════════════════════════════════
async def run_trending_videos(
    country: str = DEFAULT_COUNTRY,
    periods: Optional[List[int]] = None,
    sorts: Optional[List[str]] = None,
    categories: Optional[List[str]] = None,
    max_items_per_list: Optional[int] = None,
    ask=None,
) -> pd.DataFrame:
    """Collect the top videos for each period × sort (× category, if given).

    country:    one of COUNTRIES (US, JP, VN, TH, ID).
    periods:    7 and/or 30 (days).
    sorts:      keys of SORTS (views, engagement, 6s_views); default views.
    categories: ids or names from CATEGORIES; empty = all categories.
    ask:        async callable(prompt) -> str for terminal input (defaults to input()).
    """
    country = (country or DEFAULT_COUNTRY).strip().upper()
    if country not in COUNTRIES:
        raise ValueError(f"The video page only covers {', '.join(COUNTRIES)} — got {country}")
    periods = periods or [DEFAULT_PERIOD]
    bad = [p for p in periods if p not in PERIODS]
    if bad:
        raise ValueError(f"periods must be from {PERIODS}, got {bad}")
    sorts = sorts or [DEFAULT_SORT]
    bad = [s for s in sorts if s not in SORTS]
    if bad:
        raise ValueError(f"sorts must be from {list(SORTS)}, got {bad}")
    if ask is None:
        async def ask(prompt: str) -> str:
            return await asyncio.to_thread(input, prompt)

    category_ids: List[Optional[str]] = [None]
    if categories:
        category_ids = []
        for text in categories:
            cid = resolve_category(text)
            if cid:
                if cid not in category_ids:
                    category_ids.append(cid)
            else:
                print(f"   ⚠️  Unknown or ambiguous category '{text}' — skipped. "
                      f"Choose from: {', '.join(CATEGORIES.values())}")
        if not category_ids:
            print("🛑 No usable category given.")
            return pd.DataFrame()

    prefix = f"tiktok_videos_{country}_{'-'.join(str(p) for p in periods)}d_{'-'.join(sorts)}"
    rows: List[dict] = []
    capture = _VideoCapture()
    context, page = await _create_browser_context()
    capture.attach(page)
    print("ℹ️  Keep the browser window on screen (not minimised): the list only loads more "
          "while the page is being drawn.")
    combos = [(p, s, c) for p in periods for s in sorts for c in category_ids]
    done: List[tuple] = []
    failed: List[str] = []
    try:
        for n, (period, sort, cid) in enumerate(combos, 1):
            what = f"{period} days · {SORTS[sort][1]} · {CATEGORIES.get(cid or '', 'all categories')}"
            print(f"\n🎬 [{n}/{len(combos)}] {country} · {what}")
            try:
                await _open_list(page, capture, country, period, sort, cid, ask)
            except _ListFailed as e:
                print(f"   ❌ Skipped this list — {e}")
                failed.append(what)
            else:
                await _scroll_to_end(page, capture, max_items_per_list)
                await capture.drain()
                got = sorted(capture.items.values(), key=lambda v: v["_rank"])
                if max_items_per_list:
                    got = got[:max_items_per_list]
                rows.extend(_video_to_row(v, v["_rank"], country, period, sort, cid) for v in got)
                done.append((period, sort))
                total = capture.total_count
                note = "" if total is None or len(got) >= total or max_items_per_list else f"  ⚠️ site says {total}"
                print(f"   ✅ {len(got)} videos (site total: {total}){note}")
                _save(rows, prefix, final=False)
            if n < len(combos):
                await asyncio.sleep(random.uniform(COMBO_PAUSE_MIN, COMBO_PAUSE_MAX))
    except _RunStopped as e:
        print(f"\n🛑 {e}")
    except Exception as e:
        print(f"\n🛑 Stopped by an unexpected error: {_short(e)}")
    finally:
        try:
            await context.close()
        except Exception:
            pass
    if failed:
        print(f"\n⚠️  {len(failed)} of {len(combos)} lists failed and are NOT in the file:")
        for what in failed:
            print(f"   • {what}")
        print("   Run again with just those settings.")
    if done:   # name the file after what it really holds, not what was asked for
        got_periods = [p for p in periods if any(d[0] == p for d in done)]
        got_sorts = [s for s in sorts if any(d[1] == s for d in done)]
        prefix = (f"tiktok_videos_{country}_{'-'.join(str(p) for p in got_periods)}d_"
                  f"{'-'.join(got_sorts)}")
    return _save(rows, prefix, final=True)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="TikTok trending videos (Creative Center / TikTok One)")
    ap.add_argument("--country", default=DEFAULT_COUNTRY, help="US, JP, VN, TH or ID")
    ap.add_argument("--periods", default="all", help="comma separated: 7,30 — or all (default)")
    ap.add_argument("--sorts", default=DEFAULT_SORT, help="comma separated: views,engagement,6s_views — or all")
    ap.add_argument("--categories", default="", help='comma separated ids or names, e.g. "Beauty & Care"')
    ap.add_argument("--max", type=int, default=0, help="max videos per list (0 = all)")
    args = ap.parse_args()
    asyncio.run(run_trending_videos(
        country=args.country,
        periods=(list(PERIODS) if args.periods.strip().lower() == "all"
                 else [int(p) for p in args.periods.split(",") if p.strip()]),
        sorts=(list(SORTS) if args.sorts.strip().lower() == "all"
               else [s.strip() for s in args.sorts.split(",") if s.strip()]),
        categories=[s.strip() for s in args.categories.split(",") if s.strip()],
        max_items_per_list=args.max or None,
    ))
