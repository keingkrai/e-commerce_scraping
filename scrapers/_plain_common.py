"""
_plain_common.py
────────────────────────────────────────────────────────────────
Shared plumbing for the "plain HTTP" scrapers (cloak_pchome, cloak_namshi,
cloak_trendyol): no browser window, just `requests`.

What it gives them
  • PlainClient — one place that makes every HTTP call:
      - reads the site's robots.txt first and REFUSES any URL it disallows
        for this client (wildcards `*` / `$` and longest-match-wins as in
        RFC 9309); if robots.txt can't be read the run stops instead of
        guessing,
      - waits a random pause between calls to the same host,
      - retries network errors / 5xx, and on a block (403 / 429 / challenge
        page) backs off, then stops the run after a few blocks — it never
        tries to get around one.
  • BrowserClient — the same rules (robots.txt, pacing, block handling), but every page is
      loaded in a real Chrome / Edge window driven by Playwright; for a site whose front
      end answers browsers and not scripts (Namshi). It does not hide that it is automated.
  • Outputs — folders under ./data/<site>/…, checkpoints (.csv) and the final
    .xlsx, resume from a checkpoint, debug dumps.
  • small helpers (timestamps, Excel-safe text, error location).

The default User-Agent names itself ("ProductResearchBot") instead of copying
a browser; set the SCRAPER_USER_AGENT environment variable to use another
honest name. robots.txt groups are matched against that string.
"""

import asyncio
import os
import random
import re
import time
import traceback
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlsplit

import pandas as pd
import requests

TZ_THAI = timezone(timedelta(hours=7))

DEFAULT_USER_AGENT = (os.environ.get("SCRAPER_USER_AGENT", "").strip()
                      or "Mozilla/5.0 (compatible; ProductResearchBot/1.0)")

_CHALLENGE_MARKS = ("just a moment", "cf-chl", "attention required", "access denied",
                    "px-captcha", "are you a human", "unusual traffic", "verify you are human")


class RunStopped(RuntimeError):
    """The run can't continue safely. Rows collected so far are still saved."""


# ════════════════════════════════════════════════════════════════
# General helpers
# ════════════════════════════════════════════════════════════════
def make_timestamp() -> str:
    return datetime.now(TZ_THAI).strftime("%Y%m%d_%H%M")


def scraped_date() -> str:
    return datetime.now(TZ_THAI).strftime("%d/%m/%Y")


def collected_at() -> str:
    return datetime.now(TZ_THAI).strftime("%Y-%m-%d %H:%M:%S")


async def human_delay(min_d: float, max_d: float) -> None:
    await asyncio.sleep(random.uniform(min_d, max_d))


def where(e: Exception) -> str:
    """'ValueError: … (cloak_x.py:123 in _row)' for unexpected-error messages."""
    frames = traceback.extract_tb(e.__traceback__)
    last = frames[-1] if frames else None
    at = f" ({Path(last.filename).name}:{last.lineno} in {last.name})" if last else ""
    return f"{type(e).__name__}: {e}{at}"


def sanitize_for_excel(df: pd.DataFrame) -> pd.DataFrame:
    """Strip control characters openpyxl refuses, and cap text at Excel's cell limit."""
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].map(
            lambda v: ILLEGAL_CHARACTERS_RE.sub("", v)[:32000] if isinstance(v, str) else v
        )
    return df


def _cell(v):
    """pandas value → something openpyxl writes (numpy scalars unwrapped, NaN → empty)."""
    if v is None:
        return None
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and v != v:
        return None
    return v


def write_xlsx_parts(df: pd.DataFrame, folder: str, base: str, rows_per_part: int = 100_000,
                     sheet_name: str = "data") -> List[Path]:
    """df → <folder>/<base>_part1.xlsx, _part2.xlsx … of `rows_per_part` rows each, written row by row
    (openpyxl write-only mode) so even 500,000 rows stay light on memory. Returns the paths."""
    from openpyxl import Workbook
    paths: List[Path] = []
    for part, start in enumerate(range(0, len(df), rows_per_part), 1):
        chunk = sanitize_for_excel(df.iloc[start:start + rows_per_part].copy())
        wb = Workbook(write_only=True)
        ws = wb.create_sheet(sheet_name)
        ws.append(list(chunk.columns))
        for row in chunk.itertuples(index=False, name=None):
            ws.append([_cell(v) for v in row])
        path = Path(folder) / f"{base}_part{part}.xlsx"
        wb.save(path)
        paths.append(path)
    return paths


_LD_RE = re.compile(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', re.S | re.I)
_FLIGHT_RE = re.compile(r'self\.__next_f\.push\(\[1,"((?:[^"\\]|\\.)*)"\]\)')


def extract_ld_json(html: str) -> List[dict]:
    """Every schema.org JSON-LD object on the page (arrays are flattened)."""
    import json
    out: List[dict] = []
    for m in _LD_RE.finditer(html or ""):
        try:
            obj = json.loads(m.group(1))
        except ValueError:
            continue
        out.extend(x for x in (obj if isinstance(obj, list) else [obj]) if isinstance(x, dict))
    return out


def next_flight_text(html: str) -> str:
    """Text of a Next.js App Router page's streamed payload (self.__next_f.push chunks), un-escaped."""
    import json
    parts = []
    for m in _FLIGHT_RE.finditer(html or ""):
        try:
            parts.append(json.loads('"' + m.group(1) + '"'))
        except ValueError:
            continue
    return "".join(parts)


def json_after(text: str, marker: str, start: int = 0):
    """Parse the JSON value that follows `marker` in `text` (None when absent or not JSON)."""
    import json
    i = (text or "").find(marker, start)
    if i < 0:
        return None
    i += len(marker)
    while i < len(text) and text[i] in " \t\r\n":
        i += 1
    try:
        return json.JSONDecoder().raw_decode(text, i)[0]
    except ValueError:
        return None


def to_number(value) -> Optional[float]:
    """'12.5' / 12 / '1,234' → number (whole numbers stay int); '' / None / junk → None."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        number = float(str(value).replace(",", "").strip())
    except ValueError:
        return None
    return int(number) if number.is_integer() else number


# ════════════════════════════════════════════════════════════════
# robots.txt
# ════════════════════════════════════════════════════════════════
def parse_robots(text: str) -> List[dict]:
    """robots.txt → [{'agents': [...lower-case...], 'rules': [(allow|disallow, pattern), …]}]."""
    groups: List[dict] = []
    current = None
    last_was_agent = False
    for raw in (text or "").splitlines():
        line = raw.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent":
            if not last_was_agent or current is None:
                current = {"agents": [], "rules": []}
                groups.append(current)
            current["agents"].append(value.lower())
            last_was_agent = True
            continue
        last_was_agent = False
        if current is not None and key in ("allow", "disallow"):
            current["rules"].append((key, value))
    return groups


def select_robots_rules(groups: List[dict], user_agent: str) -> List[Tuple[str, str]]:
    """Rules of every group naming this client (an agent token found in its User-Agent);
    the `*` group when none does."""
    ua = (user_agent or "").lower()
    matched = [g for g in groups if any(a != "*" and a and a in ua for a in g["agents"])]
    if not matched:
        matched = [g for g in groups if "*" in g["agents"]]
    rules: List[Tuple[str, str]] = []
    for g in matched:
        rules.extend(g["rules"])
    return rules


def _pattern_regex(pattern: str):
    # A pattern that doesn't start with "/" or "*" (e.g. Namshi's "?q=") is read as
    # "anywhere in the URL" — the cautious reading.
    if not pattern.startswith(("/", "*")):
        pattern = "*" + pattern
    end = pattern.endswith("$")
    body = re.escape(pattern[:-1] if end else pattern).replace(r"\*", ".*")
    return re.compile("^" + body + ("$" if end else ""))


def robots_allows(rules: List[Tuple[str, str]], path_and_query: str) -> bool:
    """RFC 9309: the longest matching pattern wins; Allow wins a tie; no match = allowed."""
    best_len, verdict = -1, True
    for kind, pattern in rules:
        if not pattern:            # "Disallow:" with nothing = allow everything
            continue
        if _pattern_regex(pattern).match(path_and_query):
            if len(pattern) > best_len or (len(pattern) == best_len and kind == "allow"):
                best_len, verdict = len(pattern), kind == "allow"
    return verdict


# ════════════════════════════════════════════════════════════════
# Outputs: folders, checkpoints, final .xlsx
# ════════════════════════════════════════════════════════════════
class Outputs:
    """./data/<slug>/collected_data (+ /temp checkpoints) and ./data/<slug>/log."""

    def __init__(self, slug: str, text_cols: Optional[List[str]] = None):
        self.slug = slug
        self.output_dir = f"./data/{slug}/collected_data"
        self.temp_dir = f"./data/{slug}/collected_data/temp"
        self.log_dir = f"./data/{slug}/log"
        self.text_cols = {c: str for c in (text_cols or [])}
        for folder in (self.output_dir, self.temp_dir, self.log_dir):
            Path(folder).mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _dedupe(df: pd.DataFrame, cols: List[str]) -> pd.DataFrame:
        subset = [c for c in cols if c in df.columns]
        return df.drop_duplicates(subset=subset) if subset else df

    def save_checkpoint(self, rows: list, prefix: str, dedupe_cols: List[str], reason: str = "checkpoint"):
        if not rows:
            return
        df = self._dedupe(pd.DataFrame(rows), dedupe_cols)
        path = Path(self.temp_dir) / f"{prefix}.csv"
        df.to_csv(path, index=False, encoding="utf-8-sig")
        print(f"   💾 Checkpoint [{reason}]: {path}  ({len(df):,} rows)")

    def save_final(self, rows: list, final_prefix: str, dedupe_cols: List[str]) -> pd.DataFrame:
        if not rows:
            print(f"   ⚠️  No data to save: {final_prefix}")
            return pd.DataFrame()
        df = sanitize_for_excel(self._dedupe(pd.DataFrame(rows), dedupe_cols))
        xlsx = Path(self.output_dir) / f"{final_prefix}_{make_timestamp()}.xlsx"
        df.to_excel(xlsx, index=False)
        print("\n" + "=" * 60)
        print(f"✅ FINAL FILE SAVED : {final_prefix}")
        print(f"📊 Total Rows       : {len(df):,}")
        print(f"📋 Columns          : {df.columns.tolist()}")
        print(f"💾 XLSX             : {xlsx}")
        print("=" * 60)
        return df

    def load_backup(self, prefix: str, enabled: bool) -> list:
        if not enabled:
            return []
        path = Path(self.temp_dir) / f"{prefix}.csv"
        if not path.exists():
            print(f"ℹ️  No backup found: {path}")
            return []
        try:
            df = pd.read_csv(path, dtype=self.text_cols)
            rows = df.astype(object).where(df.notna(), None).to_dict(orient="records")
            print(f"🔁 Backup loaded: {path}  ({len(rows):,} rows)")
            return rows
        except Exception as e:
            print(f"⚠️  Failed to load backup {path}: {e}")
            return []

    def checkpoint_summary(self, prefix: str, key_col: str = "product_url") -> Optional[dict]:
        path = Path(self.temp_dir) / f"{prefix}.csv"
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
            "products": df[key_col].nunique() if key_col in df.columns else len(df),
            "last_collected": df["collected_at"].max() if "collected_at" in df.columns else "",
        }
        if "target" in df.columns:
            summary["keywords"] = df["target"].dropna().unique().tolist()
        return summary

    # Listing runs finish target by target; a target that was cut short must be redone on
    # resume, so finished targets are listed in a small side file next to the checkpoint.
    def _done_path(self, prefix: str) -> Path:
        return Path(self.temp_dir) / f"{prefix}.done.txt"

    def reset_done(self, prefix: str) -> None:
        try:
            self._done_path(prefix).unlink()
        except FileNotFoundError:
            pass

    def mark_done(self, prefix: str, key: str) -> None:
        with open(self._done_path(prefix), "a", encoding="utf-8") as f:
            f.write(key.replace("\n", " ") + "\n")

    def read_done(self, prefix: str) -> set:
        try:
            return {ln.rstrip("\n") for ln in open(self._done_path(prefix), encoding="utf-8")}
        except FileNotFoundError:
            return set()

    def dump_debug(self, label: str, text: str) -> None:
        name = re.sub(r"[^A-Za-z0-9_-]+", "_", label)[:60]
        path = Path(self.log_dir) / f"{name}_{make_timestamp()}.html"
        try:
            path.write_text(text, encoding="utf-8")
            print(f"   📝 Response saved: {path}")
        except Exception:
            pass


# ════════════════════════════════════════════════════════════════
# HTTP client
# ════════════════════════════════════════════════════════════════
class PlainClient:
    """requests-based client that obeys robots.txt, paces itself and stops on repeated blocks."""

    def __init__(
        self,
        outputs: Outputs,
        headers: Optional[Dict[str, str]] = None,
        cookies: Optional[Dict[str, str]] = None,
        cookie_domain: str = "",
        delay: Tuple[float, float] = (2.0, 4.0),
        timeout: Tuple[float, float] = (15, 45),
        max_blocks: int = 3,
        backoff: Tuple[float, float] = (60, 120),
        retries: int = 2,
        user_agent: str = DEFAULT_USER_AGENT,
    ):
        self.out = outputs
        self.delay = delay
        self.timeout = timeout
        self.max_blocks = max_blocks
        self.backoff = backoff
        self.retries = retries
        self.user_agent = user_agent
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": user_agent, "Accept-Language": "en;q=0.8"})
        if headers:
            self.session.headers.update(headers)
        for name, value in (cookies or {}).items():
            self.session.cookies.set(name, value, domain=cookie_domain or None)
        self.blocks = 0
        self.robots_skipped = 0
        self.fail_streak = 0              # pages in a row that could not be loaded at all (after the retries)
        self.max_fail_streak = 4
        self._last_call: Dict[str, float] = {}
        self._robots: Dict[str, List[Tuple[str, str]]] = {}

    def reset_run(self) -> None:
        self.blocks = 0
        self.robots_skipped = 0
        self.fail_streak = 0

    # ── robots.txt ─────────────────────────────────────────────
    async def _load_robots(self, origin: str) -> List[Tuple[str, str]]:
        if origin in self._robots:
            return self._robots[origin]
        url = origin + "/robots.txt"
        last_problem = ""
        no_answer = False        # the connection opened but the site never answered (timeout / reset)
        for attempt in range(1, 4):
            try:
                resp = await self._fetch(url)
            except requests.RequestException as e:
                last_problem = f"{type(e).__name__}"
                no_answer = isinstance(e, (requests.Timeout, requests.ConnectionError))
            else:
                body = resp.text or ""
                looks_html = body.lstrip()[:15].lower().startswith(("<!doctype", "<html"))
                if resp.status_code == 200 and not looks_html:
                    rules = select_robots_rules(parse_robots(body), self.user_agent)
                    self._robots[origin] = rules
                    print(f"   🤖 robots.txt read for {origin} — {len(rules)} rule(s) apply to this client")
                    return rules
                if resp.status_code in (404, 410):
                    self._robots[origin] = []
                    print(f"   🤖 {origin} has no robots.txt (HTTP {resp.status_code})")
                    return []
                last_problem = f"HTTP {resp.status_code}" + (" (HTML page)" if looks_html else "")
            if attempt < 3:
                await asyncio.sleep(10 * attempt)
        raise RunStopped(
            f"can't read {url} ({last_problem}) — not fetching anything from that site without it; try again later"
            + (self._no_answer_hint(url) if no_answer else "")
        )

    def _no_answer_hint(self, url: str) -> str:
        return (f"\n   ℹ️  The connection opens but {urlsplit(url).netloc} never answers this program. If a browser opens "
                f"the same address fine, that site's front end is not serving non-browser clients from this network "
                f"(check with:  curl.exe -I {url} ) — retrying will not help, and this tool does not imitate a "
                f"browser to get around that.")

    async def _fetch(self, url: str, headers: Optional[dict] = None):
        """One GET — the only place that touches the network (BrowserClient replaces it)."""
        return await asyncio.to_thread(self.session.get, url, headers=headers, timeout=self.timeout)

    async def aclose(self) -> None:
        """Release what the client holds open (nothing for plain requests)."""

    async def allowed(self, url: str) -> bool:
        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        rules = await self._load_robots(origin)
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        return robots_allows(rules, path)

    # ── requests ───────────────────────────────────────────────
    async def _pause(self, host: str) -> None:
        wait = self._last_call.get(host, 0.0) + random.uniform(*self.delay) - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)

    @staticmethod
    def _is_block(status: int, text: str) -> bool:
        if status in (403, 429):
            return True
        if status == 200 and len(text or "") > 30000:
            return False                       # a real page can mention "captcha" in a script
        head = (text or "")[:3000].lower()
        return any(mark in head for mark in _CHALLENGE_MARKS)

    async def get(self, url: str, what: str, params: Optional[dict] = None,
                  headers: Optional[dict] = None) -> Optional[requests.Response]:
        """GET with robots check, pacing, retries and block handling.
        Returns None when robots.txt disallows the URL or the call kept failing;
        raises RunStopped after too many blocks or when robots.txt can't be read.
        A 404 comes back as a normal response — the caller decides what it means."""
        if params:      # robots rules can match the query string, so check the full URL
            url = requests.Request("GET", url, params=params).prepare().url
        if not await self.allowed(url):
            self.robots_skipped += 1
            print(f"   🤖 {what}: robots.txt disallows this URL — skipped ({url[:110]})")
            return None

        host = urlsplit(url).netloc
        failures = 0
        while True:
            await self._pause(host)
            try:
                resp = await self._fetch(url, headers)
            except requests.RequestException as e:
                self._last_call[host] = time.monotonic()
                failures += 1
                if failures > self.retries:
                    print(f"   ⚠️  {what}: network error, giving up — {type(e).__name__}")
                    self._gave_up(host)
                    return None
                wait = 8 * failures
                print(f"   ⚠️  {what}: network error ({type(e).__name__}) — retrying in {wait}s")
                await asyncio.sleep(wait)
                continue
            self._last_call[host] = time.monotonic()

            if self._is_block(resp.status_code, resp.text):
                self.blocks += 1
                print(f"   🚫 {what}: blocked (HTTP {resp.status_code}) — block {self.blocks}/{self.max_blocks}")
                self.out.dump_debug(f"blocked_{what}", resp.text)
                if self.blocks >= self.max_blocks:
                    raise RunStopped(f"blocked {self.blocks} times — stopping; try again later")
                wait = random.uniform(*self.backoff)
                print(f"   ⏳ Waiting {wait:.0f}s before retrying …")
                await asyncio.sleep(wait)
                continue

            if resp.status_code >= 500:
                failures += 1
                if failures > self.retries:
                    print(f"   ⚠️  {what}: server error HTTP {resp.status_code}, giving up.")
                    self._gave_up(host)
                    return None
                wait = 10 * failures
                print(f"   ⚠️  {what}: server error HTTP {resp.status_code} — retrying in {wait}s")
                await asyncio.sleep(wait)
                continue
            self.fail_streak = 0
            return resp

    def _gave_up(self, host: str) -> None:
        """A page that could not be loaded at all. Several in a row means the site has stopped answering us —
        stop the run instead of retrying hundreds of listings (and say so)."""
        self.fail_streak += 1
        if self.fail_streak >= self.max_fail_streak:
            raise RunStopped(f"{self.fail_streak} pages in a row could not be loaded — {host} seems to have stopped "
                             f"answering this program; stopping instead of trying on. Everything read so far is saved.")


# ════════════════════════════════════════════════════════════════
# Browser client (for sites whose front end answers browsers but not scripts)
# ════════════════════════════════════════════════════════════════
class BrowserFetchError(requests.RequestException):
    """A page could not be loaded in the browser (network error, crashed page …)."""


class BrowserTimeout(requests.Timeout):
    """The browser gave up waiting for a page."""


class BrowserResponse:
    """The small part of requests.Response the scrapers use."""

    def __init__(self, status_code: int, text: str, url: str = "", headers: Optional[dict] = None):
        self.status_code = int(status_code)
        self.text = text or ""
        self.url = url
        self.headers = headers or {}

    @property
    def content(self) -> bytes:
        return self.text.encode("utf-8")

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    def json(self):
        import json
        return json.loads(self.text)


class BrowserClient(PlainClient):
    """PlainClient's robots.txt check, pacing, retries and block handling — but every page is loaded in a real
    Chrome (or Edge) window driven by Playwright, the way a person's browser would load it.

    Why it exists: some sites accept a script's connection and then never answer (Namshi, checked 2026-12-14),
    while a person's browser is served. Nothing here hides that the browser is automated: no stealth patches, no
    changed User-Agent or headers, `navigator.webdriver` stays true. The page's own scripts run, and the window
    stays open while the next pause runs. If a site answers with a block or a challenge page, the run backs off
    and stops — a person has to deal with it; nothing here solves CAPTCHAs or starts a fresh session to get past one.

    What it did NOT fix (Namshi, 2026-12-14): the first one or two page loads of a session are served (robots.txt,
    one listing), then every further load — any path, even after waiting 90 s — fails with
    net::ERR_HTTP2_PROTOCOL_ERROR; a headless Chrome is refused from the very first request. The site's front end
    is telling automated browsers apart from people, and this class does not work around that. The run stops
    after a few such failures in a row (max_fail_streak) instead of trying on.
    Only images / media / fonts are not downloaded (block_assets) — less traffic for the site and for you.
    `headers` / `cookies` given to PlainClient have no effect here: the browser sends its own.
    robots.txt groups are still matched against this tool's own name (DEFAULT_USER_AGENT).
    Close it with `await client.aclose()`; it starts again by itself on the next request.
    """

    NAV_TIMEOUT_MS = 60_000
    RECYCLE_PAGE_EVERY = 300          # open a fresh tab every N page loads (keeps a very long run light)
    _CLOSED_MARKS = ("has been closed", "target closed", "browser closed", "connection closed")

    def __init__(self, outputs: Outputs, headless: bool = False, block_assets: bool = True,
                 channel: Optional[str] = None, **kwargs):
        super().__init__(outputs, **kwargs)
        self.headless = headless
        self.block_assets = block_assets
        self.channel = (channel or os.environ.get("SCRAPER_BROWSER_CHANNEL", "")).strip() or None
        self.channel_used = ""
        self._pw = None
        self._browser = None
        self._context = None
        self._page = None
        self._navs = 0

    def _no_answer_hint(self, url: str) -> str:
        return (f"\n   ℹ️  The browser could not load {urlsplit(url).netloc} (timeout / network error). Check that "
                f"{url} opens in a normal browser window on this network, then run again.")

    # ── browser life cycle ─────────────────────────────────────
    @staticmethod
    async def _route(route) -> None:
        try:
            if route.request.resource_type in ("image", "media", "font"):
                await route.abort()
            else:
                await route.continue_()
        except Exception:                 # the page moved on while the request was being handled
            pass

    async def _launch(self) -> None:
        try:
            from playwright.async_api import async_playwright
        except ImportError as e:
            raise RunStopped("Playwright is not installed (pip install playwright) — this site is read through a "
                             "browser") from e
        pw = await async_playwright().start()
        tries = [self.channel] if self.channel else ["chrome", "msedge", None]
        browser, last = None, None
        for ch in tries:
            try:
                opts = {"headless": self.headless}
                if ch:
                    opts["channel"] = ch
                browser = await pw.chromium.launch(**opts)
                self.channel_used = ch or "chromium"
                break
            except Exception as e:
                last = e
        if browser is None:
            await pw.stop()
            raise RunStopped(f"could not start a browser (tried {', '.join(c or 'bundled chromium' for c in tries)}): "
                             f"{str(last).splitlines()[0][:160] if last else ''}")
        self._pw, self._browser = pw, browser
        self._context = await browser.new_context()
        if self.block_assets:
            await self._context.route("**/*", self._route)
        await self._new_page()
        mode = "hidden (headless)" if self.headless else "visible window — leave it open, minimising is fine"
        print(f"   🌐 Browser started: {self.channel_used} {browser.version}, {mode}")

    async def _new_page(self) -> None:
        old = self._page
        self._page = await self._context.new_page()
        if old is not None:
            try:
                await old.close()
            except Exception:
                pass

    async def aclose(self) -> None:
        for closer in (self._context, self._browser):
            if closer is not None:
                try:
                    await closer.close()
                except Exception:
                    pass
        if self._pw is not None:
            try:
                await self._pw.stop()
            except Exception:
                pass
        self._pw = self._browser = self._context = self._page = None

    def _check_alive(self, message: str = "") -> None:
        """The person closed the window → stop the run; do not open it again behind their back."""
        gone = (self._page is None or self._page.is_closed() or not self._browser.is_connected()
                or any(m in message.lower() for m in self._CLOSED_MARKS))
        if gone:
            raise RunStopped("the browser window was closed — stopping (everything read so far is saved)")

    # ── one page ───────────────────────────────────────────────
    async def _fetch(self, url: str, headers: Optional[dict] = None) -> BrowserResponse:
        if self._browser is None:
            await self._launch()
        elif self._navs and self._navs % self.RECYCLE_PAGE_EVERY == 0:
            await self._new_page()
        self._navs += 1
        from playwright.async_api import Error as PwError, TimeoutError as PwTimeout
        try:
            resp = await self._page.goto(url, wait_until="domcontentloaded", timeout=self.NAV_TIMEOUT_MS)
            if resp is None:
                raise BrowserFetchError(f"no response for {url}")
            text = await resp.text()
            return BrowserResponse(resp.status, text, resp.url, dict(resp.headers))
        except PwTimeout as e:
            self._check_alive(str(e))
            raise BrowserTimeout(str(e).splitlines()[0][:200]) from e
        except PwError as e:
            self._check_alive(str(e))
            if "crash" in str(e).lower():
                await self._new_page()
            raise BrowserFetchError(str(e).splitlines()[0][:200]) from e
