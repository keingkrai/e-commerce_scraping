"""
browser_benchmark.py — compare browser engines (CloakBrowser / Patchright /
Camoufox) on the same pages of one site, to pick the engine per site.

Each engine opens the SAME list of pages (in the same order, same pacing) and
every visit is scored:
  ok        page loaded, no block markers, product links found (when the site
            has a product-link pattern)
  empty     loaded, no block markers, but no product links — often a soft block
  blocked   captcha / "access denied" / verify page / login wall detected
  error     navigation failed or timed out
plus load time, HTTP status, navigator.webdriver and a screenshot per visit.
The `fingerprint` preset opens bot.sannysoft.com and counts failed checks.

Uses the site's own profile folder (./data/<site>/...), so a logged-in session
is reused; non-default engines get their own copy (…__patchright / …__camoufox,
see scrapers/_browser.py) — log in once per engine for login-only sites.
Don't run it while a scraper for the same site is running (shared profile).

USAGE (from the project root)
    python scripts/browser_benchmark.py --site konvy
    python scripts/browser_benchmark.py --site shopee --engines cloak,camoufox --rounds 2
    python scripts/browser_benchmark.py --site fingerprint
    python scripts/browser_benchmark.py --site konvy --urls https://www.konvy.com/list/?title=mistine
    python scripts/browser_benchmark.py --site custom --profile ./data/konvy/browser_session --urls-file urls.txt

Output: data/browser_benchmark/<site>_<timestamp>/
    results.xlsx   (visits sheet + summary sheet)    screenshots/*.png
"""
from __future__ import annotations

import argparse
import asyncio
import random
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))   # project root
from scrapers._browser import ENGINES, launch_persistent_context_async  # noqa: E402

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())

# ── Site presets ──────────────────────────────────────────────────────────────
# profile  : the scraper's own profile folder (engine suffix added by _browser)
# product  : regex an <a href> must match to count as a product link
# login    : True = pages only work with a logged-in session
PRESETS: dict[str, dict] = {
    "konvy": dict(
        profile="./data/konvy/browser_session", locale="th-TH",
        product=r"konvy\.com/[^/]+/[^/]+-\d+\.html",
        urls=["https://www.konvy.com/",
              "https://www.konvy.com/list/?title=mistine",
              "https://www.konvy.com/brand/mistine-2/",
              "https://www.konvy.com/list/?title=shampoo"]),
    "shopee": dict(
        profile="./data/shopee/my_session", locale="th-TH", login=True,
        product=r"-i\.\d+\.\d+",
        urls=["https://shopee.co.th/",
              "https://shopee.co.th/search?keyword=mistine",
              "https://shopee.co.th/search?keyword=shampoo"]),
    "lazada": dict(
        profile="./data/lazada/my_session", locale="th-TH",
        product=r"/products/[^\"']*-i\d+",
        urls=["https://www.lazada.co.th/",
              "https://www.lazada.co.th/catalog/?q=mistine",
              "https://www.lazada.co.th/catalog/?q=shampoo"]),
    "watsons": dict(
        profile="./data/watsons/browser_session", locale="th-TH",
        product=r"/p/BP_\d+",
        urls=["https://www.watsons.co.th/th/",
              "https://www.watsons.co.th/th/b/brandlist"]),
    "superdrug": dict(
        profile="./data/superdrug/browser_session", locale="en-GB",
        product=r"/p/\d+",
        urls=["https://www.superdrug.com/",
              "https://www.superdrug.com/cerave/b/403790"]),
    "tesco": dict(
        profile="./data/tesco/browser_session", locale="en-GB",
        product=r"/products/\d+",
        urls=["https://www.tesco.com/groceries/en-GB/",
              "https://www.tesco.com/shop/en-GB/search?query=shampoo",
              "https://www.tesco.com/shop/en-GB/search?query=cerave"]),
    "amazon_uk": dict(
        profile="./data/amazon_uk/browser_session", locale="en-GB",
        product=r"/dp/[A-Z0-9]{10}",
        urls=["https://www.amazon.co.uk/",
              "https://www.amazon.co.uk/s?k=shampoo",
              "https://www.amazon.co.uk/s?k=cerave"]),
    "taobao": dict(
        profile="./data/taobao/my_session", locale="th-TH", login=True,
        product=r"item\.taobao\.com|detail\.tmall\.com",
        urls=["https://s.taobao.com/search?q=mistine"]),
    "pinduoduo": dict(
        profile="./data/pinduoduo/my_session", locale="th-TH", login=True,
        product=r"goods_id=\d+",
        urls=["https://mobile.pinduoduo.com/search_result.html?search_key=mistine"]),
    "fingerprint": dict(
        profile="./data/browser_benchmark/profile", locale="th-TH",
        product=None,
        urls=["https://bot.sannysoft.com/"]),
}

# Text that means "we were stopped", checked in URL / title / body (lower-cased).
BLOCK_URL = ["/verify", "/challenge", "captcha", "punish", "login.html", "/ap/signin",
             "validatecaptcha", "x5sec", "/blocked"]
BLOCK_TEXT = [
    "captcha", "access denied", "security check", "verify you are human",
    "are you a robot", "not a robot", "unusual traffic", "pardon our interruption",
    "slide to verify", "เลื่อนเพื่อยืนยัน", "กรุณายืนยันตัวตน", "访问异常", "验证码",
    "请登录", "enter the characters you see below", "request unsuccessful",
    "sorry, you have been blocked", "reference #",
]

TIMEOUT_MS = 60_000


async def _page_text(page) -> str:
    try:
        return (await page.locator("body").inner_text(timeout=5000))[:20000]
    except Exception:
        return ""


async def _product_links(page, pattern: str | None) -> int | None:
    if not pattern:
        return None
    try:
        hrefs = await page.eval_on_selector_all("a[href]", "els => els.map(e => e.href)")
    except Exception:
        return 0
    rx = re.compile(pattern)
    return len({h for h in hrefs if rx.search(h)})


async def _sannysoft_failures(page) -> int | None:
    try:
        # "Chrome (New)" checks for window.chrome — always "failed" on Firefox
        # (Camoufox), which is correct for a Firefox, so it isn't counted.
        return await page.evaluate("""() => [...document.querySelectorAll('td.failed')]
            .filter(td => !(td.parentElement.innerText || '').includes('Chrome (New)')).length""")
    except Exception:
        return None


async def _visit(page, url: str, preset: dict, shot: Path) -> dict:
    row: dict = dict(url=url, status=None, load_s=None, final_url="", title="",
                     verdict="error", markers="", product_links=None,
                     webdriver=None, sannysoft_failed=None, error="")
    t0 = time.perf_counter()
    try:
        resp = await page.goto(url, wait_until="domcontentloaded", timeout=TIMEOUT_MS)
        try:
            await page.wait_for_load_state("networkidle", timeout=15_000)
        except Exception:
            pass                                   # busy pages never go idle — fine
        row["load_s"] = round(time.perf_counter() - t0, 2)
        row["status"] = resp.status if resp else None
    except Exception as e:
        row["load_s"] = round(time.perf_counter() - t0, 2)
        row["error"] = str(e).splitlines()[0][:200]
        try:
            await page.screenshot(path=str(shot))
        except Exception:
            pass
        return row

    await asyncio.sleep(2)                         # let late scripts / redirects settle
    row["final_url"] = page.url
    try:
        row["title"] = (await page.title())[:150]
    except Exception:
        pass
    try:
        row["webdriver"] = await page.evaluate("() => navigator.webdriver")
    except Exception:
        pass

    text = (await _page_text(page)).lower()
    found = [m for m in BLOCK_URL if m in page.url.lower()]
    found += [m for m in BLOCK_TEXT if m in text or m in row["title"].lower()]
    row["markers"] = ", ".join(dict.fromkeys(found))
    row["product_links"] = await _product_links(page, preset.get("product"))
    if "sannysoft" in url:
        row["sannysoft_failed"] = await _sannysoft_failures(page)

    if found or (row["status"] and row["status"] in (403, 429, 503)):
        row["verdict"] = "blocked"
    elif row["product_links"] == 0 and preset.get("product") and not _is_home(url):
        row["verdict"] = "empty"
    else:
        row["verdict"] = "ok"
    try:
        await page.screenshot(path=str(shot), full_page=False)
    except Exception:
        pass
    return row


def _is_home(url: str) -> bool:
    """Home pages often have few product links — don't call them 'empty'."""
    return re.sub(r"https?://[^/]+", "", url).strip("/") in ("", "th", "groceries/en-GB")


async def run_engine(engine: str, site: str, preset: dict, urls: list[str], rounds: int,
                     delay: tuple[float, float], out: Path, headless: bool) -> list[dict]:
    rows: list[dict] = []
    print(f"\n{'═' * 60}\n🚀 {engine}  —  {site}  ({len(urls)} pages × {rounds} rounds)\n{'═' * 60}")
    t0 = time.perf_counter()
    try:
        context = await launch_persistent_context_async(
            preset["profile"], engine=engine, headless=headless,
            viewport={"width": 1366, "height": 768},
            locale=preset.get("locale"), timezone_id="Asia/Bangkok", humanize=True,
        )
    except Exception as e:
        print(f"   ❌ could not launch {engine}: {e}")
        return [dict(engine=engine, site=site, round=0, url="(launch)", verdict="error",
                     error=str(e).splitlines()[0][:200])]
    launch_s = round(time.perf_counter() - t0, 2)
    print(f"   launched in {launch_s}s")

    try:
        page = context.pages[0] if context.pages else await context.new_page()
        n = 0
        for r in range(1, rounds + 1):
            for url in urls:
                if n:
                    await asyncio.sleep(random.uniform(*delay))
                n += 1
                shot = out / "screenshots" / f"{engine}_r{r}_{n:02d}.png"
                row = await _visit(page, url, preset, shot)
                row.update(engine=engine, site=site, round=r, launch_s=launch_s,
                           screenshot=str(shot.relative_to(out)))
                rows.append(row)
                icon = {"ok": "✅", "empty": "⚠️ ", "blocked": "⛔", "error": "❌"}[row["verdict"]]
                extra = f" links={row['product_links']}" if row["product_links"] is not None else ""
                extra += f" [{row['markers']}]" if row["markers"] else ""
                extra += f" sannysoft_failed={row['sannysoft_failed']}" if row["sannysoft_failed"] is not None else ""
                print(f"   {icon} {row['verdict']:<7} {row['load_s']!s:>6}s  {row['status']}  {url}{extra}")
    finally:
        try:
            await context.close()
        except Exception:
            pass
    return rows


def _summary(df: pd.DataFrame) -> pd.DataFrame:
    real = df[df["url"] != "(launch)"]
    if real.empty:
        return pd.DataFrame()
    g = real.groupby("engine", sort=False)
    s = pd.DataFrame({
        "visits": g.size(),
        "ok": g["verdict"].apply(lambda v: (v == "ok").sum()),
        "empty": g["verdict"].apply(lambda v: (v == "empty").sum()),
        "blocked": g["verdict"].apply(lambda v: (v == "blocked").sum()),
        "error": g["verdict"].apply(lambda v: (v == "error").sum()),
        "avg_load_s": g["load_s"].mean().round(2),
        "launch_s": g["launch_s"].first(),
        "avg_product_links": g["product_links"].mean().round(1),
        "webdriver_true": g["webdriver"].apply(lambda v: (v == True).sum()),  # noqa: E712
    })
    s["ok_rate"] = (s["ok"] / s["visits"] * 100).round(0).astype(int).astype(str) + "%"
    if real["sannysoft_failed"].notna().any():
        s["sannysoft_failed"] = g["sannysoft_failed"].max()
    return s.reset_index()


async def main() -> None:
    ap = argparse.ArgumentParser(description="Compare browser engines on one site.")
    ap.add_argument("--site", required=True, choices=sorted(PRESETS) + ["custom"])
    ap.add_argument("--engines", default=",".join(ENGINES),
                    help=f"comma list from {', '.join(ENGINES)} (default: all)")
    ap.add_argument("--urls", nargs="*", help="override the preset's pages")
    ap.add_argument("--urls-file", help="text file, one URL per line")
    ap.add_argument("--profile", help="profile folder (needed for --site custom)")
    ap.add_argument("--rounds", type=int, default=1, help="repeat the page list N times")
    ap.add_argument("--delay", default="8,15", help="seconds between pages, min,max (default 8,15)")
    ap.add_argument("--pause", type=float, default=30, help="seconds between engines (default 30)")
    ap.add_argument("--headless", action="store_true", help="headless (less realistic; default off)")
    a = ap.parse_args()

    if a.site == "custom":
        if not a.profile:
            ap.error("--site custom needs --profile")
        preset = dict(profile=a.profile, locale="th-TH", product=None, urls=[])
    else:
        preset = dict(PRESETS[a.site])
        if a.profile:
            preset["profile"] = a.profile
    urls = list(a.urls or [])
    if a.urls_file:
        urls += [ln.strip() for ln in Path(a.urls_file).read_text(encoding="utf-8").splitlines()
                 if ln.strip() and not ln.startswith("#")]
    urls = urls or preset["urls"]
    if not urls:
        ap.error("no URLs — pass --urls or --urls-file")

    engines = [e.strip().lower() for e in a.engines.split(",") if e.strip()]
    bad = [e for e in engines if e not in ENGINES]
    if bad:
        ap.error(f"unknown engine(s): {bad}")
    lo, hi = (float(x) for x in a.delay.split(","))

    if preset.get("login"):
        print(f"ℹ️  {a.site} needs a logged-in session. Engines other than cloak use their own"
              f" profile — log in once with each (SCRAPER_BROWSER=<engine>, action 0) first,"
              f" or expect 'blocked' (login wall).")

    out = Path("data/browser_benchmark") / f"{a.site}_{datetime.now():%Y%m%d_%H%M%S}"
    (out / "screenshots").mkdir(parents=True, exist_ok=True)

    rows: list[dict] = []
    for i, eng in enumerate(engines):
        if i:
            print(f"\n⏸  {a.pause:.0f}s pause before the next engine …")
            await asyncio.sleep(a.pause)
        rows += await run_engine(eng, a.site, preset, urls, a.rounds, (lo, hi), out, a.headless)

    cols = ["engine", "site", "round", "url", "verdict", "status", "load_s", "launch_s",
            "product_links", "markers", "webdriver", "sannysoft_failed", "title",
            "final_url", "error", "screenshot"]
    df = pd.DataFrame(rows).reindex(columns=cols)
    summary = _summary(df)
    with pd.ExcelWriter(out / "results.xlsx") as xw:
        summary.to_excel(xw, sheet_name="summary", index=False)
        df.to_excel(xw, sheet_name="visits", index=False)

    print(f"\n{'═' * 60}\n📊 Summary — {a.site}\n{'═' * 60}")
    print(summary.to_string(index=False) if not summary.empty else "(no visits)")
    print(f"\n💾 {out / 'results.xlsx'}\n📸 {out / 'screenshots'}")
    print("   Engines differ by luck too — run --rounds 2+ (or on another day) before deciding.")


if __name__ == "__main__":
    asyncio.run(main())
