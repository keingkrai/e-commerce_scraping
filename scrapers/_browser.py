"""
_browser.py — one launcher for every scraper, with a switchable browser engine.

Every scraper imports `launch_persistent_context_async` from here instead of
from cloakbrowser, so the engine can be swapped without touching scraper code:

    SCRAPER_BROWSER=cloak       (default) CloakBrowser — stealth Chromium + humanize
    SCRAPER_BROWSER=patchright  Patchright — Playwright with the CDP leaks patched
    SCRAPER_BROWSER=camoufox    Camoufox — Firefox with C++-level fingerprint spoofing

    # PowerShell
    $env:SCRAPER_BROWSER = "patchright"; python scrap_agent.py
    # Git Bash
    SCRAPER_BROWSER=camoufox python scrap_agent.py

Per-site override (wins over SCRAPER_BROWSER): SCRAPER_BROWSER_<SITE>, where
<SITE> is the folder name under ./data, e.g. SCRAPER_BROWSER_SHOPEE=camoufox.

Profiles
  Chromium and Firefox profiles can't be shared, and Patchright's Chromium is a
  different build from CloakBrowser's, so each non-default engine gets its own
  profile folder next to the original: ./data/shopee/my_session__camoufox.
  Sites that need a login (Shopee, Lazada, Pinduoduo, Taobao) need action 0
  run once per engine.

Behaviour differences
  • humanize: CloakBrowser and Camoufox move the mouse / type like a person.
    Patchright has no such mode — the flag is dropped for it.
  • viewport: Patchright and Camoufox look most natural without viewport
    emulation (real window size / generated screen), so the viewport the
    scraper asks for is used as the window size instead.
  • Patchright uses installed Google Chrome when present (channel="chrome",
    the setup Patchright recommends), else its bundled Chromium.
    Force one with SCRAPER_BROWSER_CHANNEL=chrome | chromium.

The returned object is a normal Playwright BrowserContext in every case;
`await context.close()` also shuts down the engine's driver.
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

ENGINES = ("cloak", "patchright", "camoufox")
DEFAULT_ENGINE = "cloak"


def _site_of(user_data_dir: str | os.PathLike) -> str:
    """'./data/shopee/my_session' -> 'shopee' (the folder under ./data)."""
    parts = Path(user_data_dir).parts
    if "data" in parts:
        i = parts.index("data")
        if i + 1 < len(parts):
            return parts[i + 1]
    return ""


def engine_for(user_data_dir: str | os.PathLike = "") -> str:
    """Engine chosen for a profile: per-site env var, then global, then default."""
    site = _site_of(user_data_dir)
    raw = ""
    if site:
        key = "SCRAPER_BROWSER_" + re.sub(r"\W", "_", site).upper()
        raw = os.environ.get(key, "")
    raw = (raw or os.environ.get("SCRAPER_BROWSER", "") or DEFAULT_ENGINE).strip().lower()
    if raw not in ENGINES:
        raise ValueError(f"Unknown SCRAPER_BROWSER '{raw}' — use one of: {', '.join(ENGINES)}")
    return raw


def profile_dir(user_data_dir: str | os.PathLike, engine: str) -> str:
    """CloakBrowser keeps the original folder; other engines get a suffixed one."""
    p = str(user_data_dir).rstrip("/\\")
    return p if engine == DEFAULT_ENGINE else f"{p}__{engine}"


def _wrap_close(context, stop) -> None:
    """Make context.close() also stop the engine's driver process."""
    original_close = context.close

    async def close(*args, **kwargs):
        try:
            await original_close(*args, **kwargs)
        finally:
            await stop()

    context.close = close


async def launch_persistent_context_async(
    user_data_dir: str | os.PathLike,
    *,
    headless: bool = False,
    viewport: dict | None = None,
    locale: str | None = None,
    timezone_id: str | None = None,
    humanize: bool = False,
    engine: str | None = None,
    **kwargs: Any,
):
    """Drop-in for cloakbrowser.launch_persistent_context_async (the subset the
    scrapers use). Returns a Playwright BrowserContext."""
    engine = (engine or engine_for(user_data_dir)).lower()
    udd = profile_dir(user_data_dir, engine)
    Path(udd).mkdir(parents=True, exist_ok=True)
    print(f"   🌐 Browser engine: {engine}  (profile: {udd})")

    if engine == "cloak":
        from cloakbrowser import launch_persistent_context_async as _cloak_launch
        opts: dict[str, Any] = dict(headless=headless, humanize=humanize, **kwargs)
        if viewport is not None:
            opts["viewport"] = viewport
        if locale:
            opts["locale"] = locale
        if timezone_id:
            opts["timezone_id"] = timezone_id
        return await _cloak_launch(udd, **opts)

    if engine == "patchright":
        from patchright.async_api import async_playwright

        pw = await async_playwright().start()
        opts = dict(headless=headless, no_viewport=True, **kwargs)
        if viewport:
            opts.setdefault("args", []).append(
                f"--window-size={viewport['width']},{viewport['height'] + 85}"
            )
        if locale:
            opts["locale"] = locale
        if timezone_id:
            opts["timezone_id"] = timezone_id

        channel = os.environ.get("SCRAPER_BROWSER_CHANNEL", "").strip().lower()
        try:
            if channel in ("", "chrome"):
                try:
                    context = await pw.chromium.launch_persistent_context(udd, channel="chrome", **opts)
                except Exception as e:
                    if channel == "chrome":
                        raise
                    print(f"   ℹ️  Google Chrome not usable ({str(e).splitlines()[0][:80]}) — using bundled Chromium")
                    context = await pw.chromium.launch_persistent_context(udd, **opts)
            else:
                context = await pw.chromium.launch_persistent_context(udd, **opts)
        except BaseException:
            await pw.stop()
            raise
        _wrap_close(context, pw.stop)
        return context

    if engine == "camoufox":
        from camoufox.async_api import AsyncNewBrowser
        from playwright.async_api import async_playwright

        pw = await async_playwright().start()
        opts = dict(
            headless=headless,
            persistent_context=True,
            user_data_dir=udd,
            humanize=humanize or None,
            **kwargs,
        )
        if viewport:
            opts["window"] = (viewport["width"], viewport["height"] + 85)
        if locale:
            opts["locale"] = locale
        if timezone_id:
            opts["timezone_id"] = timezone_id
        try:
            context = await AsyncNewBrowser(pw, **opts)
        except BaseException:
            await pw.stop()
            raise
        _wrap_close(context, pw.stop)
        return context

    raise ValueError(f"Unknown engine '{engine}' — use one of: {', '.join(ENGINES)}")
