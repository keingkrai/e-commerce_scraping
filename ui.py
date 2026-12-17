"""
ui.py — look & feel of the scraper CLI  (standard library only)
══════════════════════════════════════════════════════════════════════

One place for how every screen looks and every question is asked, so that
scrap_agent.py only says WHAT to show.

Design rules (see the README):
  • 4 colours + grey on the terminal's own theme, never a background colour:
      cyan = something you can press · green ✓ · yellow ! · red ✗ · grey = hints
  • Colour is never the only signal: every state also has a symbol and words.
    NO_COLOR / TERM=dumb / output redirected to a file → plain text.
  • No closed boxes and no emoji.  Thai vowels / tone marks stack on one cell
    and emoji take two, so len()-based padding goes wrong; width() below counts
    terminal cells instead.
  • Screens are separated by a rule and a breadcrumb — the screen is never
    cleared, so earlier output stays in the scroll-back.
  • One question grammar:  title → grey hint → "❯ [default] ".
    Enter takes the default; a wrong answer asks again, it never exits.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
import time
import unicodedata
from typing import List, Optional, Sequence, Tuple

INDENT = "  "


class Back(Exception):
    """The user typed b at a menu."""


class Quit(Exception):
    """The user typed q at a menu (or there is no input left to read)."""


class Cancelled(Exception):
    """The user declined to start a run (or pressed Ctrl+C at one of its questions)."""


class Interrupted(Cancelled):
    """Ctrl+C stopped a scraper that was running."""


# ════════════════════════════════════════════════════════════════════════════════
# Terminal: colour, encoding, width
# ════════════════════════════════════════════════════════════════════════════════

_STYLES = {"bold": "1", "dim": "90", "cyan": "36", "green": "32",
           "yellow": "33", "red": "31"}
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
_color_on: Optional[bool] = None
stdin_closed = False          # set once input() hits EOF (no terminal attached)
interrupt_cancels = False     # True while a job asks its questions: Ctrl+C then cancels the job


def _enable_windows_vt() -> bool:
    if os.name != "nt":
        return True
    try:
        import ctypes
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.GetStdHandle(-11)                      # STD_OUTPUT_HANDLE
        mode = ctypes.c_uint()
        if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            return False
        return bool(kernel32.SetConsoleMode(handle, mode.value | 0x0004))  # VT processing
    except Exception:
        return False


def color_enabled() -> bool:
    global _color_on
    if _color_on is None:
        _color_on = bool(
            sys.stdout.isatty()
            and not os.environ.get("NO_COLOR")
            and os.environ.get("TERM") != "dumb"
            and _enable_windows_vt()
        )
    return _color_on


def set_color(flag: Optional[bool]) -> None:
    """Force colour on / off (None = detect again). Used by tests."""
    global _color_on
    _color_on = flag


def paint(text: str, *styles: str) -> str:
    if not styles or not color_enabled():
        return text
    return f"\x1b[{';'.join(_STYLES[s] for s in styles)}m{text}\x1b[0m"


def _safe_stdio() -> None:
    """A redirected stdout may use a legacy code page; never crash on ✓ or Thai."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")
        except Exception:
            pass


_safe_stdio()


def strip_ansi(text: str) -> str:
    return _ANSI.sub("", text)


def width(text: str) -> int:
    """Terminal cells the text takes: combining marks (Thai vowels / tone marks) = 0,
    East-Asian wide characters and emoji = 2, everything else = 1."""
    cells = 0
    for ch in strip_ansi(text):
        if unicodedata.combining(ch) or unicodedata.category(ch) in ("Mn", "Me", "Cf"):
            continue
        cells += 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1
    return cells


def pad(text: str, cells: int) -> str:
    return text + " " * max(cells - width(text), 0)


def truncate(text: str, cells: int) -> str:
    if width(text) <= cells:
        return text
    out = ""
    for ch in text:
        if width(out + ch) > cells - 1:
            break
        out += ch
    return out + "…"


def wrap(text: str, cells: int) -> List[str]:
    """Greedy word wrap by terminal cells (words are separated by spaces)."""
    lines: List[str] = []
    for paragraph in text.split("\n"):
        line = ""
        for word in paragraph.split(" "):
            if not line:
                line = word
            elif width(line) + 1 + width(word) <= cells:
                line += " " + word
            else:
                lines.append(line)
                line = word
        lines.append(line)
    return lines or [""]


def _cols() -> int:
    return min(max(shutil.get_terminal_size((80, 24)).columns, 60), 80)


def fmt_duration(seconds: float) -> str:
    seconds = int(round(seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours} ชั่วโมง {minutes} นาที"
    if minutes:
        return f"{minutes} นาที {secs} วินาที"
    return f"{secs} วินาที"


def fmt_eta(seconds: float) -> str:
    """A rough time-left: 40 วินาที · 7 นาที · 2 ชม. 10 นาที (rounded, since it is a guess)."""
    seconds = max(0.0, seconds)
    if seconds < 90:
        return f"{max(5, int(round(seconds / 5)) * 5)} วินาที"
    minutes = int(round(seconds / 60))
    if minutes < 90:
        return f"{minutes} นาที"
    hours, rest = divmod(minutes, 60)
    return f"{hours} ชม. {rest} นาที" if rest else f"{hours} ชม."


# ════════════════════════════════════════════════════════════════════════════════
# Static pieces: banner, breadcrumb, rule, sections, notes, status lines
# ════════════════════════════════════════════════════════════════════════════════

def rule() -> None:
    print(INDENT + paint("─" * min(_cols() - 4, 64), "dim"))


def banner(name: str, tagline: str) -> None:
    print()
    print(INDENT + paint(name, "bold") + "   " + paint(tagline, "dim"))
    rule()


def title(*crumbs: str, step: str = "", blank: bool = True) -> None:
    """Breadcrumb header:  Scraper Agent › Shopee › เลือกงาน  · ขั้น 2/3
    blank=False when the next thing printed starts with its own blank line (a question)."""
    parts = [paint(c, "bold") if i == 0 else c for i, c in enumerate(crumbs)]
    line = paint(" › ", "dim").join(parts)
    if step:
        line += paint(f"  · {step}", "dim")
    print()
    print(INDENT + line)
    rule()
    if blank:
        print()


def plain_title(text: str) -> str:
    """Drop the emoji the old headers started with (they were 2 cells wide and clashed)."""
    return re.sub(r"^[^\w\(\[]+", "", text.strip()).strip()


def heading(text: str) -> None:
    """A free-standing section title (used by the legacy print_header calls)."""
    print()
    print(INDENT + paint(plain_title(text), "bold"))
    rule()


def section(name: str, tag: str = "") -> None:
    print(INDENT + paint(name, "bold") + (" " + paint(tag, "dim") if tag else ""))


def footer(hint: str) -> None:
    print()
    rule()
    print(INDENT + paint(hint, "dim"))


def note(*lines: str) -> None:
    """Grey hint lines behind a left rail."""
    cells = _cols() - len(INDENT) - 4
    for raw in lines:
        for line in wrap(raw, cells):
            print(INDENT + paint("│ " + line, "dim"))


def explain(*lines: str) -> None:
    """A normal-colour paragraph behind a grey rail (longer explanations)."""
    cells = _cols() - len(INDENT) - 4
    print()
    for raw in lines:
        for line in wrap(raw, cells):
            print(INDENT + paint("│", "dim") + " " + line)


def ok(text: str) -> None:
    print(INDENT + paint("✓", "green") + " " + text)


def info(text: str) -> None:
    print(INDENT + paint("·", "dim") + " " + text)


def warn(text: str) -> None:
    print(INDENT + paint("!", "yellow") + " " + text)


def fail(text: str) -> None:
    print(INDENT + paint("✗ " + text, "red"))


def attention(heading_text: str, *lines: str, bell: bool = False) -> None:
    """A block that needs the user's eyes: yellow rail, heading, lines."""
    rail = paint("┃", "yellow")
    cells = _cols() - len(INDENT) - 4
    print()
    print(INDENT + rail + " " + paint("! " + heading_text, "yellow"))
    for raw in lines:
        for line in wrap(raw, cells):
            print(INDENT + rail + "  " + line)
    if bell and sys.stdout.isatty():
        print("\a", end="", flush=True)


def kv(rows: Sequence[Tuple[str, str]]) -> None:
    """Label / value rows, labels grey and aligned."""
    label_w = max((width(k) for k, _ in rows), default=0) + 2
    cells = _cols() - len(INDENT) - label_w - 2
    for label, value in rows:
        lines = wrap(str(value), cells)
        print(INDENT + "  " + paint(pad(label, label_w), "dim") + lines[0])
        for line in lines[1:]:
            print(INDENT + "  " + " " * label_w + line)


# ── menus ─────────────────────────────────────────────────────────────────────────

def menu_item(key, name: str, desc: str = "", *, key_w: int = 3, name_w: int = 0) -> None:
    """  11  Name…………  grey description (wrapped under itself)"""
    head = INDENT + paint(str(key).rjust(key_w), "cyan") + "  " + pad(name, name_w)
    if not desc:
        print(head.rstrip())
        return
    prefix_w = len(INDENT) + key_w + 2 + name_w + 2
    lines = wrap(desc, max(_cols() - prefix_w, 24))
    print(head + "  " + paint(lines[0], "dim"))
    for line in lines[1:]:
        print(" " * prefix_w + paint(line, "dim"))


def option(key, label: str, sub: str = "", *, key_w: int = 3) -> None:
    """A two-line choice:  key  Label  /  grey sentence under it."""
    print(INDENT + paint(str(key).rjust(key_w), "cyan") + "  " + paint(label, "bold"))
    cells = _cols() - len(INDENT) - key_w - 4
    for line in wrap(sub, cells) if sub else []:
        print(INDENT + " " * (key_w + 2) + paint(line, "dim"))


# ════════════════════════════════════════════════════════════════════════════════
# Answers log  (feeds the "check before you start" screen)
# ════════════════════════════════════════════════════════════════════════════════

_answers: List[Tuple[str, str]] = []


def record(label: str, value: str) -> None:
    _answers.append((label.rstrip("?？ ").strip(), value))


def take_answers() -> List[Tuple[str, str]]:
    taken = list(_answers)
    _answers.clear()
    return taken


def clear_answers() -> None:
    _answers.clear()


# ════════════════════════════════════════════════════════════════════════════════
# Questions
# ════════════════════════════════════════════════════════════════════════════════

def prompt(default_label: str = "", kind: str = "") -> str:
    text = INDENT + paint("❯", "cyan") + " "
    if kind:
        text += paint(kind, "dim") + " "
    if default_label:
        text += paint(f"[{default_label}]", "dim") + " "
    return text


def read(prompt_text: str, default: str = "") -> str:
    """input() that falls back to `default` instead of crashing when stdin hits EOF."""
    global stdin_closed
    try:
        return input(prompt_text)
    except EOFError:
        stdin_closed = True
        print()
        warn("ไม่มี input ให้อ่าน (EOF) — ใช้ค่าเริ่มต้น" + (f" '{default}'" if default else ""))
        return default
    except KeyboardInterrupt:
        if not interrupt_cancels:
            raise                        # at a menu: Ctrl+C leaves the program, as ever
        print()
        raise Cancelled("Ctrl+C at a question")


def head(question: str, hint: str = "") -> None:
    """A question's title line and grey hint (what the ask_* functions print first)."""
    print()
    print(INDENT + paint(question, "bold"))
    if hint:
        note(*hint.split("\n"))


_head = head


def ask_text(question: str, hint: str = "", default: str = "", *,
             strip_quotes: bool = False, required: bool = False) -> str:
    _head(question, hint)
    while True:
        raw = read(prompt(default), default).strip()
        if strip_quotes:
            raw = raw.strip('"').strip("'")
        value = raw or default
        if value or not required or stdin_closed:
            break
        fail("ยังไม่ได้พิมพ์อะไร — ลองใหม่")
    record(question, truncate(value, 60) if value else "—")
    return value


def ask_list(question: str, hint: str = "", default: Optional[Sequence[str]] = None) -> List[str]:
    _head(question, hint or "คั่นด้วยคอมมาได้หลายรายการ")
    default = list(default or [])
    raw = read(prompt(", ".join(default)), "")
    items = [part.strip() for part in re.split(r"[,，]", raw) if part.strip()] or default
    shown = truncate(", ".join(items), 56) + (f"  ({len(items)} รายการ)" if len(items) > 1 else "")
    record(question, shown if items else "—")
    return items


def ask_int(question: str, default: int, lo: int, hi: int, hint: str = "", zero: str = "") -> int:
    """Whole number from lo to hi; Enter = default; anything else asks again.
    `zero` is the wording shown for 0 in the review (e.g. "ทั้งหมด")."""
    _head(question, hint)
    while True:
        raw = read(prompt(f"{default:,}" if default >= 10000 else str(default)), str(default)).strip().replace(",", "")
        if not raw:
            value = default
        elif raw.isdigit() and lo <= int(raw) <= hi:
            value = int(raw)
        else:
            if stdin_closed:
                value = default
            else:
                fail(f"ใส่ตัวเลขตั้งแต่ {lo:,} ถึง {hi:,} — ลองใหม่")
                continue
        record(question, zero if (value == 0 and zero) else f"{value:,}")
        return value


_YES = {"y", "yes", "ใช่", "ครับ", "ค่ะ", "1"}
_NO = {"n", "no", "ไม่", "ไม่ใช่", "0"}


def ask_yes_no(question: str, default: bool = True, hint: str = "",
               yes: str = "ใช่", no: str = "ไม่") -> bool:
    """y / n.  `yes` / `no` are the words shown in the review (e.g. "ทำต่อ" / "เริ่มใหม่")."""
    _head(question, hint)
    while True:
        raw = read(prompt("y" if default else "n", "y/n"), "y" if default else "n").strip().lower()
        if not raw:
            value = default
        elif raw in _YES:
            value = True
        elif raw in _NO:
            value = False
        elif stdin_closed:
            value = default
        else:
            fail("พิมพ์ y (ใช่) หรือ n (ไม่) — หรือกด Enter เพื่อใช้ค่าในวงเล็บ")
            continue
        record(question, yes if value else no)
        return value


def ask_choice(question: str, options: Sequence[Tuple[str, str, str]], default: Optional[str] = None,
               hint: str = "", nav: bool = False) -> str:
    """Pick one of options = [(key, label, description), …]; returns the key.
    nav=True also accepts b (raises Back) and q (raises Quit)."""
    _head(question, hint)
    key_w = max(3, max(len(k) for k, _, _ in options))
    name_w = max(width(n) for _, n, _ in options)
    for key, label, desc in options:
        menu_item(key, label, desc, key_w=key_w, name_w=name_w)
    keys = {k.lower(): (k, n) for k, n, _ in options}
    accepted = " / ".join(k for k, _, _ in options)
    while True:
        raw = read(prompt(default or ""), default or "").strip().lower()
        if nav and raw in ("b", "back"):
            raise Back
        if nav and raw in ("q", "quit", "exit"):
            raise Quit
        raw = raw or (default or "").lower()
        if raw in keys:
            key, label = keys[raw]
            record(question, label)
            return key
        if stdin_closed:
            key, label = keys.get((default or "").lower(), (options[0][0], options[0][1]))
            record(question, label)
            return key
        fail(f"พิมพ์ {accepted}" + (" (b = ย้อนกลับ · q = ออก)" if nav else ""))


# ════════════════════════════════════════════════════════════════════════════════
# Check-before-start screen and run summary
# ════════════════════════════════════════════════════════════════════════════════

def review(crumbs: Sequence[str], rows: Sequence[Tuple[str, str]]) -> bool:
    """Show what is about to run; Enter starts, n cancels."""
    title(*crumbs, "ตรวจก่อนเริ่ม")
    kv(rows)
    footer("Enter = เริ่ม · n = ยกเลิก — อยากแก้คำตอบ ให้ยกเลิกแล้วเริ่มข้อนี้ใหม่")
    while True:
        raw = read(prompt(), "").strip().lower()
        if raw in ("", "y", "yes", "ใช่"):
            return True
        if raw in ("n", "no", "q", "ไม่"):
            return False
        if stdin_closed:
            return True
        fail("กด Enter เพื่อเริ่ม หรือพิมพ์ n เพื่อยกเลิก")


def open_path(path: str) -> bool:
    """Open a folder / file with the system's default app (Windows: Explorer)."""
    try:
        if hasattr(os, "startfile"):
            os.startfile(path)                       # type: ignore[attr-defined]
            return True
    except OSError:
        pass
    return False


# ════════════════════════════════════════════════════════════════════════════════
# Output filter: one look for the lines the scrapers print themselves
# ════════════════════════════════════════════════════════════════════════════════
#
# The scrapers print ~1,000 lines of their own and nearly all open with an emoji (✅ ❌ ⚠️ 💾 …).
# Emoji are 1 cell wide in some terminals and 2 in others, so they break alignment, and they
# make a run look unlike the menus around it.  Rather than editing every print(), the filter
# wraps sys.stdout:
#   · a line that opens with a status emoji gets the matching ✓ ! ✗ (coloured) or · symbol;
#   · a "[i/n]" counter gets  "· 24% · เหลือ ~7 นาที"  added at the end of its line.
# Nothing else is touched.  SCRAPER_RAW_OUTPUT=1 switches the whole thing off.

_STATUS_MARK = {"✅": ("✓", "green"), "❌": ("✗", "red"), "🛑": ("✗", "red"),
                "⚠": ("!", "yellow"), "⏸": ("!", "yellow")}
_PLAIN_BMP_MARKS = frozenset("⏭⏹⏳⚡ℹ✨❗❓")        # other emoji below U+1F000 that scrapers open lines with
_LEADING_MARK = re.compile(r"^(\s*)(\S)️?(?=\s|$)")
_COUNTER = re.compile(r"\[(\d{1,6})\s*/\s*(\d{1,6})\]")


def _restyle(line: str) -> str:
    m = _LEADING_MARK.match(line)
    if not m:
        return line
    indent, mark = m.group(1), m.group(2)
    if mark in _STATUS_MARK:
        symbol, colour = _STATUS_MARK[mark]
        symbol = paint(symbol, colour)
    elif ord(mark) >= 0x1F000 or mark in _PLAIN_BMP_MARKS:
        symbol = "·"
    else:
        return line                      # ✓ ✗ ❯ │ ─ … — our own symbols stay as they are
    rest = line[m.end():].lstrip(" ")
    return f"{indent}{symbol} {rest}" if rest else f"{indent}{symbol}"


class _Counters:
    """Remembers when each "[i/n]" counter advanced, to estimate the time left.

    Keyed by n, so a loop of 50 and a nested loop of 8 are followed separately.  The pace is a
    moving average of seconds per step over the steps that took real time (>= 1 s): an item
    that was skipped ("already collected") costs ~0 s and would make the estimate far too
    hopeful.  If the rest also turn out to be skipped the estimate errs the safe way (too long).
    It appears after 3 real steps and 15 seconds."""

    def __init__(self) -> None:
        self._by_total: dict = {}

    def suffix(self, i: int, n: int, now: Optional[float] = None) -> str:
        if n < 5 or not 1 <= i <= n:
            return ""
        now = time.monotonic() if now is None else now
        st = self._by_total.get(n)
        if st is None or i < st["i"] or now - st["t"] > 1800:        # a new loop (or a new run)
            st = self._by_total[n] = {"i": i, "t": now, "t0": now, "ema": None, "real": 0, "eta": None}
        elif i > st["i"]:
            step = (now - st["t"]) / (i - st["i"])
            if step >= 1.0:
                st["ema"] = step if st["ema"] is None else 0.7 * st["ema"] + 0.3 * step
                st["real"] += 1
            st["i"], st["t"] = i, now
            ready = st["real"] >= 3 and now - st["t0"] >= 15 and i < n
            st["eta"] = st["ema"] * (n - i) if ready else None
        # i == st["i"]: the same counter printed twice (start line, then done line) — repeat the estimate
        text = f" · {int(i * 100 / n)}%"
        if st["eta"] is not None:
            text += f" · เหลือ ~{fmt_eta(st['eta'])}"
        return paint(text, "dim")


_counters = _Counters()


def filter_text(text: str) -> str:
    """What the filter does to one write() — exposed so it can be tested without a terminal."""
    if not text.strip():
        return text
    parts = text.split("\n")
    for k, part in enumerate(parts):
        if not part.strip():
            continue
        part = _restyle(part)
        m = _COUNTER.search(part)
        if m:
            part += _counters.suffix(int(m.group(1)), int(m.group(2)))
        parts[k] = part
    return "\n".join(parts)


class _FilteredStdout:
    def __init__(self, raw) -> None:
        self._raw = raw

    def write(self, text):
        if isinstance(text, str):
            self._raw.write(filter_text(text))
            return len(text)
        return self._raw.write(text)

    def __getattr__(self, name):                 # flush, isatty, fileno, encoding, buffer, reconfigure …
        return getattr(self._raw, name)


def install_output_filter() -> bool:
    if os.environ.get("SCRAPER_RAW_OUTPUT") or isinstance(sys.stdout, _FilteredStdout):
        return False
    sys.stdout = _FilteredStdout(sys.stdout)
    return True


def remove_output_filter() -> None:
    if isinstance(sys.stdout, _FilteredStdout):
        sys.stdout = sys.stdout._raw


class Stopwatch:
    def __init__(self) -> None:
        self.t0 = time.time()

    @property
    def elapsed(self) -> float:
        return time.time() - self.t0
