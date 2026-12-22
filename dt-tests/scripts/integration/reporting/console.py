"""Human-readable status lines for suite runs."""

import os
import re
import sys
from contextlib import contextmanager
from uuid import uuid4

CYAN, GREEN, YELLOW, RED = 36, 32, 33, 31
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def use_color(stream):
    mode = os.environ.get("CARGO_TERM_COLOR")
    if os.environ.get("NO_COLOR") or mode == "never":
        return False
    return mode == "always" or stream.isatty() or os.environ.get("GITHUB_ACTIONS") == "true"


def status(message, color=CYAN):
    stream = sys.stderr if color in (YELLOW, RED) else sys.stdout
    if use_color(stream):
        message = f"\033[1;{color}m{message}\033[0m"
    print(message, file=stream, flush=True)


@contextmanager
def github_group(label):
    # Treat replayed output as text even when a test prints workflow commands.
    token = uuid4().hex
    title = " ".join(ANSI.sub("", label).splitlines()).replace("%", "%25")
    print(f"::group::{title}", flush=True)
    try:
        print(f"::stop-commands::{token}", flush=True)
        yield
    finally:
        print(f"\n::{token}::")
        print("::endgroup::", flush=True)


def replay(lines):
    colors = {"✅": GREEN, "❌": RED, "⚠️": YELLOW, "🐳": GREEN, "🧹": GREEN, "🧪": CYAN, "📊": CYAN}
    colored = use_color(sys.stdout)
    for line in lines:
        color = colors.get(line.partition(" ")[0]) if colored else None
        if color:
            print(f"\033[1;{color}m{line.rstrip()}\033[0m")
        else:
            print(line, end="")


def with_description(text, detail):
    return f"{text} — {detail}" if detail else text
