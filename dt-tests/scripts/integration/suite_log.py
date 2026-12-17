"""Stream local suite output and replay completed suites as GitHub log groups."""

import os
import sys
import time
from contextlib import contextmanager, nullcontext, redirect_stderr, redirect_stdout
from threading import Event, Thread

from . import console, paths
from .suites import with_description

PROGRESS_SECONDS = 30


class SuiteStream:
    """Write plain text to disk and optionally mirror the original colored stream."""

    def __init__(self, log, live):
        self.log = log
        self.live = live

    def write(self, text):
        self.log.write(console.ANSI.sub("", text))
        if self.live:
            self.live.write(text)
        return len(text)

    def flush(self):
        self.log.flush()
        if self.live:
            self.live.flush()

    def isatty(self):
        return self.live is not None and self.live.isatty()


@contextmanager
def progress(name, start):
    stream = sys.stdout
    done = Event()

    def heartbeat():
        while not done.wait(PROGRESS_SECONDS):
            elapsed = time.monotonic() - start
            print(f"⏳ {name} · {elapsed:.0f}s", file=stream, flush=True)

    console.status(f"▶ Running {name}")
    thread = Thread(target=heartbeat, daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()


@contextmanager
def record(directory, entry, result):
    log = directory / "logs/suite.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    ci = os.environ.get("GITHUB_ACTIONS") == "true"
    start = time.monotonic()
    title = entry.config.get("description", entry.name)
    try:
        with log.open("w", encoding="utf-8", buffering=1) as stream:
            stdout = SuiteStream(stream, None if ci else sys.stdout)
            stderr = SuiteStream(stream, None if ci else sys.stderr)
            heartbeat = progress(entry.name, start) if ci else nullcontext()
            with heartbeat, redirect_stdout(stdout), redirect_stderr(stderr):
                path = f"🧪 runs/{directory.relative_to(paths.RUNS)}"
                console.status(with_description(path, entry.config.get("description")))
                try:
                    yield
                except (Exception, KeyboardInterrupt) as exc:
                    if not result.reason:
                        result.fail(exc)
                    console.status(f"❌ {result.reason}", console.RED)
                    raise
                finally:
                    result.duration_seconds = round(time.monotonic() - start, 3)
    finally:
        if ci and result.duration_seconds is not None:
            icon = "✅" if result.status == "passed" else "❌"
            label = f"{icon} {title} ({result.duration_seconds:.1f}s)"
            with console.github_group(with_description(label, result.reason)), log.open(encoding="utf-8") as lines:
                console.replay(lines)
