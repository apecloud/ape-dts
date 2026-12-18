"""Stream local suite output and replay completed suites as GitHub log groups."""

import os
import sys
import time
from contextlib import contextmanager, nullcontext, redirect_stderr, redirect_stdout
from threading import Event, Lock, Thread, local

from integration import paths
from integration.reporting import console

PROGRESS_SECONDS = 30
OUTPUT_LOCK = Lock()


class WorkerStream(local):
    """Route writes to the current worker's log without redirecting other threads."""

    def __init__(self, stream):
        self.stream = stream

    def write(self, text):
        return self.stream.write(text)

    def flush(self):
        self.stream.flush()

    def isatty(self):
        return self.stream.isatty()


@contextmanager
def parallel_output():
    # stdout and stderr are process-wide. Install one dispatcher for the whole pool.
    with redirect_stdout(WorkerStream(sys.stdout)), redirect_stderr(WorkerStream(sys.stderr)):
        yield


@contextmanager
def capture(stdout, stderr):
    if isinstance(sys.stdout, WorkerStream):
        out, err = sys.stdout.stream, sys.stderr.stream
        sys.stdout.stream, sys.stderr.stream = stdout, stderr
        try:
            yield
        finally:
            sys.stdout.stream, sys.stderr.stream = out, err
    else:
        with redirect_stdout(stdout), redirect_stderr(stderr):
            yield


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
            with OUTPUT_LOCK:
                print(f"⏳ {name} · {elapsed:.0f}s", file=stream, flush=True)

    with OUTPUT_LOCK:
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
    buffered = ci or isinstance(sys.stdout, WorkerStream)
    start = time.monotonic()
    title = entry.config.get("description", entry.name)
    try:
        with log.open("w", encoding="utf-8", buffering=1) as stream:
            stdout = SuiteStream(stream, None if buffered else sys.stdout)
            stderr = SuiteStream(stream, None if buffered else sys.stderr)
            heartbeat = progress(entry.name, start) if buffered else nullcontext()
            with heartbeat, capture(stdout, stderr):
                path = f"🧪 runs/{directory.relative_to(paths.RUNS)}"
                console.status(console.with_description(path, entry.config.get("description")))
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
        if buffered and result.duration_seconds is not None:
            icon = "✅" if result.status == "passed" else "❌"
            label = f"{icon} {title} ({result.duration_seconds:.1f}s)"
            group = console.github_group(console.with_description(label, result.reason)) if ci else nullcontext()
            with OUTPUT_LOCK, group, log.open(encoding="utf-8") as lines:
                if not ci:
                    console.status(label)
                console.replay(lines)
