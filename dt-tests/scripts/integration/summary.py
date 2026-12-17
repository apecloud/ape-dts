"""Report suite outcomes in the terminal and the GitHub step summary."""

import json
import os
import subprocess
import unicodedata
from dataclasses import asdict, dataclass
from html import escape

from . import console, paths
from .suites import with_description

STAGES = {"prepare": "Suite setup", "up": "Container startup", "test": "Tests", "down": "Container cleanup"}
STATUS = {"passed": "✅ Passed", "failed": "❌ Failed", "skipped": "⏭ Skipped", "missing": "⚠️ No result"}
COLUMNS = ("Suite", "Result", "Time", "Description", "Reason")


def failure_reason(stage, exc):
    if isinstance(exc, KeyboardInterrupt):
        return "Interrupted"
    if isinstance(exc, subprocess.CalledProcessError):
        if stage == "test":
            return exc.output or f"nextest exited with code {exc.returncode}"
        return f"Docker Compose exited with code {exc.returncode}"
    if isinstance(exc, OSError):
        return exc.strerror or type(exc).__name__
    # Configuration errors may include credentials or whole input lines.
    if stage == "prepare":
        if str(exc).startswith(("no saved Compose", "missing saved environment")):
            return "Saved environment not found"
        return "Could not prepare configuration"
    # Keep raw Docker diagnostics in compose.log, out of public job summaries.
    if isinstance(exc.__cause__, subprocess.CalledProcessError):
        stderr = (exc.__cause__.stderr or "").lower()
        if "port is already allocated" in stderr or "address already in use" in stderr:
            return "Host port already in use"
        if "cannot connect to the docker daemon" in stderr or "failed to connect to the docker" in stderr:
            return "Docker daemon unavailable"
    return console.ANSI.sub("", str(exc)).partition(" (see ")[0].split("\n")[0][:140]


@dataclass
class Result:
    status: str = "failed"
    stage: str = "prepare"
    duration_seconds: float | None = None
    reason: str = ""
    description: str | None = None

    def fail(self, exc):
        detail = f"{STAGES[self.stage]}: {failure_reason(self.stage, exc)}"
        self.reason = f"{self.reason} / {detail}" if self.reason else detail
        self.status = "failed"

    def save(self, directory):
        path = directory / "results/summary.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(asdict(self), indent=2) + "\n", encoding="utf-8")


def row(name, suite, result):
    duration = "-" if result.duration_seconds is None else f"{result.duration_seconds:.1f}s"
    reason = result.reason
    if result.status == "failed" and not reason:
        reason = STAGES.get(result.stage, result.stage)
    description = result.description if result.description is not None else suite.get("description", "-")
    return name, STATUS[result.status], duration, description, reason or "-"


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in ("W", "F") else 1 for c in text)


def print_local(selected, results):
    rows = []
    passed = 0
    multiple = len({entry.runner for entry in selected}) > 1
    for entry, result in zip(selected, results):
        name = f"{entry.runner} / {entry.name}" if multiple else entry.name
        passed += result.status == "passed"
        rows.append(row(name, entry.config, result))

    console.status(f"\n📊 Suite summary · {passed}/{len(rows)} passed")
    widths = [max(map(width, column)) for column in zip(COLUMNS, *rows)]
    for index, cells in enumerate([COLUMNS, *rows]):
        print(" | ".join(cell + " " * (size - width(cell)) for cell, size in zip(cells, widths)).rstrip())
        if index == 0:
            print("-+-".join("-" * size for size in widths))
    print(flush=True)


def log_link(directory):
    artifact = directory / "logs-id"
    if not artifact.is_file() or not os.getenv("GITHUB_RUN_ID"):
        return ""
    artifact_id = artifact.read_text(encoding="utf-8").strip()
    if not artifact_id.isdecimal():
        return ""
    repo = f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
    return f"[Download logs]({repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}/artifacts/{artifact_id})"


def print_summary(run, grouped, descriptions):
    print("## Integration tests\n")
    for runner, suites in grouped.items():
        passed = 0
        failed = False
        stopped = False
        rows = []
        for name, suite in suites:
            path = paths.compose_path(run, runner, name).parent / "results/summary.json"
            if path.is_file():
                result = Result(**json.loads(path.read_text(encoding="utf-8")))
                passed += result.status == "passed"
                failed |= result.status == "failed"
                stopped |= result.status == "failed" and result.stage == "down"
            elif stopped:
                result = Result("skipped", reason="Cleanup failed")
            else:
                result = Result("missing", reason="No saved result")
            rows.append(row(name, suite, result))

        icon = "❌" if failed else "✅" if passed == len(suites) else "⚠️"
        print("<details open>")
        title = with_description(f"{icon} <code>{runner}</code>", escape(descriptions[runner]))
        print(f"<summary>{title} · {passed}/{len(suites)} passed</summary>\n")
        print("| " + " | ".join(COLUMNS) + " |")
        print("|" + " --- |" * len(COLUMNS))
        for cells in rows:
            print("| " + " | ".join(escape(cell).replace("|", "&#124;") for cell in cells) + " |")
        link = log_link(paths.RUNS / run / runner)
        if link:
            print(f"\n{link}")
        print("\n</details>\n")
