"""Report suite outcomes in the terminal and the GitHub step summary."""

import json
import os
import subprocess
import unicodedata
from dataclasses import asdict, dataclass
from html import escape

from integration import paths
from integration.reporting import console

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
    print_table(COLUMNS, rows)


def print_table(columns, rows, markdown=False):
    if markdown:
        print("| " + " | ".join(columns) + " |")
        print("|" + " --- |" * len(columns))
        for cells in rows:
            print("| " + " | ".join(escape(cell).replace("|", "&#124;") for cell in cells) + " |")
        return
    widths = [max(map(width, column)) for column in zip(columns, *rows)]
    for index, cells in enumerate([columns, *rows]):
        print(" | ".join(cell + " " * (size - width(cell)) for cell, size in zip(cells, widths)).rstrip())
        if index == 0:
            print("-+-".join("-" * size for size in widths))
    print(flush=True)


def print_resources(report, markdown=False):
    def gib(size):
        return f"{size / 2**30:.2f} GiB"

    title = (f"🖥️ Machine resources · {report['duration_seconds']:.1f}s · "
             f"{report['samples']} samples · {report['interval_seconds']}s interval")
    if markdown:
        print(f"\n**{title}**\n")
    else:
        console.status(title)
    rows = []
    for name, capacity in (
        ("CPU", f"{report['cpus']} vCPUs"),
        ("Memory", gib(report["memory_bytes"])),
        ("Swap", gib(report["swap_bytes"])),
        ("Disk", gib(report["disk_bytes"])),
    ):
        if name == "Swap" and not report["swap_bytes"]:
            continue
        values = report["usage"][name.lower() + "_percent"]
        cells = [f"{values[key]:.1f}%" for key in ("average", "p80", "p95", "peak", "final")]
        rows.append((name, capacity, *cells))
    print_table(("Resource", "Capacity", "Average", "P80", "P95", "Peak", "Final"), rows, markdown)
    if markdown:
        print()
    print(f"Min available · Memory {gib(report['min_memory_available_bytes'])} · "
          f"Disk {gib(report['min_disk_free_bytes'])} · Disk growth {gib(report['disk_growth_bytes'])}")
    totals = report["io"]
    items = [f"{label} {gib(totals[key])}" for key, label in (
        ("read_bytes", "Disk read"), ("write_bytes", "Disk write"),
        ("bytes_recv", "Network RX"), ("bytes_sent", "Network TX"),
    ) if key in totals]
    if items:
        print(("\n" if markdown else "") + " · ".join(items))
    print(flush=True)


def saved_resources(directory):
    path = directory / "resources.json"
    if not path.is_file():
        return
    try:
        print_resources(json.loads(path.read_text(encoding="utf-8")), markdown=True)
    except (OSError, ValueError, TypeError, KeyError):
        print("\n⚠️ Machine resource statistics unavailable\n")


def log_link(directory):
    artifact = directory / "logs-id"
    if not artifact.is_file() or not os.getenv("GITHUB_RUN_ID"):
        return ""
    artifact_id = artifact.read_text(encoding="utf-8").strip()
    if not artifact_id.isdecimal():
        return ""
    repo = f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
    return f"[Download logs]({repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}/artifacts/{artifact_id})"


def print_summary(run, grouped, runners):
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
        title = console.with_description(f"{icon} <code>{runner}</code>", escape(runners[runner].description))
        print(f"<summary>{title} · {passed}/{len(suites)} passed</summary>\n")
        print_table(COLUMNS, rows, markdown=True)
        saved_resources(paths.RUNS / run / runner)
        link = log_link(paths.RUNS / run / runner)
        if link:
            print(f"\n{link}")
        print("\n</details>\n")
    if len(grouped) > 1:
        saved_resources(paths.RUNS / run)
