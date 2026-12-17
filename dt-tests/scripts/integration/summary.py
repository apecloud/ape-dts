"""Build the GitHub step summary from the planned suites and their saved results."""

import json
import os
from html import escape

from . import paths
from .suites import with_description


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
        lines = []
        for index, (name, suite) in enumerate(suites):
            result = paths.compose_path(run, runner, name).parent / "results/summary.json"
            if result.is_file():
                data = json.loads(result.read_text(encoding="utf-8"))
                duration = data["duration_seconds"]
                if data["status"] == "passed":
                    passed += 1
                    status = f"✅ {duration:.1f}s"
                else:
                    failed = True
                    stage = data["stage"]
                    stopped = stage == "down"
                    status = f"❌ {stage} · {duration:.1f}s"
            elif stopped:
                status = "⏭ skipped after cleanup failure"
            else:
                status = "⚠️ no result"
            branch = "└──" if index == len(suites) - 1 else "├──"
            lines.append(with_description(f"{branch} {name}  {status}", suite.get("description")))

        icon = "❌" if failed else "✅" if passed == len(suites) else "⚠️"
        print("<details open>")
        title = with_description(f"{icon} <code>{runner}</code>", escape(descriptions[runner]))
        print(f"<summary>{title} · {passed}/{len(suites)} passed</summary>\n")
        print("```text", *lines, "```", sep="\n")
        link = log_link(paths.RUNS / run / runner)
        if link:
            print(f"\n{link}")
        print("\n</details>\n")
