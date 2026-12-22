"""List and run Rust tests with nextest."""

import os
import re
import subprocess
import sys

from integration.execution.process import stream_command
from integration.paths import ROOT
from integration.reporting import console

ICONS = {"PASS": "✅", "FAIL": "❌", "TIMEOUT": "⏱️", "SLOW": "🐢", "Summary": "📊"}
RUN_DIR = "APE_DTS_INTEGRATION_TEST_RUN_DIR"


def nextest_command(action, expression):
    return ["cargo", "nextest", action, "-p", "dt-tests", "--test", "integration_test", "-E", expression]


def list_cases(expression):
    subprocess.run(nextest_command("list", expression), cwd=ROOT, check=True)


def nextest_line(line, plain):
    # Keep nextest's timing, progress, native colors and failure diagnostics intact.
    label, _, rest = plain.lstrip().partition(" ")
    if label in ICONS and rest.lstrip().startswith("["):
        # With color enabled, nextest can put the padding inside an ANSI span.
        if plain.startswith(" "):
            line = re.sub(" +", "", line, count=1)
        line = f"{ICONS[label]} {line}"
    print(line, end="", flush=True)
    if label in ("FAIL", "TIMEOUT", "ABORT") and rest.lstrip().startswith("["):
        return f"{label} {plain.rsplit(None, 1)[-1]}"
    if plain.lstrip().startswith("error: missing manifest in toolchain"):
        return "Rust toolchain manifest missing"


def run_nextest(directory, expression, args):
    command = nextest_command("run", expression)
    command.extend(["--test-threads", "1", "--no-tests", "fail"])
    command.extend(["--cargo-quiet", "--status-level", "pass",
                    "--color", "always" if console.use_color(sys.stdout) else "never"])
    if args.no_fail_fast:
        command.append("--no-fail-fast")
    if args.show_test_output:
        command.extend(["--failure-output", "immediate-final", "--success-output", "immediate-final"])
    else:
        command.extend(["--failure-output", "immediate", "--success-output", "never"])

    env = os.environ.copy()
    env[RUN_DIR] = str(directory)
    env.setdefault("RUST_BACKTRACE", "1")
    env.setdefault("RUST_LIB_BACKTRACE", "1")
    stream_command(command, ROOT, env, directory / "logs/nextest.log", on_line=nextest_line)
