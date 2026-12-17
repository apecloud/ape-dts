"""Run nextest with per-suite configuration, logs and service cleanup."""

import os
import subprocess
import sys

from . import console, docker
from .paths import ROOT

RUN_DIR = "APE_DTS_INTEGRATION_TEST_RUN_DIR"


class CleanupError(ValueError):
    """The next suite cannot safely reuse the previous suite's ports."""


def nextest_command(action, expression):
    return ["cargo", "nextest", action, "-p", "dt-tests", "--test", "integration_test", "-E", expression]


def list_cases(expression):
    subprocess.run(nextest_command("list", expression), cwd=ROOT, check=True)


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
    with (directory / "logs/nextest.log").open("w", encoding="utf-8", buffering=1) as log:
        with subprocess.Popen(command, cwd=ROOT, env=env, text=True, errors="replace",
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
            try:
                failure = None
                for line in process.stdout:
                    plain = console.nextest_line(line, log).strip()
                    if failure:
                        continue
                    label, _, rest = plain.partition(" ")
                    if label in ("FAIL", "TIMEOUT", "ABORT") and rest.lstrip().startswith("["):
                        failure = f"{label} {plain.rsplit(None, 1)[-1]}"
                    elif plain.startswith("error: missing manifest in toolchain"):
                        failure = "Rust toolchain manifest missing"
                if process.wait():
                    raise subprocess.CalledProcessError(process.returncode, command, output=failure)
            finally:
                if process.poll() is None:
                    process.terminate()


def execute_suite(path, expression, has_services, args, result):
    directory = path.parent
    start_services = has_services and args.action == "run"
    failure = None
    result.stage = "up" if start_services else "test"
    try:
        if start_services:
            docker.manage("up", path, args.timeout)
        result.stage = "test"
        run_nextest(directory, expression, args)
        result.status = "passed"
    except (OSError, ValueError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
        result.fail(exc)
        failure = str(exc) or type(exc).__name__
        console.status(f"❌ Suite failed during {result.stage} · {directory / 'logs'}", console.RED)
        if has_services:
            try:
                console.status(f"📋 Container logs (last {args.log_tail} lines per service)")
                docker.manage("logs", path, args.timeout, args.log_tail)
            except (OSError, ValueError, subprocess.CalledProcessError) as exc:
                console.status(f"⚠️  Could not collect container logs: {exc}", console.YELLOW)
        raise
    finally:
        try:
            if start_services and not args.keep_docker:
                docker.manage("down", path, args.timeout)
        except (OSError, ValueError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
            result.stage = "down"
            result.fail(exc)
            if isinstance(exc, KeyboardInterrupt):
                raise
            message = f"failed to stop services: {exc}"
            if failure:
                message = f"{failure}\n{message}"
            raise CleanupError(message) from exc
