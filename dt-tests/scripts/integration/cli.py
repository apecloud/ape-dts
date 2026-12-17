"""Command-line parsing and help for ApeDTS integration tests."""

import argparse
import sys
from pathlib import Path
from textwrap import fill
from typing import NamedTuple

from . import paths


class Command(NamedTuple):
    usage: str
    summary: str
    details: str
    examples: tuple[str, ...]


REDIS = "redis_to_redis --suite redis_7_0_to_redis_7_0"
DEBUG = f"{REDIS} --run-dir debug"
SINGLE_SUITE = "RUNNER [--suite NAME] [--run-dir ID]"
COMMANDS = {
    "help": Command(
        "[COMMAND]", "Show all commands or help for one command.",
        "Help works before installing dependencies. For other commands, run make install in dt-tests/scripts "
        "and use .venv/bin/python or activate .venv.",
        ("help", "help run", "render --help"),
    ),
    "list-runners": Command(
        "[RUNNER ...] [--json]", "List runnable groups, suite descriptions and nextest filters.",
        "Each runner becomes one CI job. Suites run serially unless parallel is enabled. --json prints only runner names.",
        ("list-runners --json", "list-runners mock_test_mysql"),
    ),
    "list-suites": Command(
        "RUNNER [--json]", "List enabled suites and their descriptions in one runner.",
        "Use a name from list-runners. Pass --json for a JSON array of suite names. "
        "Use list RUNNER to include disabled or environment-only suites.",
        ("list-suites redis_to_redis", "list-suites mock_test_pg --json"),
    ),
    "list": Command(
        "[RUNNER ...] [--suite NAME]", "Inspect all configured runners or a selection in detail.",
        "With no arguments, print all runner names and descriptions. Select a runner to see roles, versions, ports, "
        "TLS, links and filters. Use --suite with one runner to narrow the output.",
        ("list", f"list {REDIS}"),
    ),
    "list-cases": Command(
        "RUNNER ... [--suite NAME]", "List matching Rust tests without starting services.",
        "Runs cargo nextest list, which may compile the integration test binary. "
        "Use filter to inspect the selection without Cargo.",
        (f"list-cases {REDIS}", "list-cases pg_to_pg pg_to_pg_cdc_data"),
    ),
    "filter": Command(
        "RUNNER ... [--suite NAME]", "Print the combined nextest filter expression.",
        "Joins the selected case expressions with OR. Use the output as the value of cargo nextest -E. "
        "This command does not start services or invoke Cargo.",
        (f"filter {REDIS}", "filter pg_to_pg pg_to_pg_cdc_data"),
    ),
    "validate": Command(
        "[RUNNER ...] [--suite NAME]", "Check Compose and task configuration without writing files.",
        "Checks all configured suites by default, including manual environments. "
        "No Docker daemon is needed.",
        ("validate", "validate mock_test_mysql --config test_suites.yaml"),
    ),
    "render": Command(
        "(RUNNER | SUITE | --topo TOPOLOGY) [--suite NAME] [--run-dir ID]",
        "Preview one Compose document on stdout.",
        "A positional name matches a runner, then a topology, then a suite. Use --topo to force topology "
        "lookup and --suite to resolve ambiguity. Output may contain credentials. Use generate for a "
        "runnable file with relative mounts adjusted for its location. --run-dir affects project and network names.",
        ("render --topo pg_star", "render redis_4_0_to_redis_7_0", f"render {REDIS}"),
    ),
    "generate": Command(
        "[RUNNER ...] [--suite NAME] [--run-dir ID]", "Write Compose files and task INIs without starting Docker.",
        "Defaults to all configured environments. Writes docker-compose.yml and tasks/ for each suite "
        "with services. Reusing an ID replaces generated configuration while preserving "
        "logs and results. Keep the files in place so bind mounts resolve correctly.",
        ("generate", f"generate {REDIS} --run-dir preview"),
    ),
    "run": Command(
        "RUNNER ... [--suite NAME] [--run-dir ID] [OPTIONS]", "Prepare, test and clean up each suite.",
        "Select one suite with --suite or omit it for all enabled suites in the selected runners. "
        "Generate files, start services, wait for readiness (--timeout defaults to 120 seconds per attempt) "
        "and run one nextest case at a time per suite. Runner settings parallel: true and concurrency: 2 "
        "allow two suites with disjoint host ports to overlap. The default is serial execution. "
        "Startup and cleanup each retry up to 3 times after a failure. "
        "Remove services and volumes even after a failure. --keep-docker preserves one suite for debugging. "
        "--keep-going continues to later suites after a test failure, but cleanup failure stops the run. "
        "--no-fail-fast continues within the current suite. Use --show-test-output for passing test output. "
        "The final table shows each suite, its description, result, duration and any failure or skip reason. "
        "A host resource summary follows with average, P80, P95, peak and final usage sampled every 5 seconds. "
        "Follow logs/suite.log during a run. Parallel runs and GitHub Actions group each suite's output after cleanup. "
        "Use run all only for a full regression run. See logs/compose.log, logs/nextest.log and results/summary.json. "
        "On failure, --log-tail limits the Docker logs collected per service (default 200 lines).",
        (f"run {REDIS} --run-dir demo", "run mock_test_mysql --keep-going", f"run {DEBUG} --keep-docker"),
    ),
    "up": Command(
        SINGLE_SUITE + " [--timeout SECONDS]", "Generate files and start one suite for debugging.",
        "Waits for readiness (default 120 seconds per attempt) and leaves services running. "
        "Retries startup up to 3 times. See logs/compose.log. Use the same selection "
        "and run ID for test, logs and down. Run down even if startup fails.",
        (f"up {DEBUG} --timeout 180",),
    ),
    "wait": Command(
        SINGLE_SUITE + " [--timeout SECONDS]", "Recheck health and initialization of saved services.",
        "Reads the saved Compose project. Waits up to 120 seconds by default. Does not start services.",
        (f"wait {DEBUG} --timeout 60",),
    ),
    "test": Command(
        SINGLE_SUITE + " [--no-fail-fast] [--show-test-output]", "Test one running suite using its saved task INIs.",
        "Run up first. Services stay running. --no-fail-fast runs the remaining tests after a failure. "
        "--show-test-output includes successful test output. The final table includes the failure reason if any. "
        "See logs/suite.log, logs/nextest.log and results/summary.json. "
        "The machine resource table covers this test invocation.",
        (f"test {DEBUG} --show-test-output",),
    ),
    "logs": Command(
        SINGLE_SUITE + " [--log-tail LINES]", "Print container logs and save them to logs/docker.log.",
        "Collect the last 200 lines per service by default. Run before down. For Rust test output "
        "read logs/nextest.log instead.",
        (f"logs {DEBUG} --log-tail 50",),
    ),
    "down": Command(
        SINGLE_SUITE, "Remove the saved Compose project's containers, network and volumes.",
        "Runs docker compose down -v with up to 3 retries. See logs/compose.log. "
        "The run directory, logs and results remain on disk. "
        "Specify --run-dir if more than one run matches.",
        (f"down {DEBUG}",),
    ),
    "ci-matrix": Command(
        "[RUNNER ...]", "Print the GitHub Actions job matrix as JSON.",
        "Emits one entry per runner with enabled tests, including its Docker image store setting. "
        "No services or tests are started.",
        ("ci-matrix", "ci-matrix redis_to_redis_2_8"),
    ),
    "ci-summary": Command(
        "[RUNNER ...] [--suite NAME] --run-dir ID", "Print saved test results as a Markdown table per runner.",
        "Reads results/summary.json for the selected runnable suites. Shows descriptions, durations, failure reasons, "
        "missing results and skipped suites. Includes machine usage from resources.json when available. "
        "Select the same suites as the run.",
        (f"ci-summary {REDIS} --run-dir demo", "ci-summary --run-dir ci"),
    ),
}


def examples(*commands):
    return "Examples (from dt-tests/scripts):\n" + "\n".join(
        f"  python integration_test.py {command}" for command in commands
    )


def overview():
    commands = "\n".join(f"  {name:14} {info.summary}" for name, info in COMMANDS.items())
    return (
        "ApeDTS integration tests. A runner groups suites that execute in sequence.\n"
        "From dt-tests/scripts, run make install and then source .venv/bin/activate.\n"
        "Files: dt-tests/runs/<run-id>/<runner>/<suite>/\n\n"
        f"Commands:\n{commands}\n\nUse 'help COMMAND' or 'COMMAND --help' for details."
    )


def print_command_help(parser, name):
    if name not in COMMANDS:
        parser.error(f"unknown command {name!r}. Use 'help' to list commands.")
    info = COMMANDS[name]
    print(f"usage: {parser.prog} {name} {info.usage}\n")
    print(info.summary)
    print(fill(info.details, width=80, break_on_hyphens=False))
    if info.usage.startswith(SINGLE_SUITE):
        print("For runners with multiple suites, select one with --suite NAME.")
    if "--run-dir" in info.usage:
        print("\n--run-dir selects dt-tests/runs/<run-id>/<runner>/<suite>/. Supply just the run ID.")
        if name in ("wait", "test", "logs", "down"):
            print("Omit it only when one saved project matches.")
        elif name != "ci-summary":
            print("The default is a new timestamp.")
    if name in ("render", "generate", "validate", "run", "up"):
        print("Use --config FILE for runners and --topologies FILE for topologies and images.")
    print()
    print(examples(*info.examples))


def normalize_actions(argv, actions, parser):
    # Translate the shell runner's common action flags into one subcommand.
    aliases = {"--" + name: name for name in ("list-runners", "list-suites", "up", "wait", "test", "logs", "down")}
    aliases.update({"--all": "run", "--list-runners-json": "list-runners", "--list-suites-json": "list-suites"})
    legacy = {
        "list-items": "list-suites", "--list-items": "--list-suites", "--list-items-json": "--list-suites-json",
        "list-batches": "list-runners", "--list-batches": "--list-runners", "--list-batches-json": "--list-runners-json",
        "--batch": "--runner", "--suite-batch": "--runner",
    }
    if any(arg.partition("=")[0] in ("--item", "list-items", "--list-items", "--list-items-json") for arg in argv):
        legacy["--suite"] = "--runner"
    argv = [legacy.get(key, key) + sep + value for key, sep, value in (a.partition("=") for a in argv)]
    flags = [arg for arg in argv if arg in aliases]
    if flags:
        commands = {aliases[flag] for flag in flags}
        if argv[0] in actions:
            commands.add(argv[0])
            argv = argv[1:]
        if "up" in commands:
            commands.discard("wait")
            if "test" in commands:
                commands = commands - {"up", "test"} | {"run"}
        if len(commands) != 1:
            parser.error("select one action, or combine --up --wait --test")
        argv = [commands.pop(), *(arg for arg in argv if arg not in aliases)]
        if any(flag.endswith("-json") for flag in flags):
            argv.append("--json")
    return argv


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        usage="%(prog)s COMMAND [RUNNER ...] [OPTIONS]",
        description=overview(),
        epilog=examples("help run", "list-runners --json", f"run {REDIS} --run-dir demo"),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("action", choices=COMMANDS, metavar="COMMAND", help=argparse.SUPPRESS)
    parser.add_argument("runner_names", nargs="*", metavar="runner",
                        help="runner names, or 'all' for all enabled suites with run")
    parser.add_argument("--runner", "--suite-runner", action="append", default=[], help="runner name (repeatable)")
    parser.add_argument("--suite", help="select a suite within a runner or topology")
    parser.add_argument("--item", dest="suite", help=argparse.SUPPRESS)
    parser.add_argument("--json", action="store_true", help="print a JSON array for list-runners or list-suites")
    parser.add_argument("--topo", "--topology", help="render a topology across all suites")
    parser.add_argument("--run-dir", type=paths.directory_name,
                        help="name under dt-tests/runs/ (default: timestamp or unique saved run)")
    parser.add_argument("--config", type=Path, default=paths.SCRIPTS / "test_suites.yaml",
                        help="runner catalog (default: test_suites.yaml)")
    parser.add_argument("--topologies", type=Path, default=paths.TOPOLOGIES,
                        help="topologies and versioned images (default: topologies.yaml)")
    parser.add_argument("--images", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--timeout", "--wait-timeout", type=int, default=120,
                        help="readiness timeout per attempt in seconds (default: 120)")
    parser.add_argument("--keep-docker", action="store_true", help="keep services after run (one suite only)")
    parser.add_argument("--keep-going", action="store_true", help="continue with later suites after failures")
    parser.add_argument("--no-fail-fast", action="store_true", help="finish the current suite's tests after failures")
    parser.add_argument("--show-test-output", action="store_true", help="also show successful test output")
    parser.add_argument("--log-tail", type=int, default=200, help="Docker log lines per service (default: 200)")
    argv = normalize_actions(sys.argv[1:] if argv is None else argv, COMMANDS, parser)
    if argv and argv[0] in COMMANDS and ("-h" in argv or "--help" in argv):
        print_command_help(parser, argv[0])
        parser.exit()
    args = parser.parse_intermixed_args(argv)
    if args.action == "help":
        if len(args.runner_names) > 1:
            parser.error("usage: integration_test.py help [COMMAND]")
        if args.runner_names:
            print_command_help(parser, args.runner_names[0])
        else:
            parser.print_help()
        parser.exit()
    # Previous shell-compatible invocations used --runner nextest to select the test tool.
    if args.runner == ["nextest"] and (args.runner_names or args.suite):
        args.runner = []
    args.runner_names = list(dict.fromkeys(args.runner_names + args.runner))
    # Accept the original --suite RUNNER and unqualified list-suites commands.
    if not args.runner_names and args.suite and not args.topo and not any(
        arg.partition("=")[0] == "--item" for arg in argv
    ):
        args.runner_names, args.suite = [args.suite], None
    if args.action == "list-suites" and not args.runner_names:
        args.action = "list-runners"
    if args.timeout <= 0 or args.log_tail <= 0:
        parser.error("--timeout and --log-tail must be positive")
    if args.keep_docker and args.action not in ("up", "test", "run", "logs", "wait"):
        parser.error("--keep-docker is incompatible with this action")
    if args.action != "render" and args.topo is not None:
        parser.error("--topo is only available for render")
    if args.json and args.action not in ("list-runners", "list-suites"):
        parser.error("--json requires list-runners or list-suites")
    if args.action == "list-suites" and len(args.runner_names) != 1:
        parser.error("list-suites requires exactly one runner")
    if args.action == "ci-summary" and not args.run_dir:
        parser.error("ci-summary requires --run-dir")
    if args.action == "render":
        if args.topo is not None and args.runner_names:
            parser.error("use --topo without a runner name")
        if args.topo is None and len(args.runner_names) != 1:
            parser.error("select one runner, topology or suite and use --suite to narrow the selection")
    elif not args.runner_names and (args.suite or args.action not in (
        "validate", "generate", "list", "list-runners", "ci-matrix", "ci-summary"
    )):
        parser.error("select a runner (see 'list-runners')")
    return args


def main(argv=None):
    args = parse_args(argv)
    try:
        import yaml
        from .commands import execute
    except ModuleNotFoundError as exc:
        raise ValueError(f"{exc}. Run 'make -C dt-tests/scripts install' from the repository root "
                         "and use dt-tests/scripts/.venv/bin/python.") from exc
    try:
        execute(args)
    except yaml.YAMLError as exc:
        raise ValueError(str(exc)) from exc
