"""Command descriptions and examples, available before installing dependencies."""

from textwrap import fill
from typing import NamedTuple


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
        "ApeDTS integration tests. A runner groups suites that run serially by default.\n"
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
