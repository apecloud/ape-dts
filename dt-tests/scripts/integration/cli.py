"""Command-line parsing and help for ApeDTS integration tests."""

import argparse
import sys
from pathlib import Path

from . import paths
from .help import COMMANDS, REDIS, examples, overview, print_command_help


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
