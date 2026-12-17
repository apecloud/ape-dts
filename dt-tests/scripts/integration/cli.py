"""Discover suite batches and run versioned integration test suites."""

import argparse
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import yaml

from . import compose, docker, paths, runner, suites, task_config, workflow
from .config import load_catalog, load_mapping
from .topology import resolve_suite


def normalize_actions(argv, actions, parser):
    # Translate the shell runner's common action flags into one subcommand.
    aliases = {"--" + name: name for name in ("list-batches", "list-suites", "up", "wait", "test", "logs", "down")}
    aliases.update({"--all": "run", "--list-batches-json": "list-batches", "--list-suites-json": "list-suites"})
    # Older scripts select the batch with --suite and the suite with --item.
    legacy = {"list-items": "list-suites", "--list-items": "--list-suites",
              "--list-items-json": "--list-suites-json"}
    if any(arg in legacy or arg.split("=", 1)[0] == "--item" for arg in argv):
        legacy["--suite"] = "--batch"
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
    parser = argparse.ArgumentParser(description=__doc__)
    actions = ["list", "list-batches", "list-suites", "list-cases", "workflow", "filter", "render", "generate",
               "validate", "up", "wait", "test", "logs", "down", "run"]
    parser.add_argument("action", choices=actions,
                        help="run prepares, tests and cleans up each suite; test reuses a saved suite; "
                             "workflow prints the GitHub Actions job tree as YAML")
    parser.add_argument("batch_names", nargs="*", metavar="batch",
                        help="batch names, or 'all' for all enabled suites with run")
    parser.add_argument("--batch", "--suite-batch", action="append", default=[], help="batch name (repeatable)")
    parser.add_argument("--suite", help="select a suite within a batch or topology")
    parser.add_argument("--item", dest="suite", help=argparse.SUPPRESS)
    parser.add_argument("--json", action="store_true", help="print a JSON array for list-batches or list-suites")
    parser.add_argument("--topo", "--topology", help="render a topology across all suites")
    parser.add_argument("--run-dir", type=paths.directory_name,
                        help="name under dt-tests/runs/ (default: timestamp or unique saved run)")
    parser.add_argument("--config", type=Path, default=paths.SCRIPTS / "test_suites.yaml", help="suite batch YAML")
    parser.add_argument("--topologies", type=Path, default=paths.SCRIPTS / "topologies.yaml", help="topology YAML")
    parser.add_argument("--images", type=Path, default=paths.SCRIPTS / "images.yaml", help="image catalog YAML")
    parser.add_argument("--timeout", "--wait-timeout", type=int, default=120, help="readiness timeout in seconds")
    parser.add_argument("--keep-docker", action="store_true", help="leave the single run suite's services running")
    parser.add_argument("--keep-going", action="store_true", help="continue with later suites after failures")
    parser.add_argument("--no-fail-fast", action="store_true", help="finish the current suite's tests after failures")
    parser.add_argument("--show-test-output", action="store_true", help="also show successful test output")
    parser.add_argument("--log-tail", type=int, default=200, help="Docker log lines per service")
    parser.add_argument("--runner", choices=["nextest"], help=argparse.SUPPRESS)
    if argv is None:
        argv = sys.argv[1:]
    argv = normalize_actions(argv, actions, parser)
    args = parser.parse_intermixed_args(argv)
    args.batch_names = list(dict.fromkeys(args.batch_names + args.batch))
    # Accept the original --suite BATCH and unqualified list-suites commands.
    if not args.batch_names and args.suite and not args.topo and not any(
        arg.partition("=")[0] == "--item" for arg in argv
    ):
        args.batch_names, args.suite = [args.suite], None
    if args.action == "list-suites" and not args.batch_names:
        args.action = "list-batches"
    if args.timeout <= 0 or args.log_tail <= 0:
        parser.error("--timeout and --log-tail must be positive")
    if args.keep_docker and args.action not in ("up", "test", "run", "logs", "wait"):
        parser.error("--keep-docker is incompatible with this action")
    if args.action != "render" and args.topo is not None:
        parser.error("--topo is only available for render")
    if args.json and args.action not in ("list-batches", "list-suites"):
        parser.error("--json requires list-batches or list-suites")
    if args.action == "list-suites" and len(args.batch_names) != 1:
        parser.error("list-suites requires exactly one batch")
    if args.action == "workflow":
        if args.batch_names or args.suite:
            parser.error("workflow requires the complete batch catalog")
    elif args.action == "render":
        if args.topo is not None and args.batch_names:
            parser.error("use --topo without a batch name")
        if args.topo is None and len(args.batch_names) != 1:
            parser.error("select one batch, topology or suite and use --suite to narrow the selection")
    elif not args.batch_names and (args.action not in ("validate", "generate", "list", "list-batches") or args.suite):
        parser.error("select a batch (see 'list-batches')")
    return args


def saved_environment(args):
    if len(args.batch_names) != 1:
        raise ValueError(f"{args.action} requires exactly one batch")
    batch = args.batch_names[0]
    name = args.suite
    if name is None:
        selected = suites.select_suites([batch], load_mapping(args.config))
        if len(selected) != 1:
            raise ValueError("use --suite for a multi-suite batch")
        _, name, suite = selected[0]
        if "topology" not in suite:
            print("No services requested")
            return
    try:
        path = paths.compose_path(args.run_dir, batch, name)
        if not path.is_file():
            raise ValueError(f"missing saved environment: {path}")
    except ValueError:
        # Service-free suites have no Compose file, even when selected by name.
        if args.suite and args.config.is_file():
            _, _, suite = suites.select_suites([batch], load_mapping(args.config), name)[0]
            if "topology" not in suite:
                print("No services requested")
                return
        raise
    if args.action == "logs":
        docker.manage("logs", path, args.timeout, args.log_tail)
    else:
        docker.manage(args.action, path, args.timeout)


def process_suite(args, run, entry, topologies, images, tasks):
    batch, name, suite = entry
    if args.action == "list":
        suites.describe_suite(batch, name, suite, topologies)
        return
    resolved = resolve_suite(suite, topologies)
    if args.action == "test":
        # Reuse the exact INIs saved by up, even if the catalog changed.
        output = paths.compose_path(args.run_dir if resolved.clusters else run, batch, name)
        if resolved.clusters and not output.is_file():
            raise ValueError(f"missing saved environment: {output}")
    else:
        services = compose.render_services(resolved.clusters, images)
        rendered = task_config.render_tasks(tasks, suite.get("topology"), resolved)
        if args.action in ("validate", "filter"):
            return
        output = paths.compose_path(run, batch, name)
        document = compose.compose_document(output, suite, services)
        if args.action == "render":
            print(yaml.safe_dump(document, sort_keys=False), end="")
            return
        if services:
            compose.write_compose(document, output)
            task_config.write_tasks(output.parent / "tasks", rendered)
            print(f"Wrote {batch} / {name} to {output} ({len(rendered)} task configs)", flush=True)
            if args.action == "up":
                docker.manage("up", output, args.timeout)
        elif args.action != "run":
            print(f"Skipped {batch} / {name}: no services")
    if args.action in ("run", "test"):
        print(f"Testing {batch} / {name} in {output.parent}", flush=True)
        runner.execute_suite(output, suites.nextest_filter([suite]), bool(resolved.clusters), args)


def main(argv=None):
    args = parse_args(argv)
    if args.action in ("down", "wait", "logs"):
        saved_environment(args)
        return
    batch_config = load_mapping(args.config)
    if args.action == "list" and not args.batch_names:
        print("\n".join(batch_config))
        return

    topologies, batch_config = load_catalog(args.topologies, batch_config)
    names = args.batch_names or list(batch_config)
    if args.action == "filter":
        names = sorted(names)
    if args.action == "run" and names == ["all"]:
        names = list(batch_config)
    if args.action == "render":
        selected = [suites.select_render_suite(
            args.topo or names[0], batch_config, topologies, args.suite, by_topology=args.topo is not None
        )]
    else:
        selected = suites.select_suites(names, batch_config, args.suite)
    if args.action == "workflow":
        print(workflow.render_workflow(suites.group_suites(selected, topologies)), end="")
        return
    if args.action in ("list-batches", "list-suites"):
        suites.discovery(args.action, selected, args.json, topologies)
        return
    if args.action in ("run", "test", "list-cases"):
        selected = suites.runnable_suites(selected)
        if not selected:
            raise ValueError("no enabled test suites selected")
    single_suite = args.action in ("up", "test") or (args.action == "run" and args.keep_docker)
    if single_suite and len(selected) != 1:
        raise ValueError("select one batch and use --suite for a multi-suite batch")
    if args.action == "list-cases":
        expression = suites.nextest_filter(suite for _, _, suite in selected)
        runner.list_cases(expression)
        return

    run = args.run_dir or datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    images = load_mapping(args.images) if args.action not in ("list", "test") else None
    tasks = []
    if args.action in ("generate", "up", "validate", "run"):
        default_path = paths.SCRIPTS / "topologies.yaml"
        builtins = load_mapping(default_path) if args.topologies.resolve() != default_path else {}
        tasks = task_config.task_catalog(paths.FIXTURES, topologies, builtins=builtins)

    failures = []
    for entry in selected:
        try:
            process_suite(args, run, entry, topologies, images, tasks)
        except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError) as exc:
            message = f"{entry.batch} / {entry.name}: {exc}"
            if args.action != "run" or not args.keep_going or isinstance(exc, runner.CleanupError):
                raise ValueError(message) from exc
            print(message, file=sys.stderr)
            failures.append(entry.name)
    if failures:
        raise ValueError("failed suites: " + ", ".join(failures))
    if args.action == "validate":
        print(f"Validated {len(selected)} suites in {len(names)} batches independently")
    elif args.action == "filter":
        print(suites.nextest_filter(suite for _, _, suite in selected))
