"""Dispatch CLI commands after parsing options and loading dependencies."""

import subprocess
from datetime import datetime

import yaml

from integration import paths
from integration.config import suites
from integration.config.catalog import (
    convert_legacy_deployments,
    load_runners,
    load_topologies,
)
from integration.execution import docker, nextest, runner
from integration.render.environment import Renderer
from integration.reporting import console, listing, summary


def saved_environment(args):
    if len(args.runner_names) != 1:
        raise ValueError(f"{args.action} requires exactly one runner")
    runner = args.runner_names[0]
    name = args.suite
    if name is None:
        selected = suites.select_suites([runner], load_runners(args.config))
        if len(selected) != 1:
            raise ValueError("use --suite for a multi-suite runner")
        _, name, suite = selected[0]
        if "topology" not in suite:
            print("No services requested")
            return
    try:
        path = paths.saved_compose_path(args.run_dir, runner, name)
    except ValueError:
        # Service-free suites have no Compose file, even when selected by name.
        if args.suite and args.config.is_file():
            _, _, suite = suites.select_suites([runner], load_runners(args.config), name)[0]
            if "topology" not in suite:
                print("No services requested")
                return
        raise
    if args.action == "logs":
        docker.manage("logs", path, args.timeout, args.log_tail)
    else:
        docker.manage(args.action, path, args.timeout)


def select(args, runners, topologies):
    names = args.runner_names or list(runners)
    if args.action == "render":
        return [suites.select_render_suite(
            args.topo or names[0], runners, topologies, args.suite, by_topology=args.topo is not None
        )]
    if args.action == "filter":
        names = sorted(names)
    if args.action == "run" and names == ["all"]:
        names = list(runners)
    selected = suites.select_suites(names, runners, args.suite)
    if args.action in ("run", "test", "list-cases"):
        selected = suites.runnable_suites(selected)
        if not selected:
            raise ValueError("no enabled test suites selected")
    single = args.action in ("up", "test") or (args.action == "run" and args.keep_docker)
    if single and len(selected) != 1:
        raise ValueError("select one runner and use --suite for a multi-suite runner")
    return selected


def prepare(args, run, selected, runners, renderer):
    for entry in selected:
        label = f"{entry.runner} / {entry.name}"
        try:
            path = paths.compose_path(run, entry.runner, entry.name)
            env = renderer.render(entry.config, path, parallel=runners[entry.runner].concurrency > 1)
            if args.action == "render":
                print(yaml.safe_dump(env.document, sort_keys=False), end="")
            elif args.action in ("generate", "up"):
                if not env.has_services:
                    print(f"Skipped {label}: no services")
                    continue
                env.write()
                print(f"Wrote {label} to {path} ({len(env.tasks)} task configs)", flush=True)
                if args.action == "up":
                    docker.manage("up", path, args.timeout)
        except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError) as exc:
            raise ValueError(f"{label}: {exc}") from exc
    if args.action == "validate":
        count = len({entry.runner for entry in selected})
        print(f"Validation passed (suites: {len(selected)}, runners: {count})")
    elif args.action == "filter":
        print(suites.nextest_filter(entry.config for entry in selected))


def execute(args):
    if args.action in ("down", "wait", "logs"):
        return saved_environment(args)
    runners = load_runners(args.config)
    if args.action == "list" and not args.runner_names:
        for name, config in runners.items():
            print(console.with_description(name, config.description))
        return

    topologies, images = load_topologies(args.topologies)
    topologies, runners = convert_legacy_deployments(topologies, runners)
    selected = select(args, runners, topologies)
    if args.action == "list":
        return listing.list_suites(selected, runners, topologies)
    if args.action in ("list-runners", "list-suites", "ci-matrix", "ci-summary"):
        grouped = suites.group_suites(selected, topologies)
        if args.action == "ci-summary":
            return summary.print_summary(args.run_dir, grouped, runners)
        return listing.discovery(args.action, grouped, args.json, runners)
    if args.action == "list-cases":
        return nextest.list_cases(suites.nextest_filter(entry.config for entry in selected))

    run = args.run_dir or datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    if args.action in ("run", "test"):
        return runner.run_suites(args, run, selected, runners, topologies, images)
    renderer = Renderer.load(args, topologies, images, include_tasks=args.action in ("generate", "up", "validate"))
    prepare(args, run, selected, runners, renderer)
