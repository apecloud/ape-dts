"""Run integration commands after argument parsing and dependency checks."""

import subprocess
from datetime import datetime

import yaml

from . import compose, console, docker, paths, suite_log, suites, summary, task_config
from .config import convert_legacy_deployments, load_mapping, load_runners, load_topologies
from .resources import ResourceMonitor
from .runner import CleanupError, execute_suite, list_cases
from .topology import resolve_suite


def saved_environment(args):
    if len(args.runner_names) != 1:
        raise ValueError(f"{args.action} requires exactly one runner")
    runner = args.runner_names[0]
    name = args.suite
    if name is None:
        selected = suites.select_suites([runner], load_runners(args.config).suites)
        if len(selected) != 1:
            raise ValueError("use --suite for a multi-suite runner")
        _, name, suite = selected[0]
        if "topology" not in suite:
            print("No services requested")
            return
    try:
        path = paths.compose_path(args.run_dir, runner, name)
        if not path.is_file():
            raise ValueError(f"missing saved environment: {path}")
    except ValueError:
        # Service-free suites have no Compose file, even when selected by name.
        if args.suite and args.config.is_file():
            _, _, suite = suites.select_suites([runner], load_runners(args.config).suites, name)[0]
            if "topology" not in suite:
                print("No services requested")
                return
        raise
    if args.action == "logs":
        docker.manage("logs", path, args.timeout, args.log_tail)
    else:
        docker.manage(args.action, path, args.timeout)


def process_suite(args, run, entry, topologies, images, tasks, output=None):
    runner, name, suite = entry
    if args.action == "list":
        suites.describe_suite(runner, name, suite, topologies)
        return
    resolved = resolve_suite(suite, topologies)
    if args.action != "test":
        services = compose.render_services(resolved.clusters, images)
        rendered = task_config.render_tasks(tasks, suite.get("topology"), resolved)
        if args.action in ("validate", "filter"):
            return
        output = output or paths.compose_path(run, runner, name)
        document = compose.compose_document(output, suite, services)
        if args.action == "render":
            print(yaml.safe_dump(document, sort_keys=False), end="")
            return
        if services:
            compose.write_compose(document, output)
            task_config.write_tasks(output.parent / "tasks", rendered)
            if args.action != "run":
                print(f"Wrote {runner} / {name} to {output} ({len(rendered)} task configs)", flush=True)
            if args.action == "up":
                docker.manage("up", output, args.timeout)
        elif args.action != "run":
            print(f"Skipped {runner} / {name}: no services")
    if args.action in ("run", "test"):
        return suites.nextest_filter([suite]), bool(resolved.clusters)


def load_inputs(args, topologies, images):
    needs_tasks = args.action in ("generate", "up", "validate", "run")
    if args.images and args.action not in ("list", "test"):
        images = load_mapping(args.images)
    builtins = {}
    if args.topologies.resolve() != paths.TOPOLOGIES and (needs_tasks or images is None):
        builtins, default_images = load_topologies(paths.TOPOLOGIES)
        if images is None:
            images = default_images
    tasks = task_config.task_catalog(paths.FIXTURES, topologies, builtins=builtins) if needs_tasks else []
    return images, tasks


def run_suites(args, run, selected, descriptions, topologies, images):
    results = [summary.Result("skipped", description=entry.config.get("description", "-")) for entry in selected]
    failures = []
    previous_runner = None
    stopped = "Run stopped"
    monitor = ResourceMonitor()
    runner_dir = None
    monitor.start()
    try:
        try:
            images, tasks = load_inputs(args, topologies, images)
        except (OSError, ValueError, yaml.YAMLError, KeyboardInterrupt) as exc:
            for result in results:
                result.fail(exc)
            raise
        for entry, result in zip(selected, results):
            if entry.runner != previous_runner and descriptions[entry.runner]:
                previous_runner = entry.runner
                console.status("▶ " + suites.with_description(entry.runner, descriptions[entry.runner]))
            result.status = "failed"
            output = None
            try:
                reuse = args.action == "test" and "topology" in entry.config
                output = paths.compose_path(args.run_dir if reuse else run, entry.runner, entry.name)
                if reuse and not output.is_file():
                    raise ValueError(f"missing saved environment: {output}")
                runner_dir = output.parent.parent
                with suite_log.record(output.parent, entry, result):
                    expression, services = process_suite(args, run, entry, topologies, images, tasks, output)
                    execute_suite(output, expression, services, args, result)
            except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
                if not result.reason:
                    result.fail(exc)
                if result.stage == "down":
                    stopped = "Cleanup failed"
                if isinstance(exc, KeyboardInterrupt):
                    raise
                message = f"{entry.runner} / {entry.name}: {exc}"
                if args.action != "run" or not args.keep_going or isinstance(exc, CleanupError):
                    raise ValueError(message) from exc
                if result.duration_seconds is None or result.stage == "prepare":
                    console.status(f"❌ {message}", console.RED)
                failures.append(entry.name)
            finally:
                if output is not None and result.duration_seconds is not None:
                    result.save(output.parent)
    finally:
        report = monitor.finish()
        for result in results:
            if result.status == "skipped":
                result.reason = stopped
        summary.print_local(selected, results)
        if report:
            summary.print_resources(report)
        else:
            console.status("⚠️  Machine resource statistics unavailable", console.YELLOW)
        # Replace stale results even if setup failed or the run stopped early.
        if args.action == "run":
            for entry, result in zip(selected, results):
                if result.duration_seconds is None:
                    directory = paths.compose_path(run, entry.runner, entry.name).parent
                    result.save(directory)
                    runner_dir = directory.parent
        if runner_dir:
            multiple = len({entry.runner for entry in selected}) > 1
            monitor.save(runner_dir.parent if multiple else runner_dir)
    if failures:
        raise ValueError("failed suites: " + ", ".join(failures))


def execute(args):
    if args.action in ("down", "wait", "logs"):
        saved_environment(args)
        return
    catalog = load_runners(args.config)
    if args.action == "list" and not args.runner_names:
        for name, detail in catalog.descriptions.items():
            print(suites.with_description(name, detail))
        return

    topologies, images = load_topologies(args.topologies)
    topologies, suite_lists = convert_legacy_deployments(topologies, catalog.suites)
    names = args.runner_names or list(suite_lists)
    if args.action == "filter":
        names = sorted(names)
    if args.action == "run" and names == ["all"]:
        names = list(suite_lists)
    if args.action == "render":
        selected = [suites.select_render_suite(
            args.topo or names[0], suite_lists, topologies, args.suite, by_topology=args.topo is not None
        )]
    else:
        selected = suites.select_suites(names, suite_lists, args.suite)
    if args.action == "ci-summary":
        summary.print_summary(args.run_dir, suites.group_suites(selected, topologies), catalog.descriptions)
        return
    if args.action in ("list-runners", "list-suites", "ci-matrix"):
        suites.discovery(args.action, selected, args.json, topologies, catalog)
        return
    if args.action in ("run", "test", "list-cases"):
        selected = suites.runnable_suites(selected)
        if not selected:
            raise ValueError("no enabled test suites selected")
    single_suite = args.action in ("up", "test") or (args.action == "run" and args.keep_docker)
    if single_suite and len(selected) != 1:
        raise ValueError("select one runner and use --suite for a multi-suite runner")
    if args.action == "list-cases":
        expression = suites.nextest_filter(suite for _, _, suite in selected)
        list_cases(expression)
        return

    run = args.run_dir or datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    if args.action in ("run", "test"):
        return run_suites(args, run, selected, catalog.descriptions, topologies, images)

    images, tasks = load_inputs(args, topologies, images)
    previous_runner = None
    for entry in selected:
        if args.action == "list" and entry.runner != previous_runner and catalog.descriptions[entry.runner]:
            previous_runner = entry.runner
            print(suites.with_description(entry.runner, catalog.descriptions[entry.runner]))
        try:
            process_suite(args, run, entry, topologies, images, tasks)
        except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError) as exc:
            raise ValueError(f"{entry.runner} / {entry.name}: {exc}") from exc
    if args.action == "validate":
        print(f"Validation passed (suites: {len(selected)}, runners: {len(names)})")
    elif args.action == "filter":
        print(suites.nextest_filter(suite for _, _, suite in selected))
