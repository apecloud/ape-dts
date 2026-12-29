"""Run suites, ensuring cleanup and result reporting even on failure."""

import subprocess
from functools import partial
from itertools import groupby

import yaml

from integration import paths
from integration.config.suites import nextest_filter
from integration.config.topology import resolve_suite
from integration.execution import docker, nextest
from integration.execution.scheduler import schedule
from integration.render.environment import Renderer
from integration.reporting import console, suite_log, summary
from integration.reporting.resources import ResourceMonitor


class CleanupError(ValueError):
    """The next suite cannot safely reuse the previous suite's ports."""


def execute_suite(path, expression, has_services, args, result):
    directory = path.parent
    start_services = has_services and args.action == "run"
    failure = None
    result.stage = "up" if start_services else "test"
    try:
        if start_services:
            docker.manage("up", path, args.timeout)
        result.stage = "test"
        nextest.run_nextest(directory, expression, args)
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


def run_one(entry, result, *, args, run, renderer, parallel):
    result.status = "failed"
    path = None
    try:
        path = paths.compose_path(run, entry.runner, entry.name)
        with suite_log.record(path.parent, entry, result):
            if args.action == "test":
                has_services = bool(resolve_suite(entry.config, renderer.topologies).clusters)
            else:
                environment = renderer.render(entry.config, path, parallel=parallel)
                environment.write()
                has_services = environment.has_services
            execute_suite(path, nextest_filter([entry.config]), has_services, args, result)
    except (ValueError, OSError, yaml.YAMLError, subprocess.CalledProcessError, KeyboardInterrupt) as exc:
        if not result.reason:
            result.fail(exc)
        if isinstance(exc, KeyboardInterrupt):
            raise
        message = f"{entry.runner} / {entry.name}: {exc}"
        if args.action != "run" or not args.keep_going or isinstance(exc, CleanupError):
            raise ValueError(message) from exc
        if result.duration_seconds is None or result.stage == "prepare":
            console.status(f"❌ {message}", console.RED)
    finally:
        if path is not None and result.duration_seconds is not None:
            result.save(path.parent)


def run_group(args, run, name, runner, jobs, renderer):
    limit = min(runner.concurrency, len(jobs))
    if runner.description or limit > 1:
        title = console.with_description(name, runner.description)
        if limit > 1:
            title += f" · concurrency {limit}"
        console.status("▶ " + title)
    # Use the same project naming and log paths as generate, even for a single --suite.
    execute = partial(run_one, args=args, run=run, renderer=renderer, parallel=runner.concurrency > 1)
    schedule(jobs, limit, renderer.topologies, execute)


def finish_run(selected, results, monitor, run, *, save_pending):
    report = monitor.finish()
    stopped = "Cleanup failed" if any(r.stage == "down" for r in results) else "Run stopped"
    for result in results:
        if result.status == "skipped":
            result.reason = stopped
    summary.print_local(selected, results)
    if report:
        summary.print_resources(report)
    else:
        console.status("⚠️  Machine resource statistics unavailable", console.YELLOW)
    if run is None:
        return
    if save_pending:
        # Replace stale results even if setup failed or the run stopped early.
        for entry, result in zip(selected, results):
            if result.duration_seconds is None:
                result.save(paths.compose_path(run, entry.runner, entry.name).parent)
    first = selected[0]
    directory = paths.compose_path(run, first.runner, first.name).parent.parent
    multiple = len({entry.runner for entry in selected}) > 1
    monitor.save(directory.parent if multiple else directory)


def run_suites(args, run, selected, runners, topologies, images):
    results = [summary.Result("skipped", description=entry.config.get("description", "-")) for entry in selected]
    monitor = ResourceMonitor()
    monitor.start()
    try:
        if args.action == "test":
            renderer = Renderer(topologies, images, [])
            entry = selected[0]
            if "topology" in entry.config:
                run = None
                path = paths.saved_compose_path(args.run_dir, entry.runner, entry.name)
                run = path.relative_to(paths.RUNS).parts[0]
        else:
            renderer = Renderer.load(args, topologies, images)
    except (OSError, ValueError, yaml.YAMLError, KeyboardInterrupt) as exc:
        for result in results:
            result.fail(exc)
        raise
    else:
        for name, jobs in groupby(zip(selected, results), key=lambda job: job[0].runner):
            run_group(args, run, name, runners[name], list(jobs), renderer)
    finally:
        finish_run(selected, results, monitor, run, save_pending=args.action == "run")
    failures = [entry.name for entry, result in zip(selected, results) if result.status == "failed"]
    if failures:
        raise ValueError("failed suites: " + ", ".join(failures))
