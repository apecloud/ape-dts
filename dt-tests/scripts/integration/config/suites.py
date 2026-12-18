"""Select suite runners and suites, build nextest filters."""

from typing import NamedTuple

from integration.config import ConfigError
from integration.config.catalog import description
from integration.config.topology import resolve_suite
from integration.paths import directory_name


class Suite(NamedTuple):
    runner: str
    name: str
    config: dict


def select_suites(names, runners, requested=None):
    if requested is not None and len(names) != 1:
        raise ConfigError("--suite requires exactly one runner")
    selected = []
    for runner in names:
        if runner not in runners:
            raise ConfigError(f"unknown runner {runner!r}")
        if not isinstance(runners[runner].suites, list) or not runners[runner].suites:
            raise ConfigError(f"{runner}: expected a non-empty list of suites")
        seen = set()
        for suite in runners[runner].suites:
            if not isinstance(suite, dict):
                raise ConfigError(f"{runner}: expected a mapping for each suite")
            name = suite.get("name", suite.get("topology", runner))
            if not isinstance(name, str) or not name.strip():
                raise ConfigError(f"{runner}: expected a non-empty suite name")
            if "description" in suite:
                suite = dict(suite, description=description(suite, f"{runner} / {name}"))
            if name in seen:
                raise ConfigError(f"{runner}: duplicate suite name {name!r}, use distinct names")
            seen.add(name)
            if requested is None or name == requested:
                selected.append(Suite(runner, name, suite))
        if requested is not None and requested not in seen:
            raise ConfigError(f"{runner}: unknown suite {requested!r}")
    return selected


def select_render_suite(target, runners, topologies, requested=None, *, by_topology=False):
    if not by_topology and target in runners:
        matches = select_suites([target], runners, requested)
    elif by_topology or target in topologies:
        if target not in topologies:
            raise ConfigError(f"unknown topology {target!r}")
        matches = [
            entry for entry in select_suites(list(runners), runners)
            if entry.config.get("topology") == target and (requested is None or entry.name == requested)
        ]
        if not matches and requested is not None:
            raise ConfigError(f"{target}: unknown suite {requested!r} for this topology")
    else:
        if requested is not None:
            raise ConfigError("--suite requires a runner or topology name")
        matches = [entry for entry in select_suites(list(runners), runners) if entry.name == target]
    if not matches:
        raise ConfigError(f"no suite found for {target!r}")
    if len(matches) > 1:
        choices = "\n".join(f"  {runner} --suite {name}" for runner, name, _ in matches)
        raise ConfigError(f"{target!r} matches multiple suites. Select a runner and --suite:\n{choices}")
    return matches[0]


def runnable_suites(entries):
    selected = []
    for entry in entries:
        runner, name, suite = entry
        if not isinstance(suite.get("enabled", True), bool):
            raise ConfigError(f"{runner} / {name}: enabled must be a boolean")
        if suite.get("enabled", True) and "cases" in suite:
            selected.append(entry)
    return selected


def nextest_filter(suite_list):
    expressions = dict.fromkeys(f"({case})" for suite in suite_list for case in suite.get("cases", []))
    if not expressions:
        raise ConfigError("no test cases configured for the selected suites")
    return " | ".join(expressions)


def group_suites(selected, topologies):
    grouped = {}
    for runner, name, suite in runnable_suites(selected):
        directory_name(runner)
        directory_name(name)
        resolve_suite(suite, topologies)
        grouped.setdefault(runner, []).append((name, suite))
    if not grouped:
        raise ConfigError("no enabled test suites")
    return grouped
