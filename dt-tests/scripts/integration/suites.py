"""Select suite runners and suites, report their configuration and build nextest filters."""

import json
from typing import NamedTuple

from .config import description
from .paths import directory_name
from .topology import resolve_suite


class Suite(NamedTuple):
    runner: str
    name: str
    config: dict


def select_suites(names, suite_lists, requested=None):
    if requested is not None and len(names) != 1:
        raise ValueError("--suite requires exactly one runner")
    selected = []
    for runner in names:
        if runner not in suite_lists:
            raise ValueError(f"unknown runner {runner!r}")
        if not isinstance(suite_lists[runner], list) or not suite_lists[runner]:
            raise ValueError(f"{runner}: expected a non-empty list of suites")
        seen = set()
        for suite in suite_lists[runner]:
            if not isinstance(suite, dict):
                raise ValueError(f"{runner}: expected a mapping for each suite")
            name = suite.get("name", suite.get("topology", runner))
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"{runner}: expected a non-empty suite name")
            if "description" in suite:
                suite = dict(suite, description=description(suite, f"{runner} / {name}"))
            if name in seen:
                raise ValueError(f"{runner}: duplicate suite name {name!r}, use distinct names")
            seen.add(name)
            if requested is None or name == requested:
                selected.append(Suite(runner, name, suite))
        if requested is not None and requested not in seen:
            raise ValueError(f"{runner}: unknown suite {requested!r}")
    return selected


def select_render_suite(target, suite_lists, topologies, requested=None, *, by_topology=False):
    if not by_topology and target in suite_lists:
        matches = select_suites([target], suite_lists, requested)
    elif by_topology or target in topologies:
        if target not in topologies:
            raise ValueError(f"unknown topology {target!r}")
        matches = [
            entry for entry in select_suites(list(suite_lists), suite_lists)
            if entry.config.get("topology") == target and (requested is None or entry.name == requested)
        ]
        if not matches and requested is not None:
            raise ValueError(f"{target}: unknown suite {requested!r} for this topology")
    else:
        if requested is not None:
            raise ValueError("--suite requires a runner or topology name")
        matches = [entry for entry in select_suites(list(suite_lists), suite_lists) if entry.name == target]
    if not matches:
        raise ValueError(f"no suite found for {target!r}")
    if len(matches) > 1:
        choices = "\n".join(f"  {runner} --suite {name}" for runner, name, _ in matches)
        raise ValueError(f"{target!r} matches multiple suites. Select a runner and --suite:\n{choices}")
    return matches[0]


def runnable_suites(entries):
    selected = []
    for entry in entries:
        runner, name, suite = entry
        if not isinstance(suite.get("enabled", True), bool):
            raise ValueError(f"{runner} / {name}: enabled must be a boolean")
        if suite.get("enabled", True) and "cases" in suite:
            selected.append(entry)
    return selected


def with_description(text, detail):
    return f"{text} — {detail}" if detail else text


def describe_suite(runner, name, suite, topologies):
    roles, links, clusters = resolve_suite(suite, topologies)
    title = f"{runner} / {name}" + (f" (topology: {suite['topology']})" if roles else "")
    print(with_description(title, suite.get("description")))
    for role, cluster in roles.items():
        version, spec = clusters[cluster["name"]]
        ports = json.dumps(spec.get("ports", {}))
        print(f"  {role} = {cluster['name']} ({version}) tls={spec['tls']} ports={ports}")
    for src, dst in links:
        print(f"  {roles[src]['name']} -> {roles[dst]['name']}")
    for case in suite.get("cases", []):
        print(f"  case: {case}")


def nextest_filter(suite_list):
    expressions = [f"({case})" for suite in suite_list for case in suite.get("cases", [])]
    if not expressions:
        raise ValueError("no test cases configured for the selected suites")
    return " | ".join(expressions)


def group_suites(selected, topologies):
    grouped = {}
    for runner, name, suite in runnable_suites(selected):
        directory_name(runner)
        directory_name(name)
        resolve_suite(suite, topologies)
        grouped.setdefault(runner, []).append((name, suite))
    if not grouped:
        raise ValueError("no enabled test suites")
    return grouped


def discovery(action, selected, as_json, topologies, catalog):
    grouped = group_suites(selected, topologies)
    if action == "ci-matrix":
        # Keep credentials and the rest of the suite config out of job outputs.
        jobs = [
            {"runner": runner, "classic_docker_image_store": catalog.ci[runner].get("classic_docker_image_store", False)}
            for runner in grouped
        ]
        print(json.dumps({"include": jobs}))
        return
    if as_json:
        names = list(grouped) if action == "list-runners" else [name for name, _ in next(iter(grouped.values()))]
        print(json.dumps(names))
        return
    for runner, suite_list in grouped.items():
        detail = catalog.descriptions[runner]
        if action == "list-runners" or detail:
            print(with_description(runner, detail))
        for name, suite in suite_list:
            if action == "list-runners":
                title = f"  {name} ({suite.get('topology', 'no services')})"
                print(with_description(title, suite.get("description")))
                print(f"    nextest filter: {nextest_filter([suite])}")
            else:
                print(with_description(f"  {name}" if detail else name, suite.get("description")))
