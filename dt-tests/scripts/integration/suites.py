"""Select suite batches and suites, report their configuration and build nextest filters."""

import json
from typing import NamedTuple

from .paths import directory_name
from .topology import resolve_suite


class Suite(NamedTuple):
    batch: str
    name: str
    config: dict


def select_suites(names, batch_config, requested=None):
    if requested is not None and len(names) != 1:
        raise ValueError("--suite requires exactly one batch")
    selected = []
    for batch in names:
        if batch not in batch_config:
            raise ValueError(f"unknown batch {batch!r}")
        if not isinstance(batch_config[batch], list) or not batch_config[batch]:
            raise ValueError(f"{batch}: expected a non-empty list of suites")
        seen = set()
        for suite in batch_config[batch]:
            if not isinstance(suite, dict):
                raise ValueError(f"{batch}: expected a mapping for each suite")
            name = suite.get("name", suite.get("topology", batch))
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"{batch}: expected a non-empty suite name")
            if name in seen:
                raise ValueError(f"{batch}: duplicate suite name {name!r}, use distinct names")
            seen.add(name)
            if requested is None or name == requested:
                selected.append(Suite(batch, name, suite))
        if requested is not None and requested not in seen:
            raise ValueError(f"{batch}: unknown suite {requested!r}")
    return selected


def select_render_suite(target, batch_config, topologies, requested=None, *, by_topology=False):
    if not by_topology and target in batch_config:
        matches = select_suites([target], batch_config, requested)
    elif by_topology or target in topologies:
        if target not in topologies:
            raise ValueError(f"unknown topology {target!r}")
        matches = [
            entry for entry in select_suites(list(batch_config), batch_config)
            if entry.config.get("topology") == target and (requested is None or entry.name == requested)
        ]
        if not matches and requested is not None:
            raise ValueError(f"{target}: unknown suite {requested!r} for this topology")
    else:
        if requested is not None:
            raise ValueError("--suite requires a batch or topology name")
        matches = [entry for entry in select_suites(list(batch_config), batch_config) if entry.name == target]
    if not matches:
        raise ValueError(f"no suite found for {target!r}")
    if len(matches) > 1:
        choices = "\n".join(f"  {batch} --suite {name}" for batch, name, _ in matches)
        raise ValueError(f"{target!r} matches multiple suites. Select a batch and --suite:\n{choices}")
    return matches[0]


def runnable_suites(entries):
    selected = []
    for entry in entries:
        batch, name, suite = entry
        if not isinstance(suite.get("enabled", True), bool):
            raise ValueError(f"{batch} / {name}: enabled must be a boolean")
        if suite.get("enabled", True) and "cases" in suite:
            selected.append(entry)
    return selected


def describe_suite(batch, name, suite, topologies):
    roles, links, clusters = resolve_suite(suite, topologies)
    print(f"{batch} / {name}" + (f" (topology: {suite['topology']})" if roles else ""))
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
    for batch, name, suite in runnable_suites(selected):
        directory_name(batch)
        directory_name(name)
        resolve_suite(suite, topologies)
        grouped.setdefault(batch, []).append((name, suite))
    if not grouped:
        raise ValueError("no enabled test suites")
    return grouped


def discovery(action, selected, as_json, topologies):
    grouped = group_suites(selected, topologies)
    if action == "ci-matrix":
        # Keep credentials and the rest of the suite config out of job outputs.
        jobs = [
            {
                "batch": batch,
                "suite": name,
                "classic_docker_image_store": suite.get("ci", {}).get("classic_docker_image_store", False),
            }
            for batch, suite_list in grouped.items()
            for name, suite in suite_list
        ]
        print(json.dumps({"include": jobs}))
        return
    if action == "list-batches" and not as_json:
        for batch, suite_list in grouped.items():
            print(batch)
            for name, suite in suite_list:
                print(f"  {name} ({suite.get('topology', 'no services')})")
                print(f"    nextest filter: {nextest_filter([suite])}")
        return
    names = list(grouped) if action == "list-batches" else [name for name, _ in next(iter(grouped.values()))]
    print(json.dumps(names) if as_json else "\n".join(names))
