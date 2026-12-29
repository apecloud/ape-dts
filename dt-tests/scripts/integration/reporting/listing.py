"""Text listings and the GitHub Actions job matrix."""

import json
from itertools import groupby

from integration.config.suites import nextest_filter
from integration.config.topology import resolve_suite
from integration.reporting.console import with_description


def list_suites(selected, runners, topologies):
    for name, group in groupby(selected, key=lambda entry: entry.runner):
        if runners[name].description:
            print(with_description(name, runners[name].description))
        for entry in group:
            try:
                describe_suite(*entry, topologies)
            except ValueError as exc:
                raise ValueError(f"{name} / {entry.name}: {exc}") from exc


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


def discovery(action, grouped, as_json, runners):
    if action == "ci-matrix":
        # Keep credentials and the rest of the suite config out of job outputs.
        jobs = [
            {"runner": runner, "classic_docker_image_store": runners[runner].classic_docker_image_store}
            for runner in grouped
        ]
        print(json.dumps({"include": jobs}))
        return
    if as_json:
        names = list(grouped) if action == "list-runners" else [name for name, _ in next(iter(grouped.values()))]
        print(json.dumps(names))
        return
    for runner, suite_list in grouped.items():
        detail = runners[runner].description
        if action == "list-runners" or detail:
            print(with_description(runner, detail))
        for name, suite in suite_list:
            if action == "list-runners":
                title = f"  {name} ({suite.get('topology', 'no services')})"
                print(with_description(title, suite.get("description")))
                print(f"    nextest filter: {nextest_filter([suite])}")
            else:
                print(with_description(f"  {name}" if detail else name, suite.get("description")))
