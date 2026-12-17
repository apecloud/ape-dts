"""Resolve a suite into roles, directed links and versioned clusters."""

import re
from copy import deepcopy
from typing import NamedTuple

from .cluster_config import normalize_cluster


class ResolvedCluster(NamedTuple):
    version: str
    spec: dict


class ResolvedTopology(NamedTuple):
    roles: dict
    links: list
    clusters: dict[str, ResolvedCluster]

    def cluster(self, role: str) -> ResolvedCluster:
        return self.clusters[self.roles[role]["name"]]


def resolve_topology(name, topologies):
    if not isinstance(name, str) or name not in topologies:
        raise ValueError(f"unknown topology {name!r}")
    topology = topologies[name]
    if not isinstance(topology, dict) or topology.keys() != {"clusters", "links"}:
        raise ValueError(f"{name}: expected clusters and links")
    roles, links = topology["clusters"], topology["links"]
    if not isinstance(roles, dict) or not isinstance(links, list):
        raise ValueError(f"{name}: expected a cluster mapping and a list of links")
    for role, spec in roles.items():
        if not isinstance(role, str) or not isinstance(spec, dict):
            raise ValueError(f"{name}.{role}: expected a cluster definition")
        if not isinstance(spec.get("name"), str) or not spec["name"]:
            raise ValueError(f"{name}.{role}: missing cluster name")
    for link in links:
        if not isinstance(link, list) or len(link) != 2:
            raise ValueError(f"{name}: expected a [from, to] link, got {link!r}")
        for role in link:
            if not isinstance(role, str) or role not in roles:
                raise ValueError(f"{name}: unknown role {role!r} in link {link}")
    return roles, links


def merge_overrides(target, changes):
    """Apply nested changes to a private cluster copy, removing optional defaults with null."""
    for key, value in changes.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            merge_overrides(target[key], value)
        elif value is None and key in target:
            del target[key]
        else:
            target[key] = deepcopy(value)


def resolve_suite(suite, topologies):
    if not isinstance(suite.get("enabled", True), bool):
        raise ValueError("enabled must be a boolean")
    ci = suite.get("ci", {})
    if not isinstance(ci, dict) or ci.keys() - {"classic_docker_image_store"}:
        raise ValueError("ci must be a mapping with only classic_docker_image_store")
    if not isinstance(ci.get("classic_docker_image_store", False), bool):
        raise ValueError("ci.classic_docker_image_store must be a boolean")
    if "cases" in suite:
        cases = suite["cases"]
        if not isinstance(cases, list) or not cases or not all(
            isinstance(case, str) and case.strip() for case in cases
        ):
            raise ValueError("cases must be a non-empty list of nextest filters")
        if suite.keys() - {"name", "enabled", "ci"} == {"cases"}:
            return ResolvedTopology({}, [], {})
    if suite.keys() - {"name", "cases", "overrides", "enabled", "ci"} != {"topology", "versions"}:
        raise ValueError("each topology requires versions for each cluster role")
    roles, links = resolve_topology(suite["topology"], topologies)
    versions = suite["versions"]
    if not isinstance(versions, dict) or versions.keys() != roles.keys():
        raise ValueError(f"specify versions for exactly {', '.join(roles)}")
    overrides = suite.get("overrides", {})
    if not isinstance(overrides, dict) or overrides.keys() - roles.keys():
        raise ValueError(f"overrides must be keyed by roles from {', '.join(roles)}")

    clusters = {}
    for role, base in roles.items():
        name = base["name"]
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", name):
            raise ValueError(f"invalid cluster name {name!r}")
        version = versions[role]
        if not isinstance(version, str):
            raise ValueError(f"{role}: quote the database version in YAML")
        changes = overrides.get(role, {})
        if not isinstance(changes, dict):
            raise ValueError(f"{role}: expected a mapping of overrides")
        forbidden = changes.keys() & {"name", "template", "engine", "version", "image"}
        if forbidden:
            raise ValueError(f"{role}: cannot override {', '.join(sorted(forbidden))}")
        if "tls" in changes and not isinstance(changes["tls"], bool):
            raise ValueError(f"{role}: tls must be a boolean")
        spec = deepcopy(base)
        merge_overrides(spec, changes)
        spec = normalize_cluster(name, spec)
        if name in clusters:
            previous, config = clusters[name]
            if previous != version:
                raise ValueError(f"{name}: conflicting versions {previous} and {version}")
            if config != spec:
                raise ValueError(f"conflicting definitions for cluster {name!r}")
        clusters[name] = ResolvedCluster(version, spec)
    return ResolvedTopology(roles, links, clusters)
