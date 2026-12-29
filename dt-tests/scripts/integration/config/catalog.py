"""Load YAML mappings and convert legacy deployment catalogs."""

from dataclasses import dataclass, replace

import yaml

from integration.config import ConfigError


class UniqueLoader(yaml.SafeLoader):
    """Reject duplicate names instead of silently dropping services."""

    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ConfigError(f"duplicate YAML key in mapping at {node.start_mark}")
        return mapping


def load_mapping(path):
    with path.open(encoding="utf-8") as stream:
        data = yaml.load(stream, Loader=UniqueLoader)
    return require_mapping(data, path)


def require_mapping(data, name):
    if not isinstance(data, dict) or not data or not all(isinstance(k, str) for k in data):
        raise ConfigError(f"{name} must contain a non-empty mapping with string keys")
    return data


def load_topologies(path):
    data = load_mapping(path)
    if not data.keys() & {"topologies", "images"}:
        # Legacy files list topologies directly and use a separate image map.
        return data, None
    if data.keys() != {"topologies", "images"}:
        raise ConfigError(f"{path}: expected exactly the topologies and images sections")
    topologies = require_mapping(data["topologies"], f"{path}: topologies")
    images = require_mapping(data["images"], f"{path}: images")
    return topologies, images


@dataclass
class Runner:
    suites: list[dict]
    description: str = ""
    concurrency: int = 1
    classic_docker_image_store: bool = False


def description(spec, name):
    if "description" not in spec:
        return ""
    value = spec["description"]
    if not isinstance(value, str) or not value.strip() or value.splitlines() != [value]:
        raise ConfigError(f"{name}: description must be a non-empty single line of text")
    return value.strip()


def runner_ci(name, ci):
    if not isinstance(ci, dict) or ci.keys() - {"classic_docker_image_store"}:
        raise ConfigError(f"{name}: ci must be a mapping with only classic_docker_image_store")
    if not isinstance(ci.get("classic_docker_image_store", False), bool):
        raise ConfigError(f"{name}: ci.classic_docker_image_store must be a boolean")
    return ci


def load_runners(path) -> dict[str, Runner]:
    runners = {}
    for name, spec in load_mapping(path).items():
        if isinstance(spec, list):
            # Legacy lists attached Docker requirements to individual suites.
            ci = {}
            for suite in spec:
                if isinstance(suite, dict) and "ci" in suite:
                    options = runner_ci(name, suite.pop("ci"))
                    if options.get("classic_docker_image_store"):
                        ci = options
            spec = {"suites": spec, "ci": ci}
        fields = {"ci", "description", "suites", "parallel", "concurrency"}
        if not isinstance(spec, dict) or spec.keys() - fields or "suites" not in spec:
            raise ConfigError(f"{name}: expected suites and optional description, ci, parallel and concurrency")
        parallel = spec.get("parallel", False)
        limit = spec.get("concurrency", 2)
        if not isinstance(parallel, bool):
            raise ConfigError(f"{name}: parallel must be a boolean")
        if type(limit) is not int or limit < 1:
            raise ConfigError(f"{name}: concurrency must be a positive integer")
        ci = runner_ci(name, spec.get("ci", {}))
        runners[name] = Runner(
            suites=spec["suites"],
            description=description(spec, name),
            concurrency=limit if parallel else 1,
            classic_docker_image_store=ci.get("classic_docker_image_store", False),
        )
    return runners


def convert_legacy_deployments(data, runners):
    if not all(isinstance(spec, dict) and "template" in spec for spec in data.values()):
        return data, runners

    # A legacy flat catalog lists separate deployments that form one environment.
    topologies, converted = {}, {}
    for runner, config in runners.items():
        entries = config.suites
        roles, versions = {}, {}
        if not isinstance(entries, list):
            raise ConfigError(f"{runner}: expected a list of deployments")
        for entry in entries:
            if not isinstance(entry, dict) or entry.keys() != {"topology", "version"}:
                raise ConfigError(f"{runner}: expected a legacy deployment and version")
            name = entry["topology"]
            if not isinstance(name, str) or name not in data:
                raise ConfigError(f"{runner}: unknown deployment {name!r}")
            if name in versions and versions[name] != entry["version"]:
                raise ConfigError(f"{runner}: conflicting versions for {name}")
            roles[name] = dict(data[name], name=name)
            versions[name] = entry["version"]
        topologies[runner] = {"clusters": roles, "links": []}
        converted[runner] = replace(config, suites=[{"topology": runner, "versions": versions}])
    return topologies, converted
