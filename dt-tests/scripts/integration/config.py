"""Load YAML mappings and convert legacy deployment catalogs."""

import yaml


class UniqueLoader(yaml.SafeLoader):
    """Reject duplicate names instead of silently dropping services."""

    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise ValueError(f"duplicate YAML key in mapping at {node.start_mark}")
        return mapping


def load_mapping(path):
    with path.open(encoding="utf-8") as stream:
        data = yaml.load(stream, Loader=UniqueLoader)
    if not isinstance(data, dict) or not data or not all(isinstance(k, str) for k in data):
        raise ValueError(f"{path} must contain a non-empty mapping with string keys")
    return data


def load_catalog(path, batch_config):
    data = load_mapping(path)
    if not all(isinstance(spec, dict) and "template" in spec for spec in data.values()):
        return data, batch_config

    # A legacy flat catalog lists separate deployments that form one environment.
    topologies, converted = {}, {}
    for batch, entries in batch_config.items():
        roles, versions = {}, {}
        if not isinstance(entries, list):
            raise ValueError(f"{batch}: expected a list of deployments")
        for entry in entries:
            if not isinstance(entry, dict) or entry.keys() != {"topology", "version"}:
                raise ValueError(f"{batch}: expected a legacy deployment and version")
            name = entry["topology"]
            if not isinstance(name, str) or name not in data:
                raise ValueError(f"{batch}: unknown deployment {name!r}")
            if name in versions and versions[name] != entry["version"]:
                raise ValueError(f"{batch}: conflicting versions for {name}")
            roles[name] = dict(data[name], name=name)
            versions[name] = entry["version"]
        topologies[batch] = {"clusters": roles, "links": []}
        converted[batch] = [{"topology": batch, "versions": versions}]
    return topologies, converted
