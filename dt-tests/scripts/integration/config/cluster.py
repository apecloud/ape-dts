"""Cluster parameters consumed by the Compose service templates."""

import re

from integration.config import ConfigError

TLS_TEMPLATES = {
    "mysql", "postgres", "mssql", "mongo", "mongo-rs", "mongo-sharding",
    "redis", "redis-cluster",
}


def normalize_cluster(name, spec):
    """Translate legacy template names before comparing shared deployments."""
    template = spec.get("template") if isinstance(spec, dict) else None
    if not isinstance(template, str) or not template:
        raise ConfigError(f"{name}: missing template")
    legacy_tls = template.endswith("-tls")
    tls = spec.get("tls", legacy_tls)
    if not isinstance(tls, bool):
        raise ConfigError(f"{name}: tls must be a boolean")
    if legacy_tls and not tls:
        raise ConfigError(f"{name}: tls: false conflicts with {template}")
    template = template.removesuffix("-tls")
    if tls and template not in TLS_TEMPLATES:
        raise ConfigError(f"{name}: {template} does not support TLS")
    return dict(spec, template=template, tls=tls)


def legacy_ports(spec):
    """Accept catalogs that predate named ports."""
    if "port" not in spec:
        return {}
    port = spec["port"]
    template = spec["template"]
    if template == "redis-cluster":
        if "bus_port" not in spec:
            raise ConfigError("missing bus_port")
        return {
            f"node{i + 1}": {"client": port + i, "bus": spec["bus_port"] + i}
            for i in range(3)
        }
    if template == "mongo-sharding":
        return {"mongos": port, "shard": port + 1, "config": port + 2}
    engine = template.split("-")[0]
    primary = {
        "redis": "client", "starrocks": "mysql", "doris": "mysql",
        "clickhouse": "native", "minio": "api",
    }.get(engine, engine)
    return {primary: port, **{k[:-5]: v for k, v in spec.items() if k.endswith("_port")}}


def port_numbers(ports, path):
    if not isinstance(ports, dict):
        raise ConfigError(f"{path}: expected named ports")
    for key, value in ports.items():
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", key):
            raise ConfigError(f"{path}: invalid port name")
        if isinstance(value, dict) and value:
            yield from port_numbers(value, f"{path}.{key}")
        elif type(value) is int and 1 <= value <= 65535:
            yield value
        else:
            raise ConfigError(f"{path}.{key}: invalid port")


def cluster_ports(name, spec):
    if not all(isinstance(key, str) for key in spec):
        raise ConfigError(f"{name}: invalid cluster fields")
    flat = {k: v for k, v in spec.items() if k == "port" or k.endswith("_port")}
    if "ports" in spec and flat:
        raise ConfigError(f"{name}: cannot mix ports with legacy port fields")
    if flat:
        for key, value in flat.items():
            if type(value) is not int or not 1 <= value <= 65535:
                raise ConfigError(f"{name}: invalid {key}")
    ports = spec["ports"] if "ports" in spec else legacy_ports(spec)
    numbers = list(port_numbers(ports, f"{name}.ports"))
    template = spec["template"]
    if template == "redis-cluster":
        if len(ports) < 3 or any(
            not isinstance(p, dict) or p.keys() != {"client", "bus"} for p in ports.values()
        ):
            raise ConfigError(f"{name}: need at least three nodes with client and bus ports")
        if spec["tls"] and len(ports) != 3:
            raise ConfigError(f"{name}: the existing TLS initializer requires three nodes")
    return ports, numbers


def cluster_accounts(name, spec):
    if "accounts" not in spec:
        return {}
    accounts = spec["accounts"]
    template = spec["template"]
    engine = template.split("-")[0]
    if template in ("redis", "redis-cluster"):
        if spec["tls"]:
            raise ConfigError(f"{name}: Redis TLS scripts use fixed credentials")
        allowed = {"default"}
    elif template == "mysql":
        allowed = {"admin", "user"}
    elif template in ("mongo", "mongo-rs", "minio", "minio-init", "postgres", "mssql", "clickhouse"):
        allowed = {"admin"}
    else:
        raise ConfigError(f"{name}: {template} does not support accounts")
    if not isinstance(accounts, dict) or not accounts or accounts.keys() - allowed:
        raise ConfigError(f"{name}: expected accounts from {sorted(allowed)}")
    for role, account in accounts.items():
        if not isinstance(account, dict) or account.keys() - {"username", "password"}:
            raise ConfigError(f"{name}: invalid {role} account")
        user = account.get("username", "")
        password = account.get("password")
        if not isinstance(user, str) or (engine != "redis" and not user):
            raise ConfigError(f"{name}: {role} requires a username")
        if not isinstance(password, str) or (not password and engine != "redis"):
            raise ConfigError(f"{name}: {role} requires a password string")
        if any(c in user + password for c in "\r\n\0"):
            raise ConfigError(f"{name}: credentials must be single-line strings")
        fixed = {"mysql": "root", "mssql": "sa", "redis": ""}.get(engine)
        if role != "user" and fixed is not None and user != fixed:
            raise ConfigError(f"{name}: expected {fixed!r} as the {role} username")
        if role == "user" and user == "root":
            raise ConfigError(f"{name}: configure root under accounts.admin")
        if (template == "mongo" or (template == "postgres" and spec["tls"])) and user == "ape_dts":
            raise ConfigError(f"{name}: ape_dts is reserved by the initialization script")
        if template == "mysql" and spec["tls"] and user == ("ape_cdc" if spec.get("cdc") else "ape_dts"):
            raise ConfigError(f"{name}: username reserved by the TLS initialization script")
        # The existing replica-set bootstrap embeds credentials in JS and a MongoDB URI.
        if template.startswith("mongo-rs") and not re.fullmatch(r"[a-zA-Z0-9_.!~-]+", user + password):
            raise ConfigError(f"{name}: credentials incompatible with the MongoDB bootstrap script")
    return accounts
