"""Adapt task connections to the published ports and accounts of each engine."""

from urllib.parse import quote, unquote, urlsplit

from integration.config.cluster import cluster_accounts, cluster_ports

PORT_KEYS = {
    "redis": "client", "redis-module": "client", "mongo-rs": "mongo",
    "mongo-sharding": "mongos", "clickhouse": "http", "starrocks": "mysql", "doris": "mysql",
}
# Defaults for missing connection placeholders in the shipped Compose templates.
DEFAULTS = {
    "mysql": ("mysql", "root", "123456"),
    "pg": ("postgres", "postgres", "postgres"),
    "mongo": ("mongodb", "root", "123456"),
    "redis": ("redis", "", "123456"),
    "mssql": ("mssql", "sa", "ApeDts_mssql_2022!"),
    "clickhouse": ("http", "admin", "123456"),
    "starrocks": ("mysql", "root", ""),
    "doris": ("mysql", "root", ""),
    "tidb": ("mysql", "root", ""),
}


def db_type(cluster):
    engine = cluster["template"].split("-")[0]
    return "pg" if engine == "postgres" else engine


def endpoint_port(spec, version, key):
    ports, _ = cluster_ports(spec["name"], spec)
    template = spec["template"]
    if template == "redis-cluster":
        # The client discovers the other nodes from the seed's cluster slots.
        return next(iter(ports.values()))["client"]
    if key == "stream_load_url":
        return ports["be" if template == "doris" or version.startswith("2.") else "http"]
    return ports[PORT_KEYS.get(template, template)]


def update_endpoint(fields, version, spec):
    engine = db_type(spec)
    template = spec["template"]
    host = spec.get("host", spec.get("ip", "localhost" if spec["tls"] else "127.0.0.1"))
    if engine == "kafka":
        fields["url"] = f"{host}:{endpoint_port(spec, version, 'url')}"
        return

    scheme, user, password = DEFAULTS[engine]
    plain_redis = engine == "redis" and not spec["tls"] and (template != "redis" or version == "2.8")
    if template == "mongo-sharding" or plain_redis:
        user, password = "", ""
    if engine == "redis" and spec["tls"]:
        scheme = "rediss"
    suffix = {"pg": "/postgres", "mongo": "/?directConnection=true"}.get(engine, "")
    if template == "mongo-sharding":
        suffix = ""
    accounts = cluster_accounts(spec["name"], spec)
    separate = "username" in fields or "password" in fields
    for key in ("url", "stream_load_url"):
        if key not in fields:
            continue
        original = fields[key]
        try:
            url = urlsplit(original or f"{scheme}://{host}{suffix}")
            if not url.scheme or not url.hostname:
                raise ValueError
        except ValueError:
            raise ValueError(f"invalid {engine} {key}") from None
        account = accounts.get("default" if engine == "redis" else "admin")
        username = fields.get("username") or unquote(url.username or "")
        if "user" in accounts and username == accounts["user"]["username"]:
            account = accounts["user"]
        if account:
            user, password = account.get("username", ""), account["password"]
        auth = url.netloc.rpartition("@")[0]
        if separate:
            for field, default in (("username", user), ("password", password)):
                if account or fields.get(field) is None:
                    fields[field] = default
            if account:
                auth = ""
        elif account or not original:
            auth = quote(user, safe="")
            if password:
                auth += ":" + quote(password, safe="")
        port = endpoint_port(spec, version, key)
        address = f"{host}:{port}"
        fields[key] = url._replace(netloc=f"{auth}@{address}" if auth else address).geturl()
