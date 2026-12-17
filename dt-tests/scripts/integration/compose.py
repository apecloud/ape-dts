"""Render Compose services and write projects with relative bind mounts."""

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

import yaml
from jinja2 import Environment, FileSystemLoader, StrictUndefined, TemplateError

from .cluster_config import cluster_accounts, cluster_ports, normalize_cluster
from .config import UniqueLoader
from .paths import DT_TESTS, SCRIPTS
from .topology import resolve_suite

TEMPLATES = Environment(
    loader=FileSystemLoader(SCRIPTS / "templates"),
    undefined=StrictUndefined,
    trim_blocks=True,
    lstrip_blocks=True,
    keep_trailing_newline=True,
)


def compose_string(value):
    # Compose expands dollar signs even in quoted YAML strings.
    return json.dumps(value.replace("$", "$$"), ensure_ascii=False)


TEMPLATES.filters["compose"] = compose_string


def resolve_image(name, engine, version, tls, images):
    # Older image catalogs had separate mysql-tls and postgres-tls families.
    if not isinstance(engine, str):
        raise ValueError(f"{name}: expected an engine name")
    family = images.get(f"{engine}-tls", images.get(engine)) if tls else images.get(engine)
    image = family.get(version) if isinstance(family, dict) else None
    mode = "tls" if tls else "default"
    if isinstance(image, dict):
        image = image.get(mode)
    if not isinstance(image, str) or not image:
        raise ValueError(f"{name}: no image for {engine} version {version!r} ({mode})")
    return image


def render_cluster(name, version, spec, images):
    spec = normalize_cluster(name, spec)
    engine = spec.get("engine", spec["template"])
    image = resolve_image(name, engine, version, spec["tls"], images)
    ports, numbers = cluster_ports(name, spec)
    accounts = cluster_accounts(name, spec)
    try:
        template = TEMPLATES.get_template(spec["template"] + ".yaml.j2")
        fragment = template.render(
            spec, name=name, engine=engine, version=version, image=image,
            ports=ports, accounts=accounts,
        )
        services = yaml.load(fragment, Loader=UniqueLoader)
    except yaml.YAMLError as exc:
        raise ValueError(f"{name}: invalid rendered YAML") from exc
    except (TemplateError, TypeError) as exc:
        raise ValueError(f"{name}: {exc}") from exc
    published = [
        int(port.split(":")[0])
        for service in services.values()
        for port in service.get("ports", [])
    ]
    if sorted(published) != sorted(numbers):
        raise ValueError(f"{name}: configured ports do not match the published ports")
    return services


def render_suite(suite, topologies, images, *, parallel=False):
    return render_services(resolve_suite(suite, topologies).clusters, images, parallel=parallel)


def render_services(clusters, images, *, parallel=False):
    services = {}
    ports = {}
    for name, (version, cluster) in clusters.items():
        if cluster["template"] == "minio-init":
            if "accounts" in cluster:
                raise ValueError(f"{name}: configure accounts on the MinIO server")
            server = cluster.get("server")
            if server not in clusters:
                raise ValueError(f"{name}: missing dependency {server}")
            server_spec = clusters[server].spec
            if "accounts" in server_spec:
                cluster = dict(cluster, accounts=server_spec["accounts"])
        group = render_cluster(name, version, cluster, images)
        for service, spec in group.items():
            if service in services:
                raise ValueError(f"duplicate service {service}")
            for port in spec.get("ports", []):
                host = int(port.split(":")[0])
                if not 1 <= host <= 65535:
                    raise ValueError(f"{service}: invalid host port {host}")
                if host in ports:
                    raise ValueError(f"port {host} shared by {ports[host]} and {service}")
                ports[host] = service
            if parallel:
                # Compose scopes generated container names to this suite's unique project.
                spec.pop("container_name", None)
            services[service] = spec
    for name, spec in services.items():
        for dependency in spec.get("depends_on", []):
            if dependency not in services:
                raise ValueError(f"{name}: missing dependency {dependency}")
    return services


def compose_document(path, suite, services):
    digest = hashlib.sha256(str(path.parent).encode()).hexdigest()[:12]
    project = f"ape-dts-topo-{digest}"
    document = {"name": project, "services": services}
    if services:
        topology = re.sub(r"[^a-zA-Z0-9_.-]+", "-", suite["topology"])
        document["networks"] = {"default": {"name": f"ape-dts-{topology}-{digest}"}}
    return document


def write_compose(document, output):
    # Compose resolves bind mounts relative to the file, while templates use dt-tests/.
    output.parent.mkdir(parents=True, exist_ok=True)
    for directory in ("logs", "tasks", "results"):
        (output.parent / directory).mkdir(exist_ok=True)
    base = os.path.relpath(DT_TESTS, output.parent)
    result = {}
    for name, service in document["services"].items():
        if "volumes" in service:
            mounts = [
                base + mount[1:] if mount.startswith("./") else mount
                for mount in service["volumes"]
            ]
            service = dict(service, volumes=mounts)
        result[name] = service

    # The document can contain credentials. Replace it atomically with a private file.
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        path = Path(tmp) / "compose.yaml"
        path.write_text(yaml.safe_dump(dict(document, services=result), sort_keys=False), encoding="utf-8")
        path.chmod(0o600)
        path.replace(output)
