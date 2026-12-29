"""Match INI fixtures to directed links and render private task configuration files."""

import configparser
import os
import re
import tempfile
from collections import defaultdict
from pathlib import Path

from dotenv.main import DotEnv, resolve_variables

from integration import paths
from integration.render.endpoints import db_type, update_endpoint

TASK_FILES = {"task_config.ini", "struct_task_config.ini"}


def task_environment(root):
    # Rust's dotenv::from_path keeps the first assignment, including empty values.
    values = {}
    for name in (".env.local", ".env"):
        for key, value in DotEnv(root / name, encoding="utf-8").parse():
            values.setdefault(key, value)
    return {**resolve_variables(values.items(), override=False), **os.environ}


def read_task(path, env):
    # Match IniLoader: whole-value placeholders, literal %, # and ; inside values.
    ini = configparser.ConfigParser(interpolation=None, delimiters=("=",), strict=False)
    try:
        ini.read_string(path.read_text(encoding="utf-8"))
    except configparser.Error:
        raise ValueError(f"{path}: invalid task INI") from None
    sections = {}
    for section in ini.sections():
        fields = sections[section] = {}
        for key, value in ini.items(section):
            placeholder = re.fullmatch(r"\{(\w+)\}", value or "")
            if placeholder:
                value = env.get(placeholder[1])
            if value and any(c in value for c in "\r\n\0"):
                raise ValueError(f"{path}: expected a single line for [{section}].{key}")
            fields[key] = value
    return sections


def matches_endpoint(fields, role, explicit):
    if fields["db_type"] != db_type(role):
        return False
    template = role["template"].removesuffix("-tls")
    if not explicit and template in ("mongo-sharding", "redis-module"):
        return False
    if fields["db_type"] != "redis":
        return True

    flag = fields.get("is_cluster", "")
    if flag not in ("", "true", "false"):
        raise ValueError("is_cluster must be true, false or empty")
    # Empty means runtime detection. Prefer standalone unless the task names a topology.
    if not flag and explicit:
        return True
    return (flag == "true") == (template == "redis-cluster")


def matching_links(task, roles, links):
    test = task.get("test", {})
    explicit = "topo" in test
    source = task["extractor"]
    target = task["sinker"] if task.get("sinker", {}).get("db_type") else task["checker"]
    if "url" in task.get("metacenter", {}):
        if "meta" not in roles:
            return []
    elif not explicit and "meta" in roles:
        return []
    # Kafka's additional src -> dst link is only used for setup and verification.
    if not explicit and "kafka" in roles and "kafka" not in (source["db_type"], target["db_type"]):
        return []

    marker = task.get("data_marker", {})
    src, dst = marker.get("src_node"), marker.get("dst_node")
    # A standalone -> Redis Cluster task can use logical data marker IDs.
    if src not in roles and dst not in roles and len(links) == 1:
        src = dst = None
    src, dst = test.get("src", src), test.get("dst", dst)
    return [
        (left, right) for left, right in links
        if (not src or src == left) and (not dst or dst == right)
        and matches_endpoint(source, roles[left], explicit)
        and matches_endpoint(target, roles[right], explicit)
    ]


def bind_cycles(tasks, topologies, fallback):
    # Cycle runners load every immediate subdirectory of a case as one directed task.
    groups = defaultdict(list)
    for path, task in tasks:
        marker = task.get("data_marker", {})
        if marker.get("src_node") and marker.get("dst_node"):
            groups[path.parent.parent, marker.get("topo_name")].append(task)

    for (case, _), group in groups.items():
        if len(group) < 2:
            continue
        edges = {(task["data_marker"]["src_node"], task["data_marker"]["dst_node"]) for task in group}
        for catalog in (topologies, fallback):
            candidates = [
                name for name, spec in catalog.items()
                if set(map(tuple, spec["links"])) == edges
                and all(matching_links(task, spec["clusters"], spec["links"]) for task in group)
            ]
            if candidates:
                break
        for task in group:
            if "topo" in task.get("test", {}):
                continue
            if len(candidates) != 1:
                raise ValueError(f"{case}: expected one topology for data marker links, specify [test] topo")
            task.setdefault("test", {})["topo"] = candidates[0]


def task_catalog(root, topologies, *, builtins=None):
    # A custom catalog can omit built-in topologies referenced by unrelated fixtures.
    builtins = builtins or {}
    env = task_environment(root)
    tasks = []
    for path in sorted(root.rglob("*task_config.ini")):
        if path.name not in TASK_FILES:
            continue
        task = read_task(path, env)
        test = task.get("test", {})
        if test.keys() - {"topo", "src", "dst"} or not all(test.values()):
            raise ValueError(f"{path}: invalid [test] settings")
        if "topo" in test and test["topo"] not in topologies:
            if test["topo"] in builtins:
                continue
            raise ValueError(f"{path}: unknown [test] topology {test['topo']!r}")
        target = task.get("sinker", {}).get("db_type") or task.get("checker", {}).get("db_type")
        if not task.get("extractor", {}).get("db_type") or not target:
            raise ValueError(f"{path}: expected source and destination db_type")
        if test:
            candidates = [test["topo"]] if "topo" in test else topologies
            if not any(matching_links(task, topologies[t]["clusters"], topologies[t]["links"])
                       for t in candidates):
                raise ValueError(f"{path}: [test] matches no topology link")
        tasks.append((path.relative_to(root), task))
    bind_cycles(tasks, topologies, builtins)
    return tasks


def matches_tls(task, source, target):
    # ssl_mode=require alone also occurs on regular servers, including MSSQL.
    extractor = task["extractor"]
    sinker = task.get("sinker") or task["checker"]
    uses_tls = False
    for fields, spec in ((extractor, source), (sinker, target)):
        if "ssl_ca_path" in fields or "ssl_client_cert_path" in fields:
            if not spec["tls"]:
                return False
            uses_tls = True
    if source["tls"] and target["tls"] and not uses_tls:
        return False
    if source["template"] == "mysql" and source["tls"]:
        return (extractor.get("extract_type") == "cdc") == source.get("cdc", False)
    return True


def render_task(task, topology, resolved):
    test = task.get("test", {})
    if test.get("topo", topology) != topology:
        return None
    matches = matching_links(task, resolved.roles, resolved.links)
    if not matches:
        return None
    if len(matches) > 1:
        # Ordinary unbound fixtures cannot be assigned to a star or mesh.
        if not test and "data_marker" not in task:
            return None
        raise ValueError(f"{topology}: multiple matching links, specify [test] src and dst")
    src, dst = matches[0]
    if not matches_tls(task, resolved.cluster(src).spec, resolved.cluster(dst).spec):
        return None
    sections = {s: fields.copy() for s, fields in task.items() if s != "test"}
    for section, role in (("extractor", src), ("sinker", dst), ("checker", dst),
                          ("resumer", dst), ("metacenter", "meta")):
        fields = sections.get(section)
        if fields is None or "url" not in fields:
            continue
        if role not in resolved.roles:
            raise ValueError(f"missing cluster role {role!r} for [{section}]")
        version, spec = resolved.cluster(role)
        update_endpoint(fields, version, spec)
    for section, fields in sections.items():
        for key, value in fields.items():
            if value is None:
                raise ValueError(f"missing environment value for [{section}].{key}")
    return sections


def render_tasks(catalog, topology, resolved):
    rendered = {}
    if not resolved.links:
        return rendered
    for relative, task in catalog:
        try:
            sections = render_task(task, topology, resolved)
        except ValueError as exc:
            raise ValueError(f"{relative}: {exc}") from exc
        if sections is not None:
            rendered[relative] = sections
    return rendered


def write_tasks(directory, rendered, *, parallel=False):
    if directory.resolve() != directory:
        raise ValueError(f"task path cannot contain symlinks: {directory}")
    for relative, sections in rendered.items():
        path = directory / relative
        if path.resolve() != path:
            raise ValueError(f"task path cannot contain symlinks: {path}")
        path.parent.mkdir(parents=True, exist_ok=True)
        ini = configparser.ConfigParser(interpolation=None)
        ini.read_dict(sections)
        # Rust resolves runtime paths relative to the workspace root.
        if parallel and ini.get("runtime", "log_dir", fallback="") in ("./logs", "logs"):
            ini["runtime"]["log_dir"] = os.path.relpath(directory.parent / "runtime", paths.ROOT)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            ini.write(stream, space_around_delimiters=False)
        Path(stream.name).replace(path)

    # Reusing a run with changed bindings must not leave old endpoints selectable.
    for path in directory.rglob("*task_config.ini"):
        if path.name in TASK_FILES and path.relative_to(directory) not in rendered:
            path.unlink()
