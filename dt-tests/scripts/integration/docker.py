"""Manage saved Compose projects, health checks and container logs."""

import json
import os
import socket
import subprocess
import time

from .config import load_mapping
from .paths import FIXTURES


def host_ip():
    if os.environ.get("DT_IT_HOST_IP"):
        return os.environ["DT_IT_HOST_IP"]
    # Ask the OS which local IPv4 address it would route through, without sending data.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.connect(("1.1.1.1", 80))
        return sock.getsockname()[0]


def pending_services(services, containers):
    pending = set(services)
    for container in containers:
        name = container["Service"]
        if name not in services:
            continue
        state = container["State"]
        if state == "exited":
            if not name.endswith("-init") or container["ExitCode"] != 0:
                raise ValueError(f"{name} exited with code {container['ExitCode']}")
            pending.discard(name)
        elif state == "running" and not name.endswith("-init"):
            if "healthcheck" not in services[name] or container.get("Health") == "healthy":
                pending.discard(name)
    return pending


def manage(action, path, timeout, log_tail=200):
    document = load_mapping(path)
    project, services = document.get("name"), document.get("services")
    if not isinstance(project, str) or not project or not isinstance(services, dict) or not services:
        raise ValueError(f"invalid saved Compose project: {path}")
    env = os.environ.copy()
    if action == "up" and any(
        "DT_IT_HOST_IP" in s.get("environment", {}) for s in services.values()
    ):
        env["DT_IT_HOST_IP"] = host_ip()

    def compose(*args, capture=False):
        return subprocess.run(
            ["docker", "compose", "--env-file", str(FIXTURES / ".env"),
             "-p", project, "-f", path.name, *args],
            cwd=path.parent,
            env=env,
            text=True,
            check=True,
            stdout=subprocess.PIPE if capture else None,
        ).stdout

    print(f"Compose project {project}", flush=True)
    if action == "down":
        compose("down", "-v")
        return

    if action == "logs":
        output = compose("logs", "--no-color", "--tail", str(log_tail), capture=True)
        (path.parent / "logs").mkdir(exist_ok=True)
        (path.parent / "logs/docker.log").write_text(output, encoding="utf-8")
        print(output, end="")
        return
    if action == "up":
        compose("up", "-d", "--quiet-pull")
    # Compose --wait cannot distinguish all our one-shot initializers from servers.
    deadline = time.monotonic() + timeout
    while True:
        output = compose("ps", "--all", "--format", "json", capture=True)
        if output.lstrip().startswith("["):
            containers = json.loads(output)
        else:
            containers = [json.loads(line) for line in output.splitlines() if line.strip()]
        pending = pending_services(services, containers)
        if not pending:
            print(f"Ready: {', '.join(services)}")
            return
        if time.monotonic() >= deadline:
            raise ValueError(f"timed out waiting for {', '.join(sorted(pending))}")
        time.sleep(1)
