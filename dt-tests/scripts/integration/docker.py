"""Manage saved Compose projects, health checks and container logs."""

import json
import os
import socket
import subprocess
import sys
import time

from . import console
from .config import load_mapping
from .paths import FIXTURES

RETRIES = 3


class ReadinessError(ValueError):
    """A service failed initialization or missed the readiness deadline."""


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
                raise ReadinessError(f"{name} exited with code {container['ExitCode']}")
            pending.discard(name)
        elif state == "running" and not name.endswith("-init"):
            if "healthcheck" not in services[name] or container.get("Health") == "healthy":
                pending.discard(name)
    return pending


def wait_ready(compose, services, timeout):
    # Compose --wait cannot distinguish all our one-shot initializers from servers.
    deadline = time.monotonic() + timeout
    while True:
        try:
            output = compose("ps", "--all", "--format", "json").stdout
        except subprocess.CalledProcessError as exc:
            # ps JSON includes container commands, which can contain credentials.
            reason = f"docker compose ps failed (exit {exc.returncode})"
            if exc.stderr:
                reason += f": {exc.stderr.strip()}"
            raise ReadinessError(reason) from exc
        if output.lstrip().startswith("["):
            containers = json.loads(output)
        else:
            containers = [json.loads(line) for line in output.splitlines() if line.strip()]
        pending = pending_services(services, containers)
        if not pending:
            console.status(f"🐳 Ready: {', '.join(services)}", console.GREEN)
            return
        if time.monotonic() >= deadline:
            raise ReadinessError(f"timed out waiting for {', '.join(sorted(pending))}")
        time.sleep(1)


def manage(action, path, timeout, log_tail=200):
    if action not in ("up", "down", "wait", "logs"):
        raise ValueError(f"unknown Compose action: {action}")
    document = load_mapping(path)
    project, services = document.get("name"), document.get("services")
    if not isinstance(project, str) or not project or not isinstance(services, dict) or not services:
        raise ValueError(f"invalid saved Compose project: {path}")
    env = os.environ.copy()
    if action == "up" and any(
        "DT_IT_HOST_IP" in s.get("environment", {}) for s in services.values()
    ):
        env["DT_IT_HOST_IP"] = host_ip()

    logs = path.parent / "logs"
    logs.mkdir(exist_ok=True)
    command = ["docker", "compose", "--env-file", str(FIXTURES / ".env"),
               "-p", project, "-f", path.name]

    def compose(*args):
        return subprocess.run(
            [*command, *args], cwd=path.parent, env=env, text=True, errors="replace",
            check=True, capture_output=True,
        )

    if action == "wait":
        return wait_ready(compose, services, timeout)
    if action == "logs":
        args = [*command, "logs", "--no-color", "--tail", str(log_tail)]
        with (logs / "docker.log").open("w", encoding="utf-8", buffering=1) as log:
            with subprocess.Popen(args, cwd=path.parent, env=env, text=True, errors="replace",
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process:
                try:
                    for line in process.stdout:
                        log.write(console.ANSI.sub("", line))
                        print(line, end="", flush=True)
                    if process.wait():
                        raise subprocess.CalledProcessError(process.returncode, args)
                finally:
                    if process.poll() is None:
                        process.terminate()
        return

    args = ("up", "-d", "--quiet-pull") if action == "up" else ("down", "-v")
    log = logs / "compose.log"

    def record(message):
        with log.open("a", encoding="utf-8") as stream:
            print(console.ANSI.sub("", message.rstrip()), file=stream)

    for attempt in range(RETRIES + 1):
        try:
            result = compose(*args)
            record(f"$ docker compose {' '.join(args)}\n{result.stdout}{result.stderr}")
            if action == "up":
                wait_ready(compose, services, timeout)
            else:
                console.status("🧹 Services and volumes removed", console.GREEN)
            return
        except (subprocess.CalledProcessError, ReadinessError) as exc:
            if isinstance(exc, subprocess.CalledProcessError):
                reason = f"docker compose {action} failed (exit {exc.returncode})"
                details = (exc.stdout or "") + (exc.stderr or "")
            else:
                reason, details = str(exc), ""
            record(f"{action} attempt {attempt + 1}: {reason}\n{details}")
            if attempt == RETRIES:
                if details:
                    print(details, file=sys.stderr, flush=True)
                raise ValueError(f"{reason} after {RETRIES} retries (see {log})") from exc
            console.status(f"⚠️  {reason} · retry {attempt + 1}/{RETRIES}", console.YELLOW)
            time.sleep(attempt + 1)
