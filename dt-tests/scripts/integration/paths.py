"""Locate repository inputs and confine generated projects to the runs directory."""

import re
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[1]
TOPOLOGIES = SCRIPTS / "topologies.yaml"
DT_TESTS = SCRIPTS.parent
ROOT = DT_TESTS.parent
FIXTURES = DT_TESTS / "tests"
RUNS = DT_TESTS / "runs"


def directory_name(value):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", value):
        raise ValueError(f"expected a non-empty directory name without a path, got {value!r}")
    return value


def compose_path(run, runner, name):
    relative = Path(directory_name(runner)) / directory_name(name) / "docker-compose.yml"
    if run is None:
        # Never guess which saved environment the user means.
        matches = sorted(d.name for d in RUNS.glob("*") if (d / relative).is_file())
        if not matches:
            raise ValueError(f"no saved Compose file for {runner} / {name}")
        if len(matches) > 1:
            raise ValueError(f"multiple runs for {runner} / {name}, specify --run-dir from {', '.join(matches)}")
        run = matches[0]
    path = RUNS / directory_name(run) / relative
    if path.resolve() != path:
        raise ValueError(f"run path cannot contain symlinks: {path}")
    return path


def saved_compose_path(run, runner, name):
    path = compose_path(run, runner, name)
    if not path.is_file():
        raise ValueError(f"missing saved environment: {path}")
    return path
