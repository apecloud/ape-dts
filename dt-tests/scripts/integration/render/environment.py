"""Render Compose services and task INIs from the same resolved topology."""

from dataclasses import dataclass
from pathlib import Path

from integration import paths
from integration.config.catalog import load_mapping, load_topologies
from integration.config.topology import resolve_suite
from integration.render import compose, task_config


@dataclass
class Environment:
    path: Path
    document: dict
    tasks: dict
    parallel: bool

    @property
    def has_services(self):
        return bool(self.document["services"])

    def write(self):
        if self.has_services:
            compose.write_compose(self.document, self.path)
            task_config.write_tasks(self.path.parent / "tasks", self.tasks, parallel=self.parallel)


@dataclass
class Renderer:
    topologies: dict
    images: dict
    tasks: list

    @classmethod
    def load(cls, args, topologies, images, *, include_tasks=True):
        if args.images:
            images = load_mapping(args.images)
        builtins = {}
        if args.topologies.resolve() != paths.TOPOLOGIES and (include_tasks or images is None):
            builtins, defaults = load_topologies(paths.TOPOLOGIES)
            if images is None:
                images = defaults
        tasks = task_config.task_catalog(paths.FIXTURES, topologies, builtins=builtins) if include_tasks else []
        return cls(topologies, images, tasks)

    def render(self, suite, path, *, parallel):
        resolved = resolve_suite(suite, self.topologies)
        services = compose.render_services(resolved.clusters, self.images, parallel=parallel)
        tasks = task_config.render_tasks(self.tasks, suite.get("topology"), resolved)
        return Environment(path, compose.compose_document(path, suite, services), tasks, parallel)
