import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from integration import cli, paths
from integration.config.catalog import load_runners, load_topologies
from integration.config.suites import select_suites
from integration.config.topology import resolve_suite
from integration.render import compose


def run_cli(*args):
    with patch("sys.stdout", new_callable=io.StringIO) as out:
        cli.main(list(args))
        return out.getvalue()


class CatalogTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runners = load_runners(paths.SCRIPTS / "test_suites.yaml")
        cls.topologies, cls.images = load_topologies(paths.TOPOLOGIES)

    def cluster(self, topology, role):
        return self.topologies[topology]["clusters"][role]

    def render(self, runner, name=None):
        entry, = select_suites([runner], self.runners, name)
        resolved = resolve_suite(entry.config, self.topologies)
        return compose.render_services(resolved.clusters, self.images, parallel=self.runners[runner].concurrency > 1)


class WorkspaceTestCase(CatalogTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / "suites.yaml"
        self.mock("integration.paths.RUNS", self.root / "runs")

    def mock(self, *args):
        patcher = patch(*args)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def configure(self, runners):
        self.config.write_text(yaml.safe_dump(runners, sort_keys=False))
        return ["--config", str(self.config)]
