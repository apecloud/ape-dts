import io
import unittest
from unittest.mock import patch

from integration import cli, compose, paths, suites
from integration.config import load_runners, load_topologies


def run_cli(*args):
    with patch("sys.stdout", new_callable=io.StringIO) as out:
        cli.main(list(args))
        return out.getvalue()


class CatalogTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        catalog = load_runners(paths.SCRIPTS / "test_suites.yaml")
        cls.suite_lists = catalog.suites
        cls.concurrency = catalog.concurrency
        cls.topologies, cls.images = load_topologies(paths.TOPOLOGIES)

    def cluster(self, topology, role):
        return self.topologies[topology]["clusters"][role]

    def render(self, runner, name=None):
        selected = suites.select_suites([runner], self.suite_lists, name)
        self.assertEqual(len(selected), 1)
        return compose.render_suite(selected[0].config, self.topologies, self.images,
                                    parallel=self.concurrency.get(runner, 1) > 1)
