import io
import unittest
from unittest.mock import patch

from integration import cli, compose, paths, suites
from integration.config import load_mapping


def run_cli(*args):
    with patch("sys.stdout", new_callable=io.StringIO) as out:
        cli.main(list(args))
        return out.getvalue()


class CatalogTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.batch_config = load_mapping(paths.SCRIPTS / "test_suites.yaml")
        cls.topologies = load_mapping(paths.SCRIPTS / "topologies.yaml")
        cls.images = load_mapping(paths.SCRIPTS / "images.yaml")

    def cluster(self, topology, role):
        return self.topologies[topology]["clusters"][role]

    def render(self, batch, name=None):
        selected = suites.select_suites([batch], self.batch_config, name)
        self.assertEqual(len(selected), 1)
        return compose.render_suite(selected[0].config, self.topologies, self.images)
