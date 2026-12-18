from unittest.mock import patch

import yaml

from integration.config.catalog import Runner, UniqueLoader, convert_legacy_deployments
from integration.config.suites import select_suites
from integration.config.topology import resolve_suite, resolve_topology
from tests.support import CatalogTestCase


class TopologyTests(CatalogTestCase):
    def test_nested_overrides_are_local(self):
        base = self.cluster("redis_cluster_to_cluster", "src")
        changes = {"ports": {"node1": {"client": 29100}}, "accounts": {"default": {"password": "new"}}}
        suite = {"topology": "redis_cluster_to_cluster", "versions": {"src": "7.0", "dst": "7.0"},
                 "overrides": {"src": changes}}
        with patch.dict(self.runners, demo=Runner([suite])):
            services = self.render("demo")
        node = services["redis-source-cluster-node1"]
        self.assertEqual(node["ports"], ["29100:6379", "16361:16379"])
        self.assertEqual(node["environment"]["REDISCLI_AUTH"], "new")
        self.assertEqual(base["ports"]["node1"]["client"], 26361)
        self.assertNotIn("accounts", base)
        self.assertNotIn("REDISCLI_AUTH", services["redis-target-cluster-node1"]["environment"])

    def test_invalid_suite(self):
        suite = {"name": "pg", "topology": "pg_to_pg", "versions": {"src": "13", "dst": "17"}}
        with self.assertRaisesRegex(ValueError, "duplicate suite name"):
            select_suites(["runner"], {"runner": Runner([suite, suite])})
        with self.assertRaisesRegex(ValueError, "duplicate YAML key"):
            yaml.load("db: []\ndb: []", Loader=UniqueLoader)
        for change, error in [
            ({"cases": []}, "cases must be"),
            ({"description": "two\nlines"}, "description"),
            ({"topology": "unknown"}, "unknown topology"),
            ({"versions": {"src": "13"}}, "specify versions"),
            ({"versions": {"src": 13, "dst": "17"}}, "quote"),
            ({"versions": {"src": "0", "dst": "17"}}, "no image"),
            ({"overrides": {"unknown": {}}}, "overrides must be keyed"),
            ({"overrides": {"src": {"image": "invalid"}}}, "cannot override"),
            ({"overrides": {"src": {"tls": "false"}}}, "boolean"),
            ({"overrides": {"src": {"ports": {"postgres": 5434}}}}, "port 5434 shared"),
        ]:
            with (
                self.subTest(change=change),
                patch.dict(self.runners, demo=Runner([suite | change])),
                self.assertRaisesRegex(ValueError, error),
            ):
                self.render("demo")

    def test_shared_clusters(self):
        suite = {"topology": "pair", "versions": {"src": "13", "dst": "13"}}
        spec = {"name": "db", "template": "postgres", "ports": {"postgres": 5433}}
        topology = {"pair": {"clusters": {"src": spec, "dst": spec}, "links": [["src", "dst"]]}}
        self.assertEqual(list(resolve_suite(suite, topology).clusters), ["db"])
        with self.assertRaisesRegex(ValueError, "conflicting versions"):
            resolve_suite(dict(suite, versions={"src": "13", "dst": "17"}), topology)
        with self.assertRaisesRegex(ValueError, "conflicting definitions"):
            resolve_suite(dict(suite, overrides={"src": {"tls": True}}), topology)

    def test_invalid_topology(self):
        src = self.cluster("mysql_to_mysql", "src")
        for spec, error in [
            ({"clusters": {"src": "missing"}, "links": []}, "expected a cluster"),
            ({"clusters": {"src": src}, "links": [["src", "dst"]]}, "unknown role"),
            ({"clusters": {"src": src}, "links": [["src"]]}, "expected a"),
        ]:
            with self.subTest(spec=spec), self.assertRaisesRegex(ValueError, error):
                resolve_topology("pair", {"pair": spec})

    def test_legacy_deployments(self):
        deployments = {"src": {"template": "postgres", "port": 5433},
                       "dst": {"template": "postgres-tls", "port": 15434}}
        entries = [{"topology": "src", "version": "13"}, {"topology": "dst", "version": "17"}]
        topologies, runners = convert_legacy_deployments(deployments, {"old": Runner(entries)})
        with patch.dict(self.runners, runners), patch.dict(self.topologies, topologies):
            services = self.render("old")
        self.assertEqual(services["src"]["ports"], ["5433:5432"])
        self.assertEqual(services["dst"]["ports"], ["15434:5432"])
        self.assertIn("./docker/tls:/tls:ro", services["dst"]["volumes"])
