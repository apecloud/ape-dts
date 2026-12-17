import configparser
import re
from unittest.mock import patch

import yaml

from integration import compose, paths, suites
from integration.config import UniqueLoader, load_mapping
from integration.topology import resolve_suite, resolve_topology
from tests.support import CatalogTestCase


class TopologyTests(CatalogTestCase):
    def test_builtin_batches_use_complete_topologies(self):
        names = {
            item["topology"]
            for batch in self.batch_config.values()
            for item in batch
            if "topology" in item
        }
        self.assertEqual(names, self.topologies.keys())
        for batch, items in self.batch_config.items():
            if batch == "no_services":
                self.assertEqual(self.render(batch), {})
                continue
            for item in items:
                self.assertEqual(item.keys() - {"cases", "overrides", "enabled", "ci"}, {"name", "topology", "versions"})

    def test_builtin_item_names_include_versions(self):
        for batch, items in self.batch_config.items():
            self.assertNotRegex(batch, r"_\d")
            for item in items:
                versions = item.get("versions", {})
                if "src" not in versions and "node1" not in versions:
                    continue
                with self.subTest(batch=batch, item=item["name"]):
                    roles = ("src", "kafka", "dst") if "src" in versions else ("node1", "node2")
                    expected = [versions[role].replace(".", "_") for role in roles if role in versions]
                    endpoints = item["name"].split("_to_")
                    self.assertEqual(len(endpoints), len(expected))
                    for endpoint, version in zip(endpoints, expected):
                        self.assertEqual(re.findall(r"\d+(?:_\d+)*", endpoint), [version])

    def test_invalid_cases(self):
        for cases in ["test(foo)", [], [None], [" "]]:
            item = {"topology": "pg_to_pg", "versions": {"src": "13", "dst": "13"}, "cases": cases}
            with self.subTest(cases=cases), patch.dict(self.batch_config, bad=[item]):
                with self.assertRaisesRegex(ValueError, "cases must be"):
                    self.render("bad")

    def test_independent_versions(self):
        items = [
            {"name": "upgrade", "topology": "pg_to_pg", "versions": {"src": "13", "dst": "17"}},
            {"name": "same", "topology": "pg_to_pg", "versions": {"src": "13", "dst": "13"}},
        ]
        with patch.dict(self.batch_config, matrix=items):
            upgrade = self.render("matrix", "upgrade")
            same = self.render("matrix", "same")
        self.assertEqual(upgrade["postgres-src"]["image"], "postgis/postgis:13-3.4")
        self.assertEqual(upgrade["postgres-dst"]["image"], "postgis/postgis:17-3.4")
        self.assertEqual(same["postgres-dst"]["image"], "postgis/postgis:13-3.4")
        self.assertEqual(same["postgres-dst"]["ports"], upgrade["postgres-dst"]["ports"])

    def test_nested_overrides_are_local(self):
        base = self.cluster("redis_cluster_to_cluster", "src")
        changes = {"ports": {"node1": {"client": 29100}}, "accounts": {"default": {"password": "new"}}}
        item = {"topology": "redis_cluster_to_cluster", "versions": {"src": "7.0", "dst": "7.0"},
                "overrides": {"src": changes}}
        services = compose.render_suite(item, self.topologies, self.images)
        node = services["redis-source-cluster-node1"]
        self.assertEqual(node["ports"], ["29100:6379", "16361:16379"])
        self.assertEqual(node["environment"]["REDISCLI_AUTH"], "new")
        self.assertEqual(base["ports"]["node1"]["client"], 26361)
        self.assertNotIn("accounts", base)
        self.assertNotIn("REDISCLI_AUTH", services["redis-target-cluster-node1"]["environment"])
        pg = self.cluster("pg_to_pg", "src")
        with patch.dict(pg, accounts={"admin": {"username": "tester", "password": "old"}}):
            item = {"topology": "pg_to_pg", "versions": {"src": "17", "dst": "17"},
                    "overrides": {"src": {"accounts": {"admin": {"password": "new"}}}}}
            src = compose.render_suite(item, self.topologies, self.images)["postgres-src"]
            self.assertEqual(src["environment"]["POSTGRES_USER"], "tester")
            self.assertEqual(src["environment"]["POSTGRES_PASSWORD"], "new")
            self.assertEqual(pg["accounts"]["admin"]["password"], "old")

    def test_invalid_overrides_and_names(self):
        item = {"name": "pg", "topology": "pg_to_pg", "versions": {"src": "13", "dst": "17"}}
        with self.assertRaisesRegex(ValueError, "duplicate suite name"):
            suites.select_suites(["batch"], {"batch": [item, item]})
        for key in ["name", "template", "engine", "version", "image"]:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "cannot override"):
                compose.render_suite(dict(item, overrides={"src": {key: "bad"}}), self.topologies, self.images)
        for changes, error in [
            ({"unknown": {}}, "overrides must be keyed"),
            ({"src": 42}, "expected a mapping"),
            ({"src": {"tls": "false"}}, "boolean"),
            ({"src": {"ports": {"postgres": 5434}}}, "port 5434 shared"),
        ]:
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, error):
                compose.render_suite(dict(item, overrides=changes), self.topologies, self.images)

    def test_cycle_topologies_match_dts_tasks(self):
        cases = {"two_way": "basic", "star": "star", "mesh": "net"}
        for engine, suite, directory in [
            ("pg", "pg_to_pg", "pg_to_pg/cdc"),
            ("mysql", "mysql_to_mysql", "mysql_to_mysql/cdc"),
            ("redis", "redis_to_redis", "redis_to_redis/cdc/7_0"),
        ]:
            for shape, case in cases.items():
                name = f"{engine}_{shape}"
                with self.subTest(topology=name):
                    self.assertIn(name, [item["topology"] for item in self.batch_config[suite]])
                    roles, links = resolve_topology(name, self.topologies)
                    path = paths.FIXTURES / directory / f"cycle_{case}_test"
                    tasks = []
                    for config in path.glob("*/task_config.ini"):
                        ini = configparser.ConfigParser(interpolation=None, strict=False)
                        ini.read(config)
                        marker = ini["data_marker"]
                        tasks.append([marker["src_node"], marker["dst_node"]])
                    self.assertTrue(tasks)
                    self.assertCountEqual(links, tasks)
                    self.assertEqual(set(roles), {node for task in tasks for node in task})

    def test_shared_clusters_and_roles(self):
        self.assertEqual(list(self.render("redis_to_redis_rebloom")), ["redis-rebloom"])
        self.assertEqual(len(self.render("mongo_to_mongo", "mongo_7_0_sharding_to_mongo_7_0_sharding")), 10)
        self.assertEqual(len(self.render("redis_to_redis_check", "redis_7_0_cluster_to_redis_7_0_cluster_check")), 8)
        item = self.batch_config["redis_to_redis_rebloom"][0]
        with patch.dict(item["versions"], dst="2.6.4"):
            with self.assertRaisesRegex(ValueError, "conflicting versions"):
                self.render("redis_to_redis_rebloom")
        with patch.dict(item, overrides={"src": {"ports": {"client": 7000}}}):
            with self.assertRaisesRegex(ValueError, "conflicting definitions"):
                self.render("redis_to_redis_rebloom")

    def test_builtin_configs_use_no_yaml_references(self):
        for filename in ("topologies.yaml", "test_suites.yaml", "images.yaml"):
            with self.subTest(filename=filename):
                tokens = yaml.scan((paths.SCRIPTS / filename).read_text(encoding="utf-8"))
                for token in tokens:
                    self.assertNotIsInstance(token, (yaml.tokens.AnchorToken, yaml.tokens.AliasToken))

    def test_independent_topology_clusters(self):
        raw = load_mapping(paths.SCRIPTS / "topologies.yaml")
        src = raw["pg_to_pg"]["clusters"]["src"]
        self.assertEqual(src["name"], "postgres-src")
        self.assertEqual(src["template"], "postgres")

        src["ports"]["postgres"] = 6433
        star = next(i for i in self.batch_config["pg_to_pg"] if i["topology"] == "pg_star")
        services = compose.render_suite(star, raw, self.images)
        self.assertEqual(list(services), ["postgres-src", "postgres-dst", "postgres-node3"])
        self.assertEqual(services["postgres-src"]["ports"], ["5433:5432"])

    def test_invalid_inline_cluster(self):
        src = {"name": "db", "template": "postgres", "ports": {"postgres": 5433}}
        for dst, error in [
            ("db", "expected a cluster definition"),
            ({"template": "postgres"}, "missing cluster name"),
            ({"name": "other"}, "missing template"),
            (dict(src, ports={"postgres": 5434}), "conflicting definitions"),
            (dict(src, tls=True), "conflicting definitions"),
            (dict(src, accounts={"admin": {"username": "tester", "password": "secret"}}),
             "conflicting definitions"),
        ]:
            data = {"pair": {"clusters": {"src": src, "dst": dst}, "links": [["src", "dst"]]}}
            with self.subTest(error=error):
                with self.assertRaisesRegex(ValueError, error) as caught:
                    resolve_suite({"topology": "pair", "versions": {"src": "13", "dst": "13"}}, data)
                self.assertNotIn("secret", str(caught.exception))

    def test_invalid_topology(self):
        src = self.cluster("mysql_to_mysql", "src")
        for spec, error in [
            ({"clusters": {"src": "missing"}, "links": []}, "expected a cluster"),
            ({"clusters": {"src": src}, "links": [["src", "dst"]]}, "unknown role"),
            ({"clusters": {"src": src}, "links": [["src"]]}, "expected a"),
        ]:
            with self.subTest(spec=spec), patch.dict(self.topologies, mysql_to_mysql=spec):
                with self.assertRaisesRegex(ValueError, error):
                    self.render("mysql_to_mysql_check")
        for versions in [{"src": "13"}, {"src": "13", "dst": "17", "extra": "13"}]:
            item = {"topology": "pg_to_pg", "versions": versions}
            with self.subTest(versions=versions), patch.dict(self.batch_config, bad=[item]):
                with self.assertRaisesRegex(ValueError, "specify versions"):
                    self.render("bad")

    def test_topology_requires_explicit_versions(self):
        with patch.dict(self.batch_config, bad=[{"topology": "pg_to_pg", "version": "13"}]):
            with self.assertRaisesRegex(ValueError, "requires versions"):
                self.render("bad")

    def test_invalid_configuration(self):
        for item, error in [
            ({"topology": "redis_to_redis", "versions": {"src": 8.0, "dst": "7.0"}}, "quote"),
            ({"topology": "redis_to_redis", "versions": {"src": "1.0", "dst": "7.0"}}, "no image"),
            ({"topology": "unknown", "versions": {}}, "unknown topology"),

        ]:
            with self.subTest(item=item), patch.dict(self.batch_config, bad=[item]):
                with self.assertRaisesRegex(ValueError, error):
                    self.render("bad")

        with patch.dict(self.cluster("minio_with_init", "init"), server="missing"):
            with self.assertRaisesRegex(ValueError, "missing dependency"):
                self.render("minio")

        with patch.dict(self.cluster("redis_cluster_to_cluster", "src"), clear=True,
                        name="redis-source-cluster", template="redis-cluster", engine="redis", port=26361):
            with self.assertRaisesRegex(ValueError, "bus_port"):
                self.render("redis_to_redis_check", "redis_7_0_cluster_to_redis_7_0_cluster_check")
        with self.assertRaisesRegex(ValueError, "duplicate YAML key"):
            yaml.load("db: []\ndb: []", Loader=UniqueLoader)
