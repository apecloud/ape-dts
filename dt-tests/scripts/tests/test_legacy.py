import json
import subprocess
from unittest.mock import patch

import yaml

from integration import compose, paths
from integration.config import load_catalog
from tests.support import CatalogTestCase

# Old Compose service prefixes, used solely for comparing the original fixtures.
LEGACY_NAMES = {
    "mysql_8_0_to_doris_2_1_0": {"doris": "doris-2-1-0"},
    "pg_13_to_doris_2_1_0": {"doris": "doris-2-1-0"},
    "mock_test_mysql_5_7_to_mysql_5_7": {"mysql-src": "mysql-src-5-7", "mysql-dst": "mysql-dst-5-7"},
    "mysql_5_7_to_mysql_5_7_with_meta": {
        "mysql-src": "mysql-src-5-7",
        "mysql-dst": "mysql-dst-5-7",
        "mysql-meta": "mysql-meta-5-7",
    },
    "mock_test_mysql_8_0_to_mysql_8_0": {"mysql-src": "mysql-src-8-0", "mysql-dst": "mysql-dst-8-0"},
    "mysql_8_0_to_mysql_8_0_struct": {"mysql-src": "mysql-src-8-0", "mysql-dst": "mysql-dst-8-0"},
    "mysql_8_0_to_mysql_8_0_case_sensitive": {"mysql-src": "mysql-src-8-0", "mysql-dst": "mysql-dst-8-0"},
    "mysql_8_0_to_mysql_8_0_tls": {"mysql-src": "mysql-tls-src", "mysql-dst": "mysql-tls-dst"},
    "mysql_8_0_to_mysql_8_0_tls_cdc": {"mysql-src": "mysql-tls-cdc-src", "mysql-dst": "mysql-tls-cdc-dst"},
    "mock_test_pg_13_to_pg_13": {"postgres-src": "postgres-src-13-3-4", "postgres-dst": "postgres-dst-13-3-4"},
    "mock_test_pg_17_to_pg_17": {"postgres-src": "postgres-src-17-3-4", "postgres-dst": "postgres-dst-17-3-4"},
    "pg_17_to_pg_17_tls": {"postgres-src": "postgres-tls-src", "postgres-dst": "postgres-tls-dst"},
    "mssql_2022_to_mssql_2022_tls": {"mssql-src": "mssql-tls-src", "mssql-dst": "mssql-tls-dst"},
    "mongo_6_0_to_mongo_6_0_tls": {"mongo-src": "mongo-tls-src", "mongo-dst": "mongo-tls-dst"},
    "mongo_7_0_sharding_to_mongo_7_0_sharding_tls": {
        "mongo-sharding-src": "mongo-tls-sharding-src",
        "mongo-sharding-dst": "mongo-tls-sharding-dst",
    },
    "redis_2_8_to_redis_2_8": {"redis-src": "redis-src-2-8", "redis-dst": "redis-dst-2-8"},
    "redis_4_0_to_redis_4_0": {"redis-src": "redis-src-4-0", "redis-dst": "redis-dst-4-0"},
    "redis_5_0_to_redis_5_0": {"redis-src": "redis-src-5-0", "redis-dst": "redis-dst-5-0"},
    "redis_6_0_to_redis_6_0": {"redis-src": "redis-src-6-0", "redis-dst": "redis-dst-6-0"},
    "redis_6_2_to_redis_6_2": {"redis-src": "redis-src-6-2", "redis-dst": "redis-dst-6-2"},
    "redis_8_0_to_redis_8_0": {"redis-src": "redis-src-8-0", "redis-dst": "redis-dst-8-0"},
    "redis_8_0_to_redis_8_0_precheck": {"redis-src": "redis-src-8-0", "redis-dst": "redis-dst-8-0"},
    "redis_4_0_to_redis_7_0": {"redis-src": "redis-src-4-0"},
    "redis_5_0_to_redis_7_0": {"redis-src": "redis-src-5-0"},
    "redis_6_0_to_redis_7_0": {"redis-src": "redis-src-6-0"},
    "redis_6_2_to_redis_7_0": {"redis-src": "redis-src-6-2"},
    "redis_6_2_cluster_to_redis_6_2_cluster_tls": {
        "redis-source-cluster": "redis-tls-source-cluster",
        "redis-target-cluster": "redis-tls-target-cluster",
    },
    "redis_7_0_to_redis_7_0_tls": {"redis-src": "redis-tls-source-7-0", "redis-dst": "redis-tls-target-7-0"},
    "redis_7_0_cluster_to_redis_7_0_tls": {
        "redis-source-cluster": "redis-tls-source-cluster-7-0",
        "redis-dst": "redis-tls-target-7-0",
    },
    "redis_8_0_to_redis_8_0_tls": {"redis-src": "redis-tls-source-8-0", "redis-dst": "redis-tls-target-8-0"},
    "mysql_8_0_to_starrocks_3_2_11": {"starrocks": "starrocks-3-2-11"},
    "mysql_8_0_to_starrocks_2_5_4": {"starrocks": "starrocks-2-5-4"},
    "pg_13_to_starrocks_3_2_11": {"starrocks": "starrocks-3-2-11"},
}


def legacy_name(item, name):
    for prefix, old in LEGACY_NAMES.get(item["name"], {}).items():
        if name == prefix or name.startswith(prefix + "-"):
            return old + name[len(prefix):]
    return name


class LegacyTests(CatalogTestCase):
    def test_shell_suite_service_lists(self):
        output = subprocess.check_output(
            [paths.SCRIPTS / "run-integration-tests.sh", "--list-suites"], text=True
        )
        lines = output.splitlines()
        suites = {
            lines[i - 1]: line.partition(":")[2].split()
            for i, line in enumerate(lines)
            if line.startswith("  services:")
        }
        self.assertTrue(suites)
        suite_items = dict(self.batch_config)
        # MySQL 5.7 with a metadata server is only a Compose fixture.
        suite_items["mysql_to_mysql"] = [
            item for item in self.batch_config["mysql_to_mysql"]
            if item["name"] != "mysql_5_7_to_mysql_5_7_with_meta"
        ]
        # The shell runner still has one suite per version for these batches.
        for batch, suffix in [("mock_test_mysql", ""), ("mock_test_pg", "_3_4"), ("redis_to_redis", "")]:
            for item in suite_items.pop(batch):
                versions = set(item["versions"].values())
                self.assertEqual(len(versions), 1, item["name"])
                version = versions.pop().replace(".", "_")
                suite_items.setdefault(f"{batch}_{version}{suffix}", []).append(item)

        for suite, names in suites.items():
            with self.subTest(suite=suite):
                actual = {
                    legacy_name(item, name)
                    for item in suite_items[suite]
                    for name in compose.render_suite(item, self.topologies, self.images)
                }
                self.assertEqual(actual, set(names))
                for item in suite_items[suite]:
                    self.assertTrue(item["cases"])

    def test_all_legacy_services(self):
        path = paths.DT_TESTS / "docker-compose.integration.yml"
        legacy = yaml.safe_load(path.read_text())["services"]
        # Batches now select the services previously gated by Compose profiles.
        for spec in legacy.values():
            spec.pop("profiles", None)
        seen = set()
        for batch, items in self.batch_config.items():
            for item in items:
                services = compose.render_suite(item, self.topologies, self.images)
                for name, spec in services.items():
                    old = legacy_name(item, name)
                    with self.subTest(batch=batch, item=item["name"], service=name):
                        expected = json.dumps(legacy[old])
                        for new, previous in LEGACY_NAMES.get(item["name"], {}).items():
                            expected = expected.replace(previous, new)
                        self.assertEqual(json.loads(expected), spec)
                    seen.add(old)
        self.assertEqual(seen, legacy.keys())

    def test_legacy_tls_catalog(self):
        old = {"template": "postgres-tls", "port": 15433}
        images = {"postgres-tls": {"17": "postgres:17"}}
        current = dict(self.cluster("pg_to_pg", "src"), tls=True, ports={"postgres": 15433})
        self.assertEqual(current["template"], "postgres")
        self.assertTrue(current["tls"])
        expected = compose.render_cluster("db", "17", current, self.images)
        self.assertEqual(compose.render_cluster("db", "17", old, images), expected)
        self.assertEqual(compose.render_cluster("db", "17", old, self.images), expected)
        with self.assertRaisesRegex(ValueError, "conflicts"):
            compose.render_cluster("db", "17", dict(old, tls=False), self.images)

    def test_flat_topology_catalog(self):
        flat = {"postgres-src": {"template": "postgres", "port": 5433}}
        batches = {"old": [{"topology": "postgres-src", "version": "13"}], "empty": []}
        with patch("integration.config.load_mapping", return_value=flat):
            topologies, converted = load_catalog("legacy.yaml", batches)
        self.assertEqual(compose.render_suite(converted["empty"][0], topologies, self.images), {})
        services = compose.render_suite(converted["old"][0], topologies, self.images)
        self.assertEqual(services["postgres-src"], self.render("pg_to_pg_check")["postgres-src"])

    def test_legacy_cluster_batch(self):
        old = [
            {"topology": "postgres-src", "version": "13"},
            {"topology": "postgres-dst", "version": "17"},
        ]
        new = [{"topology": "pg_to_pg", "versions": {"src": "13", "dst": "17"}}]
        clusters = {spec["name"]: spec for spec in self.topologies["pg_to_pg"]["clusters"].values()}
        with patch("integration.config.load_mapping", return_value=clusters):
            topologies, batches = load_catalog("legacy.yaml", {"old": old})
        self.assertEqual(
            compose.render_suite(batches["old"][0], topologies, self.images),
            compose.render_suite(new[0], self.topologies, self.images),
        )
