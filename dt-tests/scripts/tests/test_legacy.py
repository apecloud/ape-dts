import json
import re
import subprocess

import yaml

from integration import compose, paths
from integration.config import convert_legacy_deployments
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


def mongo_init_commands(script):
    # Compare the same endpoints and replica set definitions across different error handling.
    return re.findall(r'mongodb://[^"]+|(?:rs\.initiate|sh\.addShard|db\.adminCommand)\([^)]*\)',
                      " ".join(script.split()))


def legacy_suite(item):
    """Map each versioned fixture to the shell script independently of CI grouping."""
    name = item["name"]
    if name.startswith("mock_test_"):
        return name.split("_to_")[0] + ("_3_4" if name.startswith("mock_test_pg") else "")
    engine = name.split("_")[0]
    if name.endswith(("_tls", "_tls_cdc")):
        return f"{engine}_to_{engine}_tls" if engine in ("redis", "mongo") else "tls"
    for suffix in ("check", "precheck", "case_sensitive", "graph", "rebloom", "rejson", "lua"):
        if name.removesuffix("_with_meta").endswith("_" + suffix):
            return f"{engine}_to_{engine}_{suffix}"
    if engine == "redis":
        versions = set(item["versions"].values())
        suffix = versions.pop().replace(".", "_") if len(versions) == 1 else "cross_version"
        return "redis_to_redis_" + suffix
    if item.get("topology", "").startswith(("mysql_to_", "pg_to_")):
        return item["topology"]
    return "no_services" if name == "no_services" else f"{engine}_to_{engine}"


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
        suite_items = {}
        for items in self.suite_lists.values():
            for item in items:
                if "cases" in item:
                    suite_items.setdefault(legacy_suite(item), []).append(item)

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
        # Runners now select the services previously gated by Compose profiles.
        for spec in legacy.values():
            spec.pop("profiles", None)
            # Require TCP so the socket-only MySQL init server cannot pass the probe.
            probe = spec.get("healthcheck", {}).get("test", [])
            if probe[:3] == ["CMD", "mysqladmin", "ping"]:
                probe[probe.index("-h") + 1] = "127.0.0.1"
            elif probe == ["CMD-SHELL", "mysql -uroot -p123456 -e 'SELECT 1'"]:
                probe[1] = "mysql -h 127.0.0.1 -uroot -p123456 -e 'SELECT 1'"
        seen = set()
        for runner, items in self.suite_lists.items():
            for item in items:
                services = compose.render_suite(item, self.topologies, self.images)
                for name, spec in services.items():
                    old = legacy_name(item, name)
                    with self.subTest(runner=runner, item=item["name"], service=name):
                        expected = json.dumps(legacy[old])
                        for new, previous in LEGACY_NAMES.get(item["name"], {}).items():
                            expected = expected.replace(previous, new)
                        expected = json.loads(expected)
                        # These suites publish distinct ports for concurrent runs.
                        if item["name"] == "mysql_8_0_to_kafka_3_9_to_mysql_8_0" and name == "mysql-src":
                            expected["ports"] = ["3313:3306"]
                        if item["name"] == "pg_13_to_pg_13_lua":
                            expected["ports"] = ["5443:5432" if name == "postgres-src" else "5444:5432"]
                        if old.startswith("mongo-sharding-") and old.endswith("-init"):
                            for service in (expected, spec):
                                entrypoint = service["entrypoint"]
                                entrypoint[-1] = mongo_init_commands(entrypoint[-1])
                        self.assertEqual(expected, spec)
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
        runners = {"old": [{"topology": "postgres-src", "version": "13"}], "empty": []}
        topologies, converted = convert_legacy_deployments(flat, runners)
        self.assertEqual(compose.render_suite(converted["empty"][0], topologies, self.images), {})
        services = compose.render_suite(converted["old"][0], topologies, self.images)
        self.assertEqual(services["postgres-src"], self.render("pg_to_pg_check")["postgres-src"])

    def test_legacy_cluster_runner(self):
        old = [
            {"topology": "postgres-src", "version": "13"},
            {"topology": "postgres-dst", "version": "17"},
        ]
        new = [{"topology": "pg_to_pg", "versions": {"src": "13", "dst": "17"}}]
        clusters = {spec["name"]: spec for spec in self.topologies["pg_to_pg"]["clusters"].values()}
        topologies, runners = convert_legacy_deployments(clusters, {"old": old})
        self.assertEqual(
            compose.render_suite(runners["old"][0], topologies, self.images),
            compose.render_suite(new[0], self.topologies, self.images),
        )
