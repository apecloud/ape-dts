import os
import tempfile
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from integration.config.topology import resolve_suite
from integration.render.task_config import (
    read_task,
    render_task,
    task_catalog,
    task_environment,
    write_tasks,
)
from tests.support import CatalogTestCase


class TaskConfigTest(CatalogTestCase):
    def bind(self, task, name, overrides=None):
        versions = {role: "8.0" for role in self.topologies[name]["clusters"]}
        item = {"topology": name, "versions": versions, "overrides": overrides or {}}
        return render_task(task, name, resolve_suite(item, self.topologies))

    def test_env_then_item_overrides_and_fallback(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"SRC_URL": "postgres://old/db?q=1#x"}, clear=True):
            root = Path(tmp)
            (root / ".env").write_text("SRC_URL=postgres://host/base\nLABEL=base\n")
            (root / ".env.local").write_text("SRC_URL=postgres://host/local\nLABEL=local\n")
            (root / "task_config.ini").write_text(
                "[test]\ntopo=pg_to_pg\n"
                "[extractor]\ndb_type=pg\nurl={SRC_URL}\n"
                "[sinker]\ndb_type=pg\nurl={UNSET_TEST_URL}\nusername={UNSET_USER}\npassword={UNSET_PASS}\n"
                "[runtime]\nlabel={LABEL}\n"
            )
            (_, task), = task_catalog(root, self.topologies)
            cfg = self.bind(task, "pg_to_pg", {
                "src": {"ports": {"postgres": 25432}, "accounts": {"admin": {"username": "a", "password": "b@/"}}},
                "dst": {"accounts": {"admin": {"username": "writer", "password": "w%#;"}}},
            })
            self.assertEqual(cfg["extractor"]["url"], "postgres://a:b%40%2F@127.0.0.1:25432/db?q=1#x")
            self.assertEqual(cfg["sinker"]["url"], "postgres://127.0.0.1:5434/postgres")
            self.assertEqual(cfg["sinker"]["username"], "writer")
            self.assertEqual(cfg["sinker"]["password"], "w%#;")
            self.assertEqual(cfg["runtime"]["label"], "local")
            self.assertEqual(task["extractor"]["url"], "postgres://old/db?q=1#x")

    def test_dotenv_first_assignment_wins_like_rust(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"HOST": "process"}, clear=True):
            root = Path(tmp)
            (root / ".env").write_text(
                "HOST=base\nUSER_NAME=root\nUSER_NAME=\nPASSWORD=secret\nPASSWORD=\n"
                "SHARD_USER=\nSHARD_USER=ignored\nURL=${HOST}/${USER_NAME}\n"
            )
            (root / ".env.local").write_text("HOST=local\nPASSWORD=local\nPASSWORD=\n")
            env = task_environment(root)
            self.assertEqual(env["URL"], "process/root")
            self.assertEqual(env["PASSWORD"], "local")
            self.assertEqual(env["SHARD_USER"], "")

    def test_explicit_and_inferred_links(self):
        task = {"extractor": {"db_type": "mysql", "url": None},
                "checker": {"db_type": "mysql", "url": None}}
        self.assertIsNone(self.bind(task, "mysql_star"))
        task["test"] = {"topo": "mysql_star"}
        with self.assertRaisesRegex(ValueError, "multiple matching links"):
            self.bind(task, "mysql_star")
        task["test"]["src"] = "node3"
        self.assertIsNone(self.bind(task, "mysql_to_mysql"))
        cfg = self.bind(task, "mysql_star")
        self.assertNotIn("test", cfg)
        self.assertEqual(urlsplit(cfg["extractor"]["url"]).port, 3309)
        self.assertEqual(urlsplit(cfg["checker"]["url"]).port, 3307)
        task["data_marker"] = {"src_node": "node1", "dst_node": "node2"}
        task["test"] = {"src": "node2", "dst": "node1"}
        cfg = self.bind(task, "mysql_star")
        self.assertEqual(urlsplit(cfg["extractor"]["url"]).port, 3308)
        self.assertEqual(urlsplit(cfg["checker"]["url"]).port, 3307)

    def test_redis_cluster_flags(self):
        pairs = {
            ("", ""): "redis_to_redis",
            ("true", "false"): "redis_cluster_to_standalone",
            ("false", "true"): "redis_standalone_to_cluster",
            ("true", "true"): "redis_cluster_to_cluster",
        }
        for (src, dst), expected in pairs.items():
            with self.subTest(src=src, dst=dst):
                task = {"extractor": {"db_type": "redis", "is_cluster": src},
                        "sinker": {"db_type": "redis", "is_cluster": dst},
                        "checker": {}}
                matches = [name for name in pairs.values() if self.bind(task, name) is not None]
                self.assertEqual(matches, [expected])

        task = {"extractor": {"db_type": "redis"}, "checker": {"db_type": "redis", "is_cluster": "true"}}
        self.assertIsNotNone(self.bind(task, "redis_standalone_to_cluster"))
        task["test"] = {"topo": "redis_cluster_to_cluster"}
        self.assertIsNotNone(self.bind(task, "redis_cluster_to_cluster"))
        task["extractor"]["is_cluster"] = "false"
        self.assertIsNone(self.bind(task, "redis_cluster_to_cluster"))
        task["extractor"]["is_cluster"] = "invalid"
        with self.assertRaisesRegex(ValueError, "is_cluster"):
            self.bind(task, "redis_cluster_to_cluster")

    def test_cycle_requires_unique_graph(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for src, dst in [("node1", "node2"), ("node2", "node1")]:
                (root / src).mkdir()
                (root / src / "task_config.ini").write_text(
                    "[extractor]\ndb_type=mysql\n[sinker]\ndb_type=mysql\n"
                    f"[data_marker]\nsrc_node={src}\ndst_node={dst}\n"
                )
            pair = self.topologies["mysql_two_way"]
            with self.assertRaisesRegex(ValueError, r"specify \[test\] topo"):
                task_catalog(root, {"a": pair, "b": pair})
            tasks = task_catalog(root, {"custom": pair}, builtins=self.topologies)
            self.assertEqual([task["test"]["topo"] for _, task in tasks], ["custom", "custom"])

    def test_special_topologies_require_binding(self):
        for db, specialized, plain in [
            ("mongo", "mongo_sharding", "mongo_to_mongo"),
            ("mongo", "mongo_sharding_to_standalone", "mongo_to_mongo"),
            ("redis", "redis_graph", "redis_to_redis"),
            ("mysql", "mysql_to_kafka_to_mysql", "mysql_to_mysql"),
            ("mysql", "mysql_with_meta", "mysql_to_mysql"),
        ]:
            with self.subTest(topology=specialized):
                task = {"extractor": {"db_type": db}, "sinker": {"db_type": db}}
                self.assertIsNone(self.bind(task, specialized))
                task["test"] = {"topo": specialized}
                self.assertIsNone(self.bind(task, plain))
                self.assertNotIn("test", self.bind(task, specialized))

    def test_mongo_resumer_uses_destination(self):
        task = {"extractor": {"db_type": "mongo", "url": None},
                "sinker": {"db_type": "mongo", "url": None},
                "resumer": {"db_type": "mongo", "url": None, "username": None, "password": None}}
        cfg = self.bind(task, "mongo_to_mongo", {
            "dst": {"ports": {"mongo": 30123}, "accounts": {"admin": {"username": "writer", "password": "p"}}}
        })
        self.assertEqual(cfg["resumer"]["url"], "mongodb://127.0.0.1:30123/?directConnection=true")
        self.assertEqual(cfg["resumer"]["username"], "writer")
        self.assertEqual(cfg["resumer"]["password"], "p")
        self.assertEqual(urlsplit(cfg["sinker"]["url"]).port, 30123)

    def test_invalid_bindings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "task_config.ini"
            for binding in ("suite=x", "topo=unknown", "src=typo", "topo=pg_to_pg",
                            "topo=mysql_star\nsrc=node2\ndst=node3"):
                with self.subTest(binding=binding), self.assertRaisesRegex(ValueError, r"task_config.ini: .*\[test\]"):
                    path.write_text("[extractor]\ndb_type=mysql\n[sinker]\ndb_type=mysql\n[test]\n" + binding)
                    task_catalog(path.parent, self.topologies)

    def test_private_files_and_regeneration(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = Path("case/struct_task_config.ini")
            cfg = {"extractor": {"url": "rediss://localhost:9999#insecure", "password": "a%;b"}}
            write_tasks(root, {path: cfg})
            self.assertEqual(read_task(root / path, {}), cfg)
            self.assertEqual((root / path).stat().st_mode & 0o777, 0o600)
            write_tasks(root, {})
            self.assertFalse((root / path).exists())
