import subprocess
from unittest.mock import patch

from integration.render import compose
from tests.support import CatalogTestCase


class ComposeTests(CatalogTestCase):
    def test_mysql_57_container_limits(self):
        services = self.render("mysql_to_mysql", "mysql_5_7_to_mysql_5_7")
        for service in services.values():
            self.assertEqual(service["ulimits"]["nofile"], 65536)
            self.assertIn("--max-allowed-packet=64M", service["command"])
            self.assertIn("--character-set-server=utf8", service["command"])

    def test_tls_per_cluster(self):
        with patch.dict(self.cluster("mysql_to_mysql", "dst"), tls=True):
            services = self.render("mysql_to_mysql_check", "mysql_8_0_to_mysql_8_0_check")
        src, dst = services["mysql-src"], services["mysql-dst"]
        self.assertEqual(src["image"], "mysql:8.0.46")
        self.assertNotIn("volumes", src)
        self.assertEqual(dst["image"], "mysql:8.0")
        self.assertIn("./docker/tls:/tls:ro", dst["volumes"])
        self.assertIn("--server-id=2", dst["command"])
        self.assertEqual(dst["ports"], ["3308:3306"])

    def test_tls_toggle_with_shared_image(self):
        spec = self.cluster("redis_to_redis", "src")
        plain = compose.render_cluster("db", "7.0", spec, self.images)["db"]
        secure = compose.render_cluster("db", "7.0", dict(spec, tls=True), self.images)["db"]
        self.assertEqual(plain["image"], secure["image"])
        self.assertEqual(plain["ports"], secure["ports"])
        self.assertNotIn("--tls", plain["healthcheck"]["test"])
        self.assertIn("--tls", secure["healthcheck"]["test"])

    def test_invalid_tls_parameters(self):
        clickhouse = dict(self.cluster("mysql_to_clickhouse", "dst"), tls=True)
        with self.assertRaisesRegex(ValueError, "does not support TLS"):
            compose.render_cluster("db", "24.10", clickhouse, self.images)
        images = {"postgres": {"17": {"default": "postgres:17"}}}
        with self.assertRaisesRegex(ValueError, "no image.*tls"):
            pg = dict(self.cluster("pg_to_pg", "src"), tls=True, ports={"postgres": 15433})
            compose.render_cluster("db", "17", pg, images)
        redis = dict(self.cluster("redis_cluster_to_cluster", "src"), tls=True)
        ports = dict(redis["ports"], node4={"client": 26666, "bus": 16666})
        with self.assertRaisesRegex(ValueError, "requires three nodes"):
            compose.render_cluster("db", "7.0", dict(redis, ports=ports), self.images)
        with self.assertRaisesRegex(ValueError, "fixed credentials"):
            accounts = {"default": {"password": "test-only"}}
            compose.render_cluster("db", "7.0", dict(redis, accounts=accounts), self.images)

    def test_redis_cluster_named_ports(self):
        ports = {
            "east": {"client": 24001, "bus": 15009},
            "west": {"client": 24011, "bus": 15101},
            "north": {"client": 24007, "bus": 15002},
            "south": {"client": 24100, "bus": 15011},
        }
        spec = dict(self.cluster("redis_cluster_to_cluster", "src"), ports=ports,
                    accounts={"default": {"password": "test$pass"}})
        services = compose.render_cluster("db", "7.0", spec, self.images)
        init = services["db-init"]
        self.assertEqual(init["depends_on"], [f"db-{node}" for node in ports])
        self.assertEqual(init["environment"]["REDISCLI_AUTH"], "test$$pass")
        for node, pair in ports.items():
            client, bus = pair["client"], pair["bus"]
            service = services[f"db-{node}"]
            self.assertEqual(service["ports"], [f"{client}:6379", f"{bus}:16379"])
            self.assertEqual(service["environment"], init["environment"])
            start = service["entrypoint"][-1]
            self.assertIn(f"--cluster-announce-port {client}", start)
            self.assertIn(f"--cluster-announce-bus-port {bus}", start)
            self.assertIn('--requirepass "$$REDISCLI_AUTH"', start)
            self.assertIn(f"-p {client} ping", init["entrypoint"][-1])
            self.assertIn(f'":{client} ', init["entrypoint"][-1])

        del ports["south"]
        spec = dict(self.cluster("redis_cluster_to_cluster", "src"), tls=True, ports=ports)
        tls = compose.render_cluster("db", "6.2", spec, self.images)
        self.assertEqual(tls["db-east"]["command"], ["24001", "15009"])
        self.assertEqual(tls["db-init"]["command"], ["24001", "24011", "24007", "15101", "15002"])

    def test_mongo_shard_ports(self):
        ports = {"config": 37099, "shard": 37109, "mongos": 37188}
        spec = dict(self.cluster("mongo_sharding", "src"), ports=ports)
        services = compose.render_cluster("db", "7.0", spec, self.images)
        self.assertEqual(services["db-config"]["ports"], ["37099:37019"])
        self.assertEqual(services["db-shard"]["ports"], ["37109:37018"])
        self.assertEqual(services["db-mongos"]["ports"], ["37188:37017"])

    def test_mongo_shard_init_failures(self):
        spec = self.cluster("mongo_sharding", "dst")
        services = compose.render_cluster("db", "7.0", spec, self.images)
        # Exercise the rendered shell without starting MongoDB or waiting for an election.
        stub = """
        sleep() { :; }
        mongosh() {
            if [[ "$1" == *"$failed_host"* && "$4" == *"$failed_command"* ]]; then
                return 1
            fi
            return 0
        }
        """
        for service, host, command in [
            ("db-init", "db-shard:37018", "rs.initiate"),
            ("db-init", "db-config:37019", "isWritablePrimary"),
            ("db-init", "db-shard:37018", "isWritablePrimary"),
            ("db-add-shard-init", "db-mongos:37017", "sh.addShard"),
        ]:
            with self.subTest(host=host, command=command):
                script = services[service]["entrypoint"][-1].replace("$$", "$")
                for failed_host in (host, "none"):
                    result = subprocess.run(
                        ["bash", "-c", stub + script], check=False, text=True, capture_output=True,
                        env={"failed_host": failed_host, "failed_command": command},
                    )
                    self.assertEqual(result.returncode, int(failed_host == host), result.stderr)
                    if failed_host == host and command == "isWritablePrimary":
                        self.assertIn(f"{host} failed to elect a primary", result.stderr)

    def test_custom_accounts(self):
        password = 'p:a # "$value"'
        escaped = password.replace("$", "$$")
        admin = {"username": "tester", "password": password}
        with patch.dict(self.cluster("pg_to_pg", "src"), accounts={"admin": admin}):
            services = self.render("pg_to_pg_check", "pg_13_to_pg_13_check")
            src = services["postgres-src"]
            self.assertEqual(src["environment"]["POSTGRES_USER"], "tester")
            self.assertEqual(src["environment"]["POSTGRES_PASSWORD"], escaped)
            self.assertIn("$$POSTGRES_USER", src["healthcheck"]["test"][1])
            self.assertEqual(services["postgres-dst"]["environment"]["POSTGRES_USER"], "postgres")
        accounts = {"admin": dict(admin, username="root"), "user": admin}
        with patch.dict(self.cluster("mysql_to_mysql", "src"), accounts=accounts):
            src = self.render("mysql_to_mysql_check", "mysql_8_0_to_mysql_8_0_check")["mysql-src"]
            self.assertEqual(src["environment"]["MYSQL_ROOT_PASSWORD"], escaped)
            self.assertEqual(src["environment"]["MYSQL_USER"], "tester")
            self.assertEqual(src["environment"]["MYSQL_PASSWORD"], escaped)
            self.assertIn("-p" + escaped, src["healthcheck"]["test"])
        with patch.dict(self.cluster("minio_with_init", "server"), accounts={"admin": admin}):
            services = self.render("minio")
            self.assertEqual(services["minio"]["environment"], services["minio-init"]["environment"])
            self.assertIn("$$MINIO_ROOT_PASSWORD", services["minio-init"]["entrypoint"][-1])

    def test_invalid_cluster_parameters(self):
        for params, error in [
            ({"ports": {"postgres": True}}, "invalid port"),
            ({"ports": {"postgres": 65536}}, "invalid port"),
            ({"ports": {"postgres": 5434}}, "port 5434 shared"),
            ({"ports": {"postgres": 5433, "extra": 7777}}, "published ports"),
            ({"port": 5555}, "cannot mix"),
            ({"accounts": {"admin": {"username": "tester", "password": 123}}}, "password string"),
            ({"accounts": {"unknown": {"password": "secret"}}}, "expected accounts"),
        ]:
            with (
                self.subTest(error=error),
                patch.dict(self.cluster("pg_to_pg", "src"), params),
                self.assertRaisesRegex(ValueError, error),
            ):
                self.render("pg_to_pg_check", "pg_13_to_pg_13_check")
        redis = self.cluster("redis_cluster_to_cluster", "src")
        ports = dict(redis["ports"], node2={"client": 26000})
        with patch.dict(redis, ports=ports), self.assertRaisesRegex(ValueError, "client and bus"):
            self.render("redis_to_redis_check_tls", "redis_7_0_cluster_to_redis_7_0_cluster_check")
