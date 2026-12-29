import json
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from integration import paths
from integration.config.suites import select_suites
from integration.execution.scheduler import host_ports
from integration.render.environment import Renderer
from integration.render.task_config import task_catalog
from tests.support import WorkspaceTestCase, run_cli


class WorkflowTests(WorkspaceTestCase):
    def test_matrix_matches_discovery(self):
        matrix = json.loads(run_cli("ci-matrix"))["include"]
        self.assertEqual([job["runner"] for job in matrix], json.loads(run_cli("list-runners", "--json")))
        self.assertEqual([job["runner"] for job in matrix if job["classic_docker_image_store"]],
                         ["redis_to_redis_2_8"])

    def test_matrix_only_exposes_enabled_runners(self):
        suite = {"name": "first", "cases": ["test(=foo)"]}
        args = self.configure({
            "custom": {"ci": {"classic_docker_image_store": True},
                       "suites": [suite, dict(suite, name="other"), dict(suite, name="disabled", enabled=False)]},
            "environment": {"suites": [{"topology": "no_tests"}]},
            "disabled": {"suites": [dict(suite, enabled=False)]},
        })
        self.assertEqual(json.loads(run_cli("ci-matrix", *args)), {
            "include": [{"runner": "custom", "classic_docker_image_store": True}],
        })
        self.assertEqual(json.loads(run_cli("list-suites", "custom", "--json", *args)), ["first", "other"])

    def test_invalid_ci_settings(self):
        suite = {"cases": ["test(=foo)"]}
        for spec in [{"suites": [suite], "ci": {"classic_docker_image_store": "false"}},
                     {"suites": [dict(suite, ci={})]}]:
            with self.subTest(spec=spec), self.assertRaisesRegex(ValueError, "ci"):
                run_cli("ci-matrix", *self.configure({"custom": spec}))

    def test_shipped_environments(self):
        tasks = task_catalog(paths.FIXTURES, self.topologies)
        renderer = Renderer(self.topologies, self.images, tasks)
        entries = select_suites(self.runners, self.runners)
        self.assertEqual({e.config["topology"] for e in entries if "topology" in e.config}, self.topologies.keys())
        covered = {}
        for entry in entries:
            with self.subTest(suite=entry.name):
                parallel = self.runners[entry.runner].concurrency > 1
                path = paths.compose_path("demo", entry.runner, entry.name)
                env = renderer.render(entry.config, path, parallel=parallel)
                services = env.document["services"].values()
                published = {int(port.split(":")[0]) for spec in services for port in spec.get("ports", [])}
                self.assertEqual(published, host_ports(entry, self.topologies))
                if parallel:
                    self.assertFalse(any("container_name" in spec for spec in services))
                topology = entry.config.get("topology")
                if topology and topology.endswith(("_two_way", "_star", "_mesh")):
                    self.assertEqual(len(env.tasks), len(self.topologies[topology]["links"]))
                tls = entry.name.endswith(("_tls", "_tls_cdc"))
                if tls:
                    self.assertTrue(env.tasks)
                for relative, task in env.tasks.items():
                    self.assertNotIn("test", task)
                    self.assertEqual(covered.setdefault(relative, topology), topology, relative)
                    self.assertEqual(relative.parts[0] == "tls", tls, relative)
                    self.check_task_ports(task, published, relative)
        self.assertEqual(set(covered), {path for path, _ in tasks})
        self.assertEqual(covered[Path("mongo_to_mongo/struct/shardkey_id_test/task_config.ini")], "mongo_sharding")

    def check_task_ports(self, task, published, relative):
        for section in ("extractor", "sinker", "checker", "resumer", "metacenter"):
            fields = task.get(section, {})
            for key in ("url", "stream_load_url"):
                if key in fields:
                    url = fields[key]
                    port = urlsplit(url if "://" in url else "//" + url).port
                    self.assertIn(port, published, f"{relative}: [{section}].{key}")

    def test_pg_cdc_partition(self):
        data = {item["name"]: item for item in self.runners["pg_to_pg_cdc_data"].suites}
        for main in self.runners["pg_to_pg"].suites:
            item = data.pop(main["name"] + "_cdc_data")
            self.assertEqual(item["versions"], main["versions"])
            data_filter, = item["cases"]
            self.assertIn(f"test(/^pg_to_pg::cdc_tests::/) & !test(/::cycle_/) & !{data_filter}", main["cases"])
        self.assertFalse(data)

    @patch.dict("os.environ", GITHUB_RUN_ID="12", GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="a/b")
    def test_summary_after_cleanup_failure(self):
        directory = paths.RUNS / "ci/redis_to_redis"
        items = self.runners["redis_to_redis"].suites
        path = directory / items[0]["name"] / "results/summary.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"status": "failed", "stage": "down"}))
        (directory / "logs-id").write_text("123\n")
        report = run_cli("ci-summary", "--run-dir", "ci")
        self.assertIn("[Download logs](https://github.com/a/b/actions/runs/12/artifacts/123)", report)
        self.assertIn(f'| {items[1]["name"]} | ⏭ Skipped | - | {items[1]["description"]} | Cleanup failed |', report)
        self.assertIn("| no_services | ⚠️ No result |", report)
