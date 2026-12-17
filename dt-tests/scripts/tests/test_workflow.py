import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import yaml

from integration import paths
from tests.support import CatalogTestCase, run_cli


class WorkflowTests(CatalogTestCase):
    def test_matrix_matches_discovery(self):
        matrix = json.loads(run_cli("ci-matrix"))["include"]
        self.assertEqual([job["runner"] for job in matrix], json.loads(run_cli("list-runners", "--json")))
        self.assertEqual([job["runner"] for job in matrix if job["classic_docker_image_store"]],
                         ["redis_to_redis_2_8"])
        self.assertEqual(json.loads(run_cli("list-suites", "redis_to_redis_2_8", "--json")),
                         ["redis_2_8_to_redis_2_8"])
        names = [item["name"] for items in self.suite_lists.values() for item in items]
        self.assertEqual(len(set(names)), len(names))

    def test_pg_cdc_partition(self):
        main, = self.suite_lists["pg_to_pg"]
        data, = self.suite_lists["pg_to_pg_cdc_data"]
        self.assertEqual(data["topology"], main["topology"])
        self.assertEqual(data["versions"], main["versions"])
        data_filter, = data["cases"]
        self.assertIn(f"test(/^pg_to_pg::cdc_tests::/) & !test(/::cycle_/) & !{data_filter}", main["cases"])

    def test_matrix_only_exposes_runner_settings(self):
        suite = self.suite_lists["redis_to_redis"][0]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            path.write_text(yaml.safe_dump({
                "custom": {
                    "ci": {"classic_docker_image_store": True},
                    "suites": [dict(suite, name="renamed"), suite, dict(suite, name="disabled", enabled=False)],
                },
                "environment": {"suites": [{"topology": "no_tests"}]},
                "disabled": {"suites": [dict(suite, enabled=False)]},
                "other": {"suites": [{"cases": ["test(=foo)"]}]},
            }))
            self.assertEqual(json.loads(run_cli("ci-matrix", "--config", str(path))), {
                "include": [
                    {"runner": "custom", "classic_docker_image_store": True},
                    {"runner": "other", "classic_docker_image_store": False},
                ],
            })

    def test_invalid_ci_settings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            suite = {"cases": ["test(=foo)"]}
            invalid = [{"suites": [suite], "ci": ci}
                       for ci in [None, True, {"unknown": True}, {"classic_docker_image_store": "false"}]]
            invalid.append({"suites": [dict(suite, ci={})]})
            for spec in invalid:
                path.write_text(yaml.safe_dump({"custom": spec}))
                for command in ["validate", "ci-matrix"]:
                    with self.subTest(spec=spec, command=command), self.assertRaisesRegex(ValueError, "ci"):
                        run_cli(command, "--config", str(path))

    def test_legacy_list_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "suites.yaml"
            path.write_text(yaml.safe_dump({"old": [
                {"name": "a", "cases": ["test(=foo)"], "ci": {"classic_docker_image_store": True}},
                {"name": "b", "cases": ["test(=bar)"]},
            ]}))
            matrix = json.loads(run_cli("ci-matrix", "--config", str(path)))
            self.assertEqual(matrix["include"], [{"runner": "old", "classic_docker_image_store": True}])

    @patch.dict("os.environ", GITHUB_RUN_ID="12", GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="a/b")
    def test_summary_follows_plan_after_cleanup_failure(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(paths, "RUNS", Path(tmp)):
            runner = "redis_to_redis"
            items = self.suite_lists[runner]
            for item, status, stage in zip(items, ["passed", "failed"], ["test", "down"]):
                path = paths.RUNS / "ci" / runner / item["name"] / "results/summary.json"
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps({"status": status, "stage": stage, "duration_seconds": 1.5}))
            (paths.RUNS / "ci" / runner / "logs-id").write_text("123\n")
            report = run_cli("ci-summary", "--run-dir", "ci")
            self.assertIn("[Download logs](https://github.com/a/b/actions/runs/12/artifacts/123)", report)
            self.assertIn("❌ <code>redis_to_redis</code>", report)
            self.assertIn("| Suite | Result | Time | Description | Reason |", report)
            self.assertIn(f'| {items[0]["name"]} | ✅ Passed | 1.5s | {items[0]["description"]} |', report)
            self.assertIn(f'| {items[1]["name"]} | ❌ Failed | 1.5s | {items[1]["description"]} | Container cleanup |', report)
            self.assertIn(f'| {items[-1]["name"]} | ⏭ Skipped | - | {items[-1]["description"]} | Cleanup failed |', report)
            self.assertIn("| no_services | ⚠️ No result |", report)
            self.assertNotIn("minio", report)
