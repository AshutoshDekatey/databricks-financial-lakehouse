"""Local M5 checks: no live resource deployments, Spark, API calls or LLM calls."""
from pathlib import Path
import unittest
from lakehouse.m5_verify import (
    check_candidate_scores, check_policy_corpus, platform_report, check_idle_job, cleanup_report,
)

ROOT = Path(__file__).resolve().parents[1]
REQUESTS = [{"transaction_id": "m2_t1", "currency": "USD"}, {"transaction_id": "m2_t4", "currency": "EUR"}]
ROWS = [
    REQUESTS[0] | {"model_version": "1", "threshold": .32, "exception_probability": .7, "review_flag": 1},
    REQUESTS[1] | {"model_version": "1", "threshold": .32, "exception_probability": .12, "review_flag": 0},
]
POLICIES = {"P-RISK": {"policy_id": "P-RISK", "title": "Risk", "text": "Synthetic rules"}}


class M5Tests(unittest.TestCase):
    def test_score_metadata(self):
        report = check_candidate_scores(REQUESTS, ROWS, model_version="1", threshold=".32")
        self.assertEqual(report["candidate_count"], 2)
        self.assertTrue(report["score_threshold_consistent"])

    def test_missing_extra_duplicate_and_mismatched_scores(self):
        for rows in (ROWS[:1], ROWS + ROWS[:1], ROWS + [ROWS[0] | {"transaction_id": "m2_t5"}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_candidate_scores(REQUESTS, rows, model_version="1", threshold=".32")
        for change in ({"currency": "GBP"}, {"model_version": "2"}, {"threshold": .5},
                       {"review_flag": 0}, {"exception_probability": float("nan")},
                       {"exception_probability": 1.2}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_candidate_scores(REQUESTS, [ROWS[0] | change, ROWS[1]], model_version="1", threshold=".32")

    def test_policy_corpus_exactly_matches(self):
        self.assertTrue(check_policy_corpus(POLICIES, list(POLICIES.values()))["exact_policy_match"])
        for rows in ([], list(POLICIES.values()) * 2, [POLICIES["P-RISK"] | {"text": "changed"}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_policy_corpus(POLICIES, rows)

    def test_gate_fails_closed(self):
        data = {"status": "PASS"}
        scores = check_candidate_scores(REQUESTS, ROWS, model_version="1", threshold=".32")
        corpus = check_policy_corpus(POLICIES, list(POLICIES.values()))
        self.assertEqual(platform_report(data, data, scores, corpus, True)["status"], "PASS")
        for m1, m2, m3, policy, ready in (
            ({"status": "FAIL"}, data, scores, corpus, True),
            (data, {"status": "FAIL"}, scores, corpus, True),
            (data, data, {}, corpus, True),
            (data, data, scores, {}, True),
            (data, data, scores, corpus, False),
        ):
            with self.subTest(m1=m1, m2=m2, ready=ready), self.assertRaises(ValueError):
                platform_report(m1, m2, m3, policy, ready)

    def test_idle_job(self):
        self.assertTrue(check_idle_job({"schedule": {"pause_status": "PAUSED"}}, require_paused_schedule=True))
        self.assertTrue(check_idle_job({}))
        for settings in ({"schedule": {"pause_status": "UNPAUSED"}},
                         {"trigger": {"pause_status": "UNPAUSED"}}, {"continuous": {"pause_status": "UNPAUSED"}}):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                check_idle_job(settings)
        with self.assertRaises(ValueError):
            check_idle_job({}, require_paused_schedule=True)

    def test_cleanup_report(self):
        args = dict(m2_idle=True, m3_endpoint_absent=True, m4_index_absent=True,
                    m4_endpoint_absent=True, bundle_job_idle=True)
        self.assertEqual(cleanup_report(**args)["status"], "PASS")
        for key in args:
            with self.subTest(key=key):
                self.assertEqual(cleanup_report(**(args | {key: False}))["status"], "FAIL")

    def test_bundle_task_graph_and_cost_controls(self):
        # PyYAML is already a dependency of MLflow in the project's test extra.
        import yaml
        config = yaml.safe_load((ROOT / "databricks.yml").read_text())
        resources = yaml.safe_load((ROOT / "resources/m5.job.yml").read_text())["resources"]
        self.assertEqual(set(resources), {"jobs"})
        self.assertEqual(set(resources["jobs"]), {"platform_acceptance"})
        self.assertEqual(config["targets"]["dev"]["mode"], "development")
        self.assertTrue(config["targets"]["dev"]["default"])
        job = resources["jobs"]["platform_acceptance"]
        self.assertEqual(job["max_concurrent_runs"], 1)
        for key in ("schedule", "trigger", "continuous", "job_clusters"):
            self.assertNotIn(key, job)
        first, second = job["tasks"]
        self.assertEqual(second["depends_on"], [{"task_key": first["task_key"]}])
        self.assertEqual(second["run_if"], "ALL_SUCCESS")
        self.assertEqual(second["notebook_task"]["base_parameters"]["action"], "EVALUATE")
        self.assertEqual(second["notebook_task"]["base_parameters"]["retrieval_mode"], "VECTOR")
        for task in (first, second):
            self.assertEqual(task["max_retries"], 0)
            self.assertNotIn("new_cluster", task)
            self.assertTrue((ROOT / "resources" / task["notebook_task"]["notebook_path"]).is_file())


if __name__ == "__main__":
    unittest.main()
