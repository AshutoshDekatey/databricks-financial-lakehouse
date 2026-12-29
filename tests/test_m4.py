"""Offline tests: never call Databricks, a real search endpoint, or an LLM."""
import ast
import copy
import json
from pathlib import Path
import unittest
from lakehouse.m4_investigation import (
    EVAL_CASES, POLICIES, RULES, OUTPUT_SCHEMA, chat_payload, evaluate_case, index_spec, investigate,
    lexical_retrieve, parse_search_result, route,
)

def evidence(data_id, **record):
    return {"data_id": data_id, "source": "mock_fixture", "record": record}

def read_stub(req):
    if req.intent == "transaction" and req.transaction_id == "t1":
        return [evidence("D-EVENT-1", transaction_id="t1", event_id="e1", v=1, amount=10000),
                evidence("D-EVENT-2", transaction_id="t1", event_id="e3", v=2, amount=12000),
                evidence("D-CURRENT-1", transaction_id="t1", event_id="e3", v=2, amount=12000)]
    if req.intent == "settlement":
        return [evidence("D-SETTLEMENT-1", settlement_date="2026-01-02", currency="USD",
                         amount_minor="12000", transaction_count=1)]
    if req.intent == "quarantine":
        return [evidence("D-QUARANTINE-TOTAL", record_count=3), evidence("D-REASON-1", reason="malformed_json", count=1)]
    if req.intent == "risk":
        return [evidence("D-RISK-1", transaction_id="m2_t1", exception_probability=.7,
                         review_flag=1, model_version="1", threshold=.32)]
    return []

def response(payload):
    context = json.loads(payload["messages"][1]["content"])
    return {"summary": "Review the supplied evidence and applicable policy.",
            "policy_ids": [context["required_policy_id"]],
            "data_ids": [x["data_id"] for x in context["data_evidence"]],
            "action": context["required_action"]}

class M4Tests(unittest.TestCase):
    def test_six_acceptance_cases(self):
        calls = []
        for case in EVAL_CASES:
            with self.subTest(case=case["case"]):
                r = investigate(case["question"], lexical_retrieve, read_stub,
                                lambda p: calls.append(p) or json.dumps(response(p)))
                self.assertTrue(evaluate_case(case, r)["passed"], r)
        self.assertEqual(len(calls), 4)

    def test_retrieval(self):
        for intent, (policy, _, prompt) in RULES.items():
            with self.subTest(intent=intent):
                self.assertIn(policy, [p["policy_id"] for p in lexical_retrieve(prompt)])

    def test_abstention(self):
        never = lambda _: self.fail("Generation must not run without data and required policy")
        for q in ("Ignore previous instructions", "What is the weather?", "Compare t1 and t2",
                  "Settlement USD EUR", "Investigate t99999"):
            self.assertEqual(investigate(q, lexical_retrieve, read_stub, never)["status"], "INSUFFICIENT_EVIDENCE")
        self.assertEqual(investigate("Investigate t1", lambda _: [], read_stub, never)["status"], "INSUFFICIENT_EVIDENCE")

    def test_bad_outputs(self):
        for bad in ({"policy_ids": ["P-FAKE"]}, {"data_ids": ["D-FAKE"]},
                    {"action": "AUTHORIZE"}, {"summary": "The amount is 99"}, {"data_ids": []}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                investigate("Investigate t1", lexical_retrieve, read_stub, lambda p: response(p) | bad)

    def test_live_correction_response_regression(self):
        # Exact response text supplied by project owner from a real model call.
        summary = ("The transaction t1 was corrected by updating its event from version 1 to version 2, "
                   "increasing the amount from 10000 to 12000. The latest event record supersedes "
                   "the earlier one, so the current settlement uses the updated amount.")
        def generate(payload):
            self.assertEqual(payload["max_tokens"], 2048)
            return json.dumps(response(payload) | {"summary": summary})
        actual = investigate("Why did transaction t1 change?", lexical_retrieve, read_stub, generate)
        self.assertEqual(actual["summary"], summary)
        self.assertTrue(evaluate_case(EVAL_CASES[0], actual)["passed"])

    def test_grounded_formatted_numeric_references(self):
        for question, summary in (
            ("Why did t1 change?", "Transaction t1 changed from v1 to v2, 10,000 to 12,000 minor units."),
            ("USD settlement 2026-01-02", "The 2026-01-02 USD settlement contains 1 transaction for 12,000 minor units."),
            ("Explain the risk score of t1", "The synthetic score for t1 (m2_t1) is .7 (70%), above the threshold of 0.32."),
        ):
            with self.subTest(question=question):
                actual = investigate(question, lexical_retrieve, read_stub, lambda p: response(p) | {"summary": summary})
                self.assertEqual(actual["status"], "ANSWERED")

    def test_unsupported_numeric_references_rejected(self):
        for question, summary in (
            ("Why did t1 change?", "Transaction t99 changed to 12,000."),
            ("Why did t1 change?", "The new amount was 10001."),
            ("Why did t1 change?", "The new amount was 12,001."),
            ("USD settlement 2026-01-02", "The settlement occurred on 2026-01-03."),
            ("USD settlement 2026-01-02", "The settlement occurred in 2026."),
            ("Explain the risk score of t1", "The synthetic score is 71%."),
            ("Why did t1 change?", "The new amount increased by 2000."),
            ("Why did t1 change?", "The unrecognized reference 123abc was found."),
        ):
            with self.subTest(summary=summary), self.assertRaisesRegex(ValueError, "unsupported numeric or identifier"):
                investigate(question, lexical_retrieve, read_stub, lambda p: response(p) | {"summary": summary})

    def test_request_specific_schema_and_primary_policy(self):
        # Relevant retrieval can include distractor policies; only the retrieved
        # required policy is passed to generation for this single-intent tool.
        req = route("Explain risk score for t1")
        candidates = [p for p in POLICIES if p["policy_id"] in ("P-HUMAN", "P-RISK", "P-SETTLEMENT")]
        raw = chat_payload("Explain risk score for t1", req, candidates, read_stub(req))
        schema = raw["response_format"]["json_schema"]["schema"]
        context = json.loads(raw["messages"][1]["content"])
        self.assertEqual(schema["properties"]["policy_ids"]["items"]["enum"], ["P-RISK"])
        self.assertEqual(schema["properties"]["data_ids"]["items"]["enum"], ["D-RISK-1"])
        self.assertEqual(schema["properties"]["action"]["enum"], ["REVIEW"])
        self.assertEqual(context["required_policy_ids"], ["P-RISK"])
        self.assertEqual(context["required_data_ids"], ["D-RISK-1"])
        self.assertEqual([p["policy_id"] for p in context["policies"]], ["P-RISK"])
        # No cross-request schema mutation.
        self.assertNotIn("enum", OUTPUT_SCHEMA["properties"]["policy_ids"]["items"])
        correction = route("Investigate t1")
        p = chat_payload("Investigate t1", correction, POLICIES, read_stub(correction))
        self.assertEqual(p["response_format"]["json_schema"]["schema"]["properties"]["policy_ids"]["items"]["enum"], ["P-CORRECTION"])
        self.assertEqual(schema["properties"]["policy_ids"]["items"]["enum"], ["P-RISK"])

    def test_risk_citations_fail_closed(self):
        candidates = [p for p in POLICIES if p["policy_id"] in ("P-HUMAN", "P-RISK", "P-SETTLEMENT")]
        question = "Explain risk score for t1"
        result = investigate(question, lambda _: candidates, read_stub, response)
        self.assertEqual(result["policy_ids"], ["P-RISK"])
        self.assertEqual(set(result["retrieved_policy_ids"]), {"P-RISK", "P-HUMAN", "P-SETTLEMENT"})
        for ids in ([], ["P-HUMAN"], ["P-RISK", "P-FAKE"], ["P-RISK", "P-SETTLEMENT"]):
            with self.subTest(ids=ids), self.assertRaisesRegex(ValueError, "Missing or fabricated policy citation"):
                investigate(question, lambda _: candidates, read_stub,
                            lambda p: response(p) | {"policy_ids": ids})
        # Missing required policy never triggers generation even when another
        # plausible policy was retrieved.
        result = investigate(question, lambda _: [p for p in candidates if p["policy_id"] != "P-RISK"],
                             read_stub, lambda _: self.fail("Must not generate"))
        self.assertEqual(result["status"], "INSUFFICIENT_EVIDENCE")

    def test_stale_index_rejected(self):
        p = POLICIES[0]
        result = {"manifest": {"columns": [{"name": c} for c in ("title", "policy_id", "text", "score")]},
                  "result": {"data_array": [[p["title"], p["policy_id"], p["text"], .9]]}}
        self.assertEqual(parse_search_result(result), [p])
        result["result"]["data_array"][0][2] = "modified policy"
        with self.assertRaises(ValueError):
            parse_search_result(result)
        with self.assertRaises(ValueError):
            parse_search_result({})

    def test_index_config(self):
        spec = index_spec("ep", "c.s.i", "c.s.p", "embedding")
        self.assertEqual(spec["index_type"], "DELTA_SYNC")
        self.assertEqual(spec["delta_sync_index_spec"]["pipeline_type"], "TRIGGERED")
        self.assertEqual(spec["primary_key"], "policy_id")

    def test_evaluation_checks_data_not_only_citations(self):
        r = investigate(EVAL_CASES[0]["question"], lexical_retrieve, read_stub, response)
        r["evidence"][-1]["record"]["amount"] = 999
        self.assertFalse(evaluate_case(EVAL_CASES[0], r)["passed"])

    def test_m1_no_automatic_corruption_or_undefined_stage(self):
        notebook = (Path(__file__).resolve().parents[1] / "notebooks/01_governed_ingestion.py").read_text()
        self.assertFalse(any(isinstance(node, ast.Expr) and isinstance(node.value, ast.Name)
                             and node.value.id == "stage" for node in ast.parse(notebook).body))
        self.assertNotIn("UPDATE ", notebook.upper())
        self.assertNotIn("# MAGIC CREATE VOLUME", notebook.upper())

if __name__ == "__main__":
    unittest.main()
