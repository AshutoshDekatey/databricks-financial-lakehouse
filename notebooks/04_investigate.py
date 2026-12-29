# Databricks notebook source
# MAGIC %md
# MAGIC # M4 — Grounded financial AI investigation
# MAGIC PREVIEW lists serving endpoints without inference.
# MAGIC Choose an available chat endpoint with structured output support.
# MAGIC EVALUATE runs six acceptance cases against existing M2/M3 data; ASK runs one.
# MAGIC VECTOR uses Databricks AI Search; LEXICAL is explicitly a keyword-only fallback.

# COMMAND ----------
import json
import re
import sys
from pathlib import Path
from urllib.parse import quote

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m4_investigation.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open from the Git folder.")

import mlflow
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F
from lakehouse.milestone2 import identifier
from lakehouse.m4_investigation import (
    EVAL_CASES, evaluate_case, investigate, lexical_retrieve, parse_search_result,
)

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("m2_run_id", "demo02")
dbutils.widgets.text("m3_run_id", "demo03")
dbutils.widgets.text("run_id", "demo04")
dbutils.widgets.text("llm_endpoint", "")
dbutils.widgets.dropdown("retrieval_mode", "VECTOR", ["VECTOR", "LEXICAL"])
dbutils.widgets.dropdown("action", "PREVIEW", ["PREVIEW", "ASK", "EVALUATE"])
dbutils.widgets.text("question", "Why did transaction t1 change?")

# COMMAND ----------
catalog, m2, m3, m4 = (identifier(dbutils.widgets.get(k)) for k in ("catalog", "m2_run_id", "m3_run_id", "run_id"))
source = f"{catalog}.fi_m2_{m2}"
risk_table = f"{catalog}.fi_m3_{m3}.candidate_scores"
index = f"{catalog}.fi_m4_{m4}.policy_index"
mode = dbutils.widgets.get("retrieval_mode")
action = dbutils.widgets.get("action")
llm_endpoint = dbutils.widgets.get("llm_endpoint").strip()
w = WorkspaceClient()
live_calls = 0

def row_evidence(df, prefix, source_name, limit=20):
    rows = df.limit(limit + 1).collect()
    if len(rows) > limit:
        raise ValueError("Too many matching rows for one investigation; narrow the request.")
    return [{"data_id": f"D-{prefix}-{i}", "source": source_name,
             "record": json.loads(json.dumps(row.asDict(recursive=True), default=str))}
            for i, row in enumerate(rows, 1)]

@mlflow.trace(name="read_financial_evidence", span_type="TOOL")
def read_data(request):
    if request.intent == "transaction":
        event_name, current_name = f"{source}.silver_events", f"{source}.silver_current"
        cols = ["transaction_id", "event_id", "v", "amount", "currency", "status", "day"]
        condition = F.col("transaction_id") == F.lit(request.transaction_id)
        events = spark.table(event_name).filter(condition).select(*cols).orderBy("v", "event_id")
        current = spark.table(current_name).filter(condition).select(*cols)
        event_rows = row_evidence(events, "EVENT", event_name)
        if not event_rows:
            return []
        current_rows = row_evidence(current, "CURRENT", current_name, limit=1)
        return event_rows + current_rows if current_rows else []
    if request.intent == "settlement":
        table = f"{source}.gold_settlement"
        df = spark.table(table)
        if request.day:
            df = df.filter(F.col("settlement_date") == F.lit(request.day).cast("date"))
        if request.currency:
            df = df.filter(F.col("currency") == F.lit(request.currency))
        return row_evidence(df.select("settlement_date", "account_id", "currency", "transaction_count",
                                      "amount_minor").orderBy("settlement_date", "account_id", "currency"),
                            "SETTLEMENT", table)
    if request.intent == "quarantine":
        table = f"{source}.quarantine"
        df = spark.table(table)
        total = {"data_id": "D-QUARANTINE-TOTAL", "source": table, "record": {"record_count": df.count()}}
        reasons = df.select(F.explode("reasons").alias("reason")).groupBy("reason").count().orderBy("reason")
        return [total] + row_evidence(reasons, "REASON", table)
    if request.intent == "risk":
        df = spark.table(risk_table).filter(F.col("transaction_id") == F.lit("m2_" + request.transaction_id))
        return row_evidence(df.select("transaction_id", "currency", "exception_probability", "review_flag",
                                      "model_version", "threshold"), "RISK", risk_table, limit=1)
    return []

@mlflow.trace(name="retrieve_policies", span_type="RETRIEVER")
def retrieve(query):
    if mode == "LEXICAL":
        return lexical_retrieve(query)
    result = w.api_client.do("POST", "/api/2.0/vector-search/indexes/" + quote(index, safe="") + "/query",
                             body={"columns": ["policy_id", "title", "text"], "query_text": query,
                                   "query_type": "HYBRID", "num_results": 3})
    return parse_search_result(result)

@mlflow.trace(name="structured_model_response", span_type="LLM")
def generate(payload):
    global live_calls
    # Avoid mutating the caller's payload; this parameter is model-specific.
    payload = dict(payload)
    if llm_endpoint.startswith("databricks-gpt-oss"):
        payload["reasoning_effort"] = "low"
    live_calls += 1
    result = w.api_client.do("POST", "/serving-endpoints/" + quote(llm_endpoint, safe="") + "/invocations",
                             body=payload)
    choice = result["choices"][0]
    reason = choice.get("finish_reason")
    print("Finish reason:", reason)
    print("Token usage:", result.get("usage"))
    if reason not in (None, "stop"):
        raise ValueError(f"Chat generation did not complete normally: finish_reason={reason}")
    message = choice["message"]["content"]
    if not isinstance(message, str) or not message.strip():
        raise ValueError("Expected non-empty JSON text from the chat endpoint.")
    return message


@mlflow.trace(name="financial_investigation", span_type="CHAIN")
def run_investigation(question):
    return investigate(question, retrieve, read_data, generate)

# COMMAND ----------
def run():
    if action == "PREVIEW":
        print("Choose an existing chat endpoint supporting JSON schema. Do not choose an embedding or risk model.")
        print("M4_AVAILABLE_ENDPOINTS=" + json.dumps(sorted(e.name for e in w.serving_endpoints.list() if e.name)))
        return
    assert re.fullmatch(r"[A-Za-z0-9_-]+", llm_endpoint), "Set llm_endpoint to the exact available chat model name."
    assert llm_endpoint in {e.name for e in w.serving_endpoints.list()}, "Selected endpoint not listed in workspace."
    for table in (f"{source}.silver_events", f"{source}.silver_current", f"{source}.gold_settlement",
                  f"{source}.quarantine", risk_table):
        assert spark.catalog.tableExists(table), f"Missing M2/M3 table: {table}"
    if mode == "VECTOR":
        config = w.api_client.do("GET", "/api/2.0/vector-search/indexes/" + quote(index, safe=""))
        assert config.get("status", {}).get("ready"), "AI Search index not ready. Run setup STATUS."
    if action == "ASK":
        result = run_investigation(dbutils.widgets.get("question"))
        print("M4_ANSWER=" + json.dumps(result, ensure_ascii=False, sort_keys=True))
        return
    results = []
    with mlflow.start_run(run_name=f"m4-{m4}-{mode.lower()}"):
        mlflow.log_params({"retrieval_mode": mode, "llm_endpoint": llm_endpoint, "m2_source": source, "m3_source": risk_table})
        for case in EVAL_CASES:
            calls_before = live_calls
            try:
                outcome = run_investigation(case["question"])
                record = evaluate_case(case, outcome)
                expected_calls = 1 if case["status"] == "ANSWERED" else 0
                record["live_calls"] = live_calls - calls_before
                record["passed"] = record["passed"] and record["live_calls"] == expected_calls
                record["outcome"] = outcome
            except Exception as exc:
                record = {"case": case["case"], "passed": False, "error_type": type(exc).__name__,
                          "error": str(exc)[:300], "live_calls": live_calls - calls_before}
            results.append(record)
        passed = sum(bool(r["passed"]) for r in results)
        mlflow.log_metrics({"cases_passed": passed, "case_pass_rate": passed / len(results), "live_calls": live_calls})
        mlflow.log_dict(results, "m4-evaluation.json")
        report = {"status": "PASS" if passed == len(results) and live_calls == 4 else "FAIL",
                  "mode": mode, "native_ai_search_verified": mode == "VECTOR" and passed == len(results) and live_calls == 4,
                  "passed": passed, "total": len(results), "live_calls": live_calls,
                  "cases": [{k: v for k, v in r.items() if k != "outcome"} for r in results]}
        print("M4_ACCEPTANCE=" + json.dumps(report, sort_keys=True))
        assert report["status"] == "PASS", "Review failed cases and MLflow evaluation artifact; do not claim M4 acceptance."

run()
