# Databricks notebook source
# MAGIC %md
# MAGIC # M5 — Read-only platform acceptance
# MAGIC Run via the Declarative Automation Bundle. No ingestion, retraining,
# MAGIC serving endpoint creation or financial table mutation occurs here.
# MAGIC The next job task runs the original M4 live evaluation only if this passes.

# COMMAND ----------
import json
import sys
from pathlib import Path
from urllib.parse import quote

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m5_verify.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Run from the deployed bundle or project Git folder.")

import mlflow
from mlflow import MlflowClient
from databricks.sdk import WorkspaceClient

from lakehouse.governed import GovernedPipeline
from lakehouse.milestone1 import verify as verify_m1
from lakehouse.milestone2 import identifier, target_schema, verify as verify_m2
from lakehouse.m3_features import m2_candidates
from lakehouse.m4_investigation import POLICY_MAP
from lakehouse.m5_verify import check_candidate_scores, check_policy_corpus, platform_report

for key, default in (("catalog", "workspace"), ("m1_schema", "default"), ("m1_run_id", "demo01"),
                     ("m2_run_id", "demo02"), ("m3_run_id", "demo03"), ("m4_run_id", "demo04")):
    dbutils.widgets.text(key, default)

# COMMAND ----------
catalog, m1_schema, m1_id, m2_id, m3_id, m4_id = (
    identifier(dbutils.widgets.get(k))
    for k in ("catalog", "m1_schema", "m1_run_id", "m2_run_id", "m3_run_id", "m4_run_id")
)
spark.conf.set("spark.sql.session.timeZone", "UTC")
m2_schema = f"{catalog}.{target_schema(m2_id)}"
m3_schema = f"{catalog}.fi_m3_{m3_id}"
m4_schema = f"{catalog}.fi_m4_{m4_id}"

# COMMAND ----------
# Re-run the original deterministic reconciliation gates without changing data.
m1 = verify_m1(GovernedPipeline(spark, catalog, m1_schema, m1_id), "replay")
m2 = verify_m2(lambda table: spark.table(f"{m2_schema}.{table}"), "replay")
print("M5_LAKEHOUSE=PASS")

# COMMAND ----------
# Validate the UC alias and score metadata. M3 model-serving was already tested
# and deleted; do not recreate it, download a model, or retrain it here.
mlflow.set_registry_uri("databricks-uc")
model_name = f"{m3_schema}.payment_exception_risk"
registered = MlflowClient().get_model_version_by_alias(model_name, "Validated")
tags = registered.tags or {}
assert tags.get("data") == "synthetic", "Expected the synthetic registered model"
assert "validation_threshold" in tags, "Registered model has no validation threshold"

expected = m2_candidates(spark.table(f"{m2_schema}.silver_events")).select("transaction_id", "currency")
expected_rows = [r.asDict() for r in expected.collect()]
scored = spark.table(f"{m3_schema}.candidate_scores").select(
    "transaction_id", "currency", "model_version", "threshold", "exception_probability", "review_flag")
scored_rows = [r.asDict() for r in scored.collect()]
m3 = check_candidate_scores(expected_rows, scored_rows, model_version=registered.version,
                            threshold=tags["validation_threshold"])
m3["registered_model"] = model_name
m3["alias"] = "Validated"
print("M5_MODEL=PASS")

# COMMAND ----------
# Ensure the synthetic policies and existing native index are intact.
policies = [r.asDict() for r in spark.table(f"{m4_schema}.policy_documents")
            .select("policy_id", "title", "text").collect()]
policy = check_policy_corpus(POLICY_MAP, policies)
index = f"{m4_schema}.policy_index"
response = WorkspaceClient().api_client.do("GET", "/api/2.0/vector-search/indexes/" + quote(index, safe=""))
assert response.get("name") == index, "Unexpected AI Search index"
assert (response.get("delta_sync_index_spec") or {}).get("source_table") == f"{m4_schema}.policy_documents", (
    "AI Search index points to the wrong policy table")
report = platform_report(m1, m2, m3, policy, bool((response.get("status") or {}).get("ready")))
print("M5_PLATFORM_CHECK=" + json.dumps(report, sort_keys=True, default=str))
