# Databricks notebook source
# MAGIC %md
# MAGIC # M4 — Prepare synthetic policies and optional Databricks AI Search
# MAGIC PREPARE is table-only. CREATE provisions resources only when explicitly selected.
# MAGIC Repeat CREATE after endpoint readiness; use STATUS to check index readiness.
# MAGIC CLEANUP deletes only this demo's matching index and otherwise empty endpoint.

# COMMAND ----------
import json
import sys
from pathlib import Path
from urllib.parse import quote

for candidate in (Path.cwd(), *Path.cwd().parents):
    if (candidate / "src/lakehouse/m4_investigation.py").exists():
        sys.path.insert(0, str(candidate / "src"))
        break
else:
    raise RuntimeError("Open from the Git folder.")

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from lakehouse.milestone2 import identifier
from lakehouse.m4_investigation import POLICIES, POLICY_MAP, index_spec

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "demo04")
dbutils.widgets.text("embedding_endpoint", "databricks-qwen3-embedding-0-6b")
dbutils.widgets.dropdown("action", "PREPARE", ["PREPARE", "CREATE", "STATUS", "CLEANUP"])

# COMMAND ----------
catalog = identifier(dbutils.widgets.get("catalog"))
run_id = identifier(dbutils.widgets.get("run_id"))
schema = f"{catalog}.fi_m4_{run_id}"
table = f"{schema}.policy_documents"
index = f"{schema}.policy_index"
endpoint = f"fi-m4-{run_id}-search"
embedding = dbutils.widgets.get("embedding_endpoint").strip()
action = dbutils.widgets.get("action")
w = WorkspaceClient()
api = w.api_client
ep_path = "/api/2.0/vector-search/endpoints/" + quote(endpoint, safe="")
idx_path = "/api/2.0/vector-search/indexes/" + quote(index, safe="")

def get_optional(path):
    try:
        return api.do("GET", path)
    except NotFound:
        return None

def check_corpus():
    rows = spark.table(table).select("policy_id", "title", "text").collect()
    actual = {r.policy_id: r.asDict() for r in rows}
    assert len(rows) == len(POLICIES) and actual == POLICY_MAP, "Corpus differs; use a fresh run_id."
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    assert props.get("delta.enableChangeDataFeed", "").lower() == "true", "Policy table must have CDF enabled."

def check_index(config, check_embedding=False):
    spec = config.get("delta_sync_index_spec") or {}
    assert config.get("name") == index and config.get("endpoint_name") == endpoint, "Unexpected index identity."
    assert spec.get("source_table") == table and config.get("primary_key") == "policy_id", "Unexpected index source."
    if check_embedding:
        assert spec.get("pipeline_type") == "TRIGGERED", "Index must be triggered."
        assert any(c.get("name") == "text" and c.get("embedding_model_endpoint_name") == embedding
                   for c in spec.get("embedding_source_columns", [])), "Embedding configuration differs."

def run():
    if action == "PREPARE":
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {table}
          (policy_id STRING NOT NULL, title STRING NOT NULL, text STRING NOT NULL)
          USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""")
        if spark.table(table).count() == 0:
            spark.createDataFrame(POLICIES, "policy_id STRING, title STRING, text STRING").write.mode("append").saveAsTable(table)
        check_corpus()
        print("M4_POLICIES=" + json.dumps({"table": table, "count": len(POLICIES)}))
        display(spark.table(table))
        return
    ep = get_optional(ep_path)
    idx = get_optional(idx_path)
    if action == "CLEANUP":
        if idx:
            check_index(idx)
            api.do("DELETE", idx_path)
            print("Index deletion requested; rerun CLEANUP after it disappears.")
            return
        if ep:
            listing = api.do("GET", "/api/2.0/vector-search/indexes", query={"endpoint_name": endpoint})
            assert not listing.get("vector_indexes") and not listing.get("next_page_token"), "Endpoint has other indexes; refusing deletion."
            api.do("DELETE", ep_path)
            print("Endpoint deletion requested; rerun CLEANUP to verify absence.")
            return
        print("M4_SEARCH_CLEANUP=PASS (index and endpoint absent)")
        return
    check_corpus()
    if action == "CREATE":
        assert embedding, "Choose an available embedding endpoint."
        if not ep:
            api.do("POST", "/api/2.0/vector-search/endpoints", body={"name": endpoint, "endpoint_type": "STANDARD"})
            print("Endpoint creation requested. Wait until ONLINE, then rerun CREATE.")
            return
        if ep.get("endpoint_status", {}).get("state") != "ONLINE":
            print("Endpoint not ONLINE yet:", ep.get("endpoint_status"))
            return
        if not idx:
            api.do("POST", "/api/2.0/vector-search/indexes", body=index_spec(endpoint, index, table, embedding))
            print("Triggered Delta Sync index creation requested. Run STATUS until ready.")
            return
    if idx:
        check_index(idx, check_embedding=action == "CREATE")
    status = (idx or {}).get("status") or {}
    info = {"endpoint": endpoint, "endpoint_state": (ep or {}).get("endpoint_status", {}).get("state"),
            "index": index, "index_ready": bool(status.get("ready")),
            "indexed_row_count": status.get("indexed_row_count"), "index_status": status.get("message")}
    print("M4_SEARCH_STATUS=" + json.dumps(info))

run()
