# Databricks notebook source
# MAGIC %md
# MAGIC # M5 — Cleanup audit (read-only)
# MAGIC Run only after M5 verification and the M4 CLEANUP procedure.
# MAGIC Enter the exact M5 job ID (copy from its job URL). This notebook never
# MAGIC deletes, cancels, pauses or edits resources.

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
    raise RuntimeError("Open from the project Git folder.")

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from lakehouse.milestone2 import identifier
from lakehouse.m2_deployment import names
from lakehouse.m5_verify import check_idle_job, cleanup_report

for key, default in (("catalog", "workspace"), ("m2_run_id", "demo02"), ("m3_run_id", "demo03"),
                     ("m4_run_id", "demo04"), ("m5_job_id", "")):
    dbutils.widgets.text(key, default)

# COMMAND ----------
catalog, m2, m3, m4 = (identifier(dbutils.widgets.get(k)) for k in ("catalog", "m2_run_id", "m3_run_id", "m4_run_id"))
job_id = dbutils.widgets.get("m5_job_id").strip()
assert job_id.isdigit() and int(job_id) > 0, "Enter the exact M5 job ID"
w = WorkspaceClient()

def absent(path):
    try:
        w.api_client.do("GET", path)
        return False
    except NotFound:
        return True

# Inspect existing M2 Job configuration, not any unrelated jobs.
m2_name = names(m2)[1]
m2_jobs = [j for j in w.jobs.list(name=m2_name) if j.settings and j.settings.name == m2_name]
assert len(m2_jobs) == 1, "Expected exactly one M2 job with the original name"
m2_idle = check_idle_job(w.jobs.get(m2_jobs[0].job_id).settings.as_dict(), require_paused_schedule=True)
assert not any(w.jobs.list_runs(job_id=m2_jobs[0].job_id, active_only=True)), "M2 still has an active run"

# Only a genuinely absent M5 job or the expected, schedule-free M5 job passes.
try:
    settings = w.jobs.get(int(job_id)).settings.as_dict()
except NotFound:
    settings = None
if settings is not None:
    assert settings.get("tags", {}).get("project") == "financial-intelligence-platform"
    assert settings.get("tags", {}).get("milestone") == "M5"
    check_idle_job(settings)
    assert all(not settings.get(k) for k in ("schedule", "trigger", "continuous")), "M5 must be manual-only"
    assert not any(w.jobs.list_runs(job_id=int(job_id), active_only=True)), "M5 still has an active run"

report = cleanup_report(
    m2_idle=m2_idle,
    m3_endpoint_absent=absent("/api/2.0/serving-endpoints/" + quote(f"fi-m3-{m3.lower()}-risk", safe="")),
    m4_index_absent=absent("/api/2.0/vector-search/indexes/" + quote(f"{catalog}.fi_m4_{m4}.policy_index", safe="")),
    m4_endpoint_absent=absent("/api/2.0/vector-search/endpoints/" + quote(f"fi-m4-{m4}-search", safe="")),
    bundle_job_idle=True,
)
print("M5_CLEANUP_AUDIT=" + json.dumps(report, sort_keys=True))
assert report["status"] == "PASS", "Complete M4 cleanup and review failed checks. No resource was changed."
