# M5 verification evidence

## Local focused verification — 2026-12-30

The combined M4/M5 focused regression suite passed; tests validate
the earlier M4 response guardrails, M5 score/threshold/alias-version
consistency against fixtures, policy corpus equality, fail-closed gates,
inactive job checks, cleanup report, and YAML task graph/cost controls.

```text
PYTHONPATH=src python -m unittest discover -s tests -p 'test_m[45].py' -v
Ran 20 tests in 0.032s
OK
```

All notebook/module sources compiled. The YAML configuration was parsed
locally and its referenced notebooks and dependency graph checked.
The Databricks CLI was not installed in the task environment; actual
Databricks bundle validation, deployment, idempotent redeployment and
Jobs execution must be verified by the project owner. The full local
Spark/MLflow suite was not rerun. No cloud resources were deployed by
the assistant. The live deployment, redeployment and cleanup results are recorded below.

## Owner-reported Databricks deployment and operational acceptance — 2026-12-30

- Bundle-deployed Job ID: `551957443977146`.
- Initial Job run ID: `756511699434078`. The data/model task failed
  on the EUR Gold settlement amount (4,501 minor units versus expected
  4,500); the dependent AI task was correctly skipped. This is consistent
  with the M1 deliberate corruption exercise. The prescribed recovery
  was to rerun the existing M1 notebook with `stage=replay`, rebuilding
  downstream projections from persisted Bronze, then repair the M5 run.
- The owner confirmed the Job ID remained unchanged after redeploying the
  same dev bundle, verifying deployment idempotency.
- The owner subsequently reported completion and supplied this actual
  cleanup audit result:

```json
{"m2_schedule_paused":true,"m3_serving_endpoint_absent":true,"m4_search_endpoint_absent":true,"m4_search_index_absent":true,"m5_job_absent_or_idle":true,"status":"PASS"}
```

The owner confirmed the milestone was done. The exact repaired Job run ID
and its per-task `M5_PLATFORM_CHECK` / `M4_ACCEPTANCE` payloads were not
supplied, so the repaired run's task-level results are not independently
documented here. The earlier M4 six-case native evaluation is separately
documented in [M4 evidence](m4-evidence.md). Deployment and stable Job ID,
fail-closed task dependencies, and successful cleanup are supported by
the owner-reported evidence above. No external AWS S3 connection or
greenfield deployment of all infrastructure is claimed.
