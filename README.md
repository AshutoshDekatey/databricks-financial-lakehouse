# Databricks Financial Intelligence Platform

Independent engineering portfolio project built on the
[verified v0.1 Financial Data Lakehouse](docs/versions/v0.1-readme.md).
Uses deterministic synthetic financial transactions, never real customer data.

**New to the project?** Start with the [ELI5 engineering walkthrough](docs/eli5-guide.md): follow a real fixture payment through all five milestones, with architectural maps, code excerpts, expected tables, failure analysis, read-only SQL and self-check exercises.

**Current delivery: v0.2 engineering milestone completion — M1–M4 owner verified, M5 bundle deployment/redeployment and cleanup owner verified.**
M1 and M2 accepted by the project owner on managed Unity Catalog storage; M3 training/serving and endpoint deletion verified by the owner; M4 native AI Search and live LLM evaluation accepted (6/6, four live calls). M5 completion reported by the owner; the exact repaired run's per-task output was not supplied. See [M5 evidence](docs/m5-evidence.md).

## Architecture and milestone gates

| Milestone | Engineering outcome | Status |
|---|---|---|
| M1 | Governed ingestion and reconciliation: Unity Catalog volumes, Auto Loader, PySpark, managed Delta tables, Spark SQL, quarantine and checkpoint replay | Owner verified (managed storage); external S3 open |
| M2 | Lakeflow declarative pipelines and Jobs: dependencies, quality checks, retries, job schedules, incremental processing and backfill | Owner verified; repair run reported successful |
| M3 | Financial feature engineering, time-aware train/test splits, XGBoost, MLflow experiments, registry/versioning and model serving | Owner verified training/serving; endpoint deleted |
| M4 | Databricks AI Search (triggered Delta Sync), read-only financial evidence tools, structured LLM answers, MLflow tracing and evaluation | Owner verified native VECTOR evaluation (6/6); search cleanup verified |
| M5 | Declarative Automation Bundle, user-scoped serverless Job, integrated read-only verification, deployment idempotency and cleanup audit | Owner verified deployment, stable Job ID on redeploy and cleanup; completion reported (repaired task outputs not supplied) |

M1 design:

```text
AWS S3 (external volume) OR managed UC volume (fallback)
     |
     | immutable JSONL files
     v
Auto Loader (availableNow) ---- persistent checkpoint volume
     |
     v
Unity Catalog managed Bronze Delta (raw JSON + source file)
     |
     +--> Quarantine (raw input + rejection reasons)
     |
     v
Silver events (semantic dedup) --> Silver current (latest transaction version)
     |
     v
Gold settlement (date + account + currency)
     |
     v
Independent reconciliation against Silver
```

The fallback verifies Databricks/Unity Catalog functionality but **not external
AWS S3 connectivity**. External AWS S3 is deliberately not provisioned here.
No real financial/PII data, production deployment or benchmark is claimed.
See [M1 evidence](docs/m1-evidence.md) for the owner-reported result.

## Run M5

Follow [M5 acceptance guide](docs/m5-acceptance.md). The root
`databricks.yml` and `resources/m5.job.yml` deploy a manual-only dev
Job. Its first task checks the existing M1/M2 reconciliations, M3
registered model alias and score consistency, and the policy corpus
and search index. Its second task runs the original live M4 evaluation
only if the first task succeeds. Redeploy the same bundle to verify
the Job ID is stable, then audit resource cleanup. This automates
deployment of the integration verification Job, not greenfield
provisioning of all existing platform infrastructure.

## Run M4

Follow [M4 acceptance guide](docs/m4-acceptance.md). Investigate actual M2
settlements, corrections and quarantine, and M3 synthetic exception-risk
scores using read-only Spark tools and the synthetic policy corpus.
Databricks AI Search retrieves policies via a triggered Delta Sync index;
an existing chat endpoint generates structured explanations. Validated
citations, exact data evidence, abstention, MLflow traces and an evaluation
artifact make the investigation auditable. Explicit keyword-only fallback
is available if native AI Search is unavailable; it does not verify AI Search.
The owner's demo search resources have now been deleted. Recreate only the dedicated demo index/endpoint if you need to rerun native evaluation.

## Run M3

Follow [M3 acceptance guide](docs/m3-acceptance.md). The notebooks use M2 Silver
version-one requests as inference examples and an explicitly synthetic 90-day
payment history for point-in-time feature generation, chronological training/
validation/test, MLflow registration and testing a temporary CPU Model Serving
endpoint. Delete the endpoint after acceptance. No online feature lookup is
claimed.

## Run M2

Follow [M2 acceptance guide](docs/m2-acceptance.md). The setup notebook creates
a triggered serverless pipeline and a three-task Lakeflow Job using your
workspace identity. Schedule is paused; test initial, backfill, replay and
failed-task repair. M2 is separate from M1 storage and tables.

## Run M1

Follow [M1 acceptance guide](docs/m1-acceptance.md) in a Databricks Git folder.
Each stage must pass separately. The next milestone starts only after the project
owner runs M1, provides actual output, and verifies deliberate break/recovery.

### Local regression

Python 3.10+, Java 17+, Maven Central and PyPI. Do not install these local Spark
versions in Databricks, which already includes a compatible runtime.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[test]'
python -m pytest -q
```

For environments where Java cannot resolve Maven via the inherited proxy:

```bash
python scripts/fetch_jars.py
export LAKEHOUSE_JARS="$PWD/.cache/jars/delta-spark_2.13-4.0.0.jar,$PWD/.cache/jars/delta-storage-4.0.0.jar"
python -m pytest -q
```

M1 local execution on 2026-12-25: `5 passed in 176.79s` (Python 3.12, Java 21,
Spark 4.0.1 / Delta 4.0.0). See [M1 evidence](docs/m1-evidence.md).

M2 local execution: `8 passed in 194.72s`. See [M2 execution evidence](docs/m2-evidence.md).
M3 focused local execution: `3 passed in 38.26s`; combined regression: `11 passed in 383.98s`. See [M3 execution evidence](docs/m3-evidence.md).
Local tests use Spark's text streaming source, Delta managed tables and
checkpoints, M2 DataFrame transformations, XGBoost and a local MLflow registry.
They do **not** emulate Databricks Auto Loader, Unity Catalog, Lakeflow, Jobs,
Model Serving or S3.
M4 focused offline tests: `PYTHONPATH=src python -m unittest discover -s tests -p test_m4.py -v`
(13 passed after the citation-schema fix); search and LLM are mocked. See [M4 evidence](docs/m4-evidence.md).

M5 combined focused local execution: `PYTHONPATH=src python -m unittest discover -s tests -p 'test_m[45].py' -v` (20 passed).
See [M5 evidence](docs/m5-evidence.md) for the owner-reported Databricks deployment/redeployment and cleanup. Local YAML parsing alone is not a Databricks bundle deployment test.

## Documentation

- [ELI5 engineering walkthrough (start here)](docs/eli5-guide.md)

- [M5 bundle deployment, acceptance and cleanup](docs/m5-acceptance.md)
- [M5 execution evidence](docs/m5-evidence.md)

- [M4 setup, evaluation and cleanup](docs/m4-acceptance.md)
- [M4 execution evidence](docs/m4-evidence.md)

- [M3 training, registry and serving](docs/m3-acceptance.md)
- [M3 execution evidence](docs/m3-evidence.md)
- [M2 setup, job tests and repair](docs/m2-acceptance.md)
- [M2 execution evidence](docs/m2-evidence.md)
- [M1 setup, acceptance and cleanup](docs/m1-acceptance.md)
- [v0.1 evidence](docs/evidence.md) (historical baseline, not M1 evidence)
- [v0.1 architecture](docs/architecture.md)
- [v0.1 version notes](docs/versions/v0.1.md)
