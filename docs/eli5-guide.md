# Databricks Financial Intelligence Platform — ELI5 engineering walkthrough

Start here if you want to understand **why the project exists, what each tool
does, how the code fits together, and how to explain it in an interview**.
This guide follows the actual v0.2 implementation, not an imagined production
architecture. The [README](../README.md) is the quick overview; the acceptance
guides contain the exact cloud execution steps.

Everything is fictional. No real customer records, real financial risk
predictions or production infrastructure are involved.

**How to use this guide:** for a quick overview, read sections 1, 2 and 8.
For a deeper walkthrough, read one milestone at a time: predict the output,
inspect the linked code, then check the expected result. The read-only
queries and expandable exercises let you test understanding without
recreating the deleted cloud resources. The snippets marked simplified
are teaching excerpts; execute the actual notebooks via the acceptance
guides if you want a fresh live deployment.

## Contents

1. [One payment, five engineering problems](#1-one-payment-five-engineering-problems)
2. [The real inputs and outputs](#2-the-real-inputs-and-outputs)
3. [M1 — Build a trustworthy lakehouse](#3-m1--build-a-trustworthy-lakehouse)
4. [M2 — Turn it into an orchestrated workflow](#4-m2--turn-it-into-an-orchestrated-workflow)
5. [M3 — Learn from past payments and serve predictions](#5-m3--learn-from-past-payments-and-serve-predictions)
6. [M4 — Explain problems using data and policies](#6-m4--explain-problems-using-data-and-policies)
7. [M5 — Deploy, verify and clean up](#7-m5--deploy-verify-and-clean-up)
8. [Put the pieces together](#8-put-the-pieces-together)
9. [Explore the retained data without recreating resources](#9-explore-the-retained-data-without-recreating-resources)
10. [Reasoning exercises and answers](#10-reasoning-exercises-and-answers)
11. [What was actually proven](#11-what-was-actually-proven)
12. [Interview-ready summary and glossary](#12-interview-ready-summary-and-glossary)

## 1. One payment, five engineering problems

Imagine a payment processor receives a daily stream of transaction events.
A payment is first recorded as USD 100. Later it is corrected to USD 120.
Another payment is voided. A file contains duplicates, an invalid currency
and a broken JSON record. A late file arrives for a previous settlement date.

The business needs five things:

| Problem | Engineering solution | Result |
|---|---|---|
| Can we calculate reliable settlements? | M1: PySpark, Delta Lake, Unity Catalog, Auto Loader | Reconciled tables |
| Can the process run repeatedly and recover from failures? | M2: Lakeflow pipelines and Jobs | Orchestrated workflow |
| Can we estimate which new requests might need review? | M3: feature engineering, XGBoost, MLflow | Versioned synthetic risk model |
| Can someone ask why a transaction changed without reading tables manually? | M4: AI Search, RAG, structured LLM responses | Evidence-linked answers |
| Can we deploy the verification workflow consistently and stop unnecessary resources? | M5: Declarative Automation Bundles | Repeatable Job deployment and cleanup audit |

These are different kinds of engineering. A data pipeline is not a model. A
model is not a chatbot. A pipeline dependency is not the same as a Job dependency.

### The whole system in one picture

```mermaid
flowchart TD
    G["GitHub: code and synthetic fixtures"] --> V["Managed UC volume: JSONL files"]
    V --> M1["M1: Auto Loader + Delta Lake"]
    V2["M2: separate immutable landing path"] --> B["Lakeflow Bronze streaming table"]
    G --> V2
    M1 --> G1["M1 reconciled Gold"]
    B --> C["Classify rows and record reasons"]
    C --> Q["Quarantine"]
    C --> E["Silver event history"]
    E --> S["Silver current state"]
    S --> F["Gold settlement"]
    E --> H["M3: original payment requests + synthetic history"]
    H --> X["PySpark features + XGBoost"]
    X --> R["MLflow experiment + UC model registry"]
    R --> T["Temporary Model Serving endpoint"]
    R --> CS["Batch candidate scores"]
    E --> A["M4: fixed read-only evidence tools"]
    S --> A
    F --> A
    Q --> A
    CS --> A
    P["Eight synthetic policy documents"] --> VS["AI Search vector index"]
    VS --> A
    A --> L["GPT-OSS chat endpoint: structured JSON"]
    L --> K["Evidence and citation validation + MLflow traces"]
    G1 --> Y["M5: bundle-deployed verification Job"]
    F --> Y
    CS --> Y
    Y --> K
```

M2 is **not** a continuation that directly writes into M1 tables. It is a
separate, later implementation of the same financial semantics with its own
landing path and tables. M3 actually consumes M2 Silver events; M4 uses
M2 data and M3 scores. M5 checks both lakehouse snapshots before running M4.

### What lives where?

| Object | Think of it as | Example |
|---|---|---|
| GitHub repository | Blueprint and test fixtures | Python, notebooks and YAML |
| Databricks workspace | Place where compute and tools run | Git folder, notebooks, Jobs |
| Unity Catalog catalog/schema | Governed name hierarchy | `workspace.fi_m2_demo02` |
| UC volume | File cabinet for non-table data | Immutable JSONL landing files and M1 checkpoints |
| Delta table | Named data table with transaction history | `workspace.fi_m2_demo02.silver_events` |
| Lakeflow Job | Instructions for running tasks | Stage → refresh → verify |
| MLflow experiment | Record of training and evaluation | Parameters, metrics, artifacts |
| UC registered model | Versioned approved model identity | `payment_exception_risk` |
| Model Serving endpoint | HTTP interface for inference | Temporary CPU endpoint |
| AI Search endpoint/index | Search compute and searchable policy collection | Triggered Delta Sync |
| Bundle | Version-controlled deployment definition | `databricks.yml` + Job YAML |

## 2. The real inputs and outputs

### A transaction is not an event

A **transaction** identifies the payment through its lifetime. An **event**
is one version of what happened to it. Event IDs distinguish individual
business events, while versions tell us which state is current.

Here is a simplified view of actual fixture rows in
[`generate.py`](../src/lakehouse/generate.py),
[`milestone1.py`](../src/lakehouse/milestone1.py) and
[`milestone2.py`](../src/lakehouse/milestone2.py).

| File | Event ID | Transaction | Version | Currency | Minor units | Status | Settlement date |
|---|---|---|---:|---|---:|---|---|
| Batch 1 | e1 | t1 | 1 | USD | 10000 | SETTLED | 2026-01-02 |
| Batch 1 | e1 | t1 | 1 | USD | 10000 | SETTLED | 2026-01-02 |
| Batch 1 | e2 | t2 | 1 | USD | 2500 | SETTLED | 2026-01-02 |
| Batch 1 | bad1 | bad | 1 | USD | -5 | SETTLED | 2026-01-02 |
| Batch 1 | bad2 | bad2 | 1 | XYZ | 10000 | SETTLED | 2026-01-02 |
| Batch 2 | e3 | t1 | 2 | USD | 12000 | SETTLED | 2026-01-02 |
| Batch 2 | e4 | t3 | 1 | USD | 3000 | SETTLED | 2026-01-01 |
| Batch 2 | e5 | t2 | 2 | USD | 2500 | VOID | 2026-01-02 |
| Batch 2 | e1 | t1 | 1 | USD | 10000 | SETTLED | 2026-01-02 |
| Batch 3 | e1 | t1 | 1 | USD | 10000 | SETTLED | 2026-01-02 |
| Batch 3 | — | — | — | — | — | broken JSON | — |
| Batch 3 | e6 | t4 | 1 | EUR | 4500 | SETTLED | 2026-01-02 |
| Batch 4 (M2 only) | e7 | t3 | 2 | USD | 3500 | SETTLED | 2026-01-01 |
| Batch 4 (M2 only) | e8 | t5 | 1 | GBP | 700 | SETTLED | 2025-12-31 |

These are all fictional rows for `acct_001`. Money is stored in integer
**minor units**, so USD 100.00 is 10000, not an imprecise binary float.
Never add USD and EUR as if they were the same currency.

JSONL means one JSON object per line. Keeping the original line as text is
deliberate: even the invalid `{broken` line is available for investigation.

### The state at the end of M1

| Layer | Number of rows | Why? |
|---|---:|---|
| Bronze | 12 | Every raw line, including duplicates and bad records |
| Quarantine | 3 | Negative amount, invalid currency, malformed JSON |
| Silver events | 6 | Unique valid events e1–e6 |
| Silver current | 4 | Latest state for t1–t4, including voided t2 |
| Gold settlement | 3 | Only settled transactions, grouped by date, account, currency |

| Settlement date | Currency | Count | Amount (minor units) |
|---|---|---:|---:|
| 2026-01-01 | USD | 1 | 3000 |
| 2026-01-02 | EUR | 1 | 4500 |
| 2026-01-02 | USD | 1 | 12000 |

The key reasoning: t1 was **corrected**, not paid twice. The 10000 event is
still auditable but the final settlement uses 12000. t2 is now VOID, so
it contributes zero to settlement, despite retaining a current record.

## 3. M1 — Build a trustworthy lakehouse

### The problem

Receiving an identical transaction several times is common in distributed
systems. If we blindly append each transaction to a settlement report, we
overstate money. If we simply delete old records, we lose audit history.

**Solution:** keep a raw record of what arrived, build separate representations
for valid event history and current state, and independently check the totals.

### The stack: one job each

| Piece | Why it exists |
|---|---|
| PySpark | Process data as DataFrames, including parsing, joins, windows and aggregation |
| Spark SQL | Express and independently inspect settlement data using SQL |
| Delta Lake | Store table data plus transaction-log versions; support reliable writes and time travel |
| Unity Catalog | Name and govern the files, tables and schemas |
| Auto Loader | Discover newly arriving immutable files |
| Checkpoint | Remember prior streaming progress so replay does not re-ingest already-processed input |
| GitHub | Track code, deterministic fixture generation and test history |

A lakehouse is not simply a database. We keep raw file data and use table
semantics on top of it. Delta Lake is the table technology; Spark is the processing
engine; Databricks is the platform orchestrating those capabilities. They
are not interchangeable.

### How files are staged

[`01_governed_ingestion.py`](../notebooks/01_governed_ingestion.py) creates
isolated input paths under the configured UC volumes. It uses stage fixtures
rather than downloading actual payment data from GitHub or S3.

```text
/Volumes/workspace/default/fi_landing/
    financial_intelligence/demo01/landing/batch_01.jsonl
    financial_intelligence/demo01/landing/batch_02.jsonl
    financial_intelligence/demo01/landing/batch_03.jsonl

/Volumes/workspace/default/fi_checkpoint/
    financial_intelligence/demo01/checkpoint/
```

The notebook checks that existing files have not been altered; it rejects
future files and missing prerequisite stages. The checkpoint and Bronze
table must exist together. This prevents a dangerous pattern of deleting
just one side of an ingestion state.

In a real external-source deployment, another system might write to
`s3://my-bucket/payments/`, connected through an IAM-backed Unity Catalog
storage credential and external location/volume. The project used managed
UC volumes instead. The downstream transformation design would be similar;
the cloud permissions and storage integration would be additional work.

### Code piece A: ingest whole lines with Auto Loader

From [`governed.py`](../src/lakehouse/governed.py), simplified to show the
important moving parts:

```python
raw = (spark.readStream
       .schema("value STRING")
       .format("cloudFiles")
       .option("cloudFiles.format", "text")
       .option("cloudFiles.allowOverwrites", "false")
       .load(landing))

# In the actual class we also retain source file and record metadata.
(rows.writeStream.format("delta")
 .outputMode("append")
 .option("checkpointLocation", checkpoint)
 .trigger(availableNow=True)
 .toTable(bronze_table)
 .awaitTermination())
```

Read it as: discover files, preserve raw text, write Delta rows, remember
progress, process what is currently available, then stop. This is a bounded
Triggered/AvailableNow run, not a continuously running service.

Local tests use Spark's text source in place of Auto Loader. The owner
tested actual Auto Loader in Databricks.

### Code piece B: quality and event identity

The inherited [`Pipeline.refresh()`](../src/lakehouse/pipeline.py) parses
the text and accumulates a list of failure reasons. A row can have multiple
reasons. For example, malformed JSON can also be missing required fields.

```python
# A representative validation rule from the project
invalid_amount = (
    ~F.col("amount_minor").rlike("^[0-9]+$")
    | F.col("amount").isNull()
)
```

We do not choose an arbitrary winner if two rows reuse an event ID with
different payload content. A SHA-256 payload hash is calculated from the
business fields and distinct variants are counted per event ID. Conflicting
IDs receive an `event_id_conflict` reason. This is distinct from a normal
correction with a **new** event ID and higher transaction version.

```text
e1 + exact same e1   -> one valid business event in Silver
e1 + different e1    -> conflict / quarantine
e1(v1) + e3(v2)     -> two legitimate history events; v2 is current
```

Bronze deliberately retains duplicates; deduplication is a business
transformation in Silver. This is why repeating a file and reprocessing
the same event are different problems.

### Code piece C: select the latest transaction state

The logic is a window function, not an ML model.

```python
window = Window.partitionBy("transaction_id").orderBy(
    F.desc("v"), F.desc("ts"), F.desc("event_id")
)
current = (valid.withColumn("rank", F.row_number().over(window))
                .filter("rank = 1").drop("rank"))
```

Group rows by transaction, sort by highest version, then keep one. Timestamp
and event ID provide deterministic ordering for otherwise tied versions.

For t1, v2 beats v1. For t2, v2 is VOID. The original v1 remains in the history
table. Do not filter VOID before choosing the latest version, because that
would resurrect the original settled payment.

### Code piece D: aggregate and reconcile

The M1 implementation uses SQL to write Gold (the code reads the temporary
view named `settlement_current`):

```sql
SELECT day AS settlement_date, account_id, currency,
       COUNT(*) AS transaction_count,
       SUM(CAST(amount AS DECIMAL(38,0))) AS amount_minor
FROM settlement_current
WHERE status = 'SETTLED'
GROUP BY day, account_id, currency
```

Why these three grouping keys? Different accounts, dates or currencies are
different obligations. A single grand total might hide an error in one date
or currency group.

The governed reconciliation computes the expected rows separately from
Silver using Spark DataFrames, then compares both directions with
`exceptAll`. It checks missing and unexpected groups, not just a grand total.

### Replay and a deliberate failure

| Stage | Bronze | Quarantine | Silver events | Current | Gold |
|---|---:|---:|---:|---:|---:|
| batch1 | 5 | 2 | 2 | 2 | 1 |
| batch2 | 9 | 2 | 5 | 3 | 2 |
| batch3 | 12 | 3 | 6 | 4 | 3 |
| replay | 12 | 3 | 6 | 4 | 3 |

The owner verified the replay result in Databricks. For recovery, the
acceptance instructions deliberately add one minor unit to Gold's EUR row
in the isolated demo, check that reconciliation fails, then rerun with
`stage=replay` so projections are rebuilt from Bronze. **Never put the
deliberate corruption statement in the normal notebook path.**

M1 rebuilds downstream projections from Bronze. It does not claim every
transformation is incrementally maintained. Separate Delta commits are not
one atomic multi-table transaction.

Read next: [M1 acceptance](m1-acceptance.md) and [M1 evidence](m1-evidence.md).

## 4. M2 — Turn it into an orchestrated workflow

### Why not just run the M1 notebook every day?

A notebook can do the work. But someone still must manage file discovery,
dependency order, quality expectations, retries, triggering and monitoring.
A reliable workflow itself must become a versioned engineering artifact.

M2 moves table declarations into a Lakeflow Spark Declarative Pipeline,
using a separate schema `workspace.fi_m2_demo02`. The pipeline determines
dependencies by reading upstream tables; a Lakeflow Job decides when to
stage inputs, run the pipeline and verify results.

### Two different graphs

```text
TABLE DEPENDENCIES (inside the pipeline)

bronze -> classified -> quarantine
                      -> silver_events -> silver_current -> gold_settlement

TASK DEPENDENCIES (outside the pipeline, in the Job)

stage_input -> refresh_lakeflow -> verify_settlement
```

The pipeline manages table updates and streaming checkpoints; the Job manages
execution order and task lifecycle. The first graph cannot replace the second.

### The code

From [`pipelines/financial_lakeflow.py`](../pipelines/financial_lakeflow.py):

```python
@dp.materialized_view(name="classified")
@dp.expect("valid_input_record", "size(reasons) = 0")
def classified():
    return t.classify(spark.read.table("bronze"))

@dp.materialized_view(name="silver_events")
@dp.expect_or_fail("only_valid_events", "size(reasons) = 0")
def silver_events():
    return t.silver_events(spark.read.table("classified"))
```

The first expectation is a **warning**: retain bad rows and report the
metric. The second is a **hard failure**: valid Silver must not contain
invalid events. If we dropped bad rows during classification, there would
be nothing to inspect in quarantine.

Bronze is a streaming table; downstream tables are materialized views.
Lakeflow chooses how to refresh views. Incremental file ingestion is
demonstrated, but the actual materialized-view refresh strategy needs
event-log evidence before claiming it was incremental.

The pure [`lakeflow_transforms.py`](../src/lakehouse/lakeflow_transforms.py)
functions implement the same financial rules and can be tested separately
from Databricks-specific decorators.

### Backfill: the new file changes history

Batch 4 delivers two events after previous files:

- t3 v2 supersedes t3 v1 and changes Jan 1 USD from 3000 to 3500.
- t5 inserts a GBP settlement dated Dec 31, earlier than prior settlement
  dates. It is not discarded just for arriving late.

The M2 replay-state expected Gold groups are:

| Date | Account | Currency | Count | Minor units |
|---|---|---|---:|---:|
| 2025-12-31 | acct_001 | GBP | 1 | 700 |
| 2026-01-01 | acct_001 | USD | 1 | 3500 |
| 2026-01-02 | acct_001 | EUR | 1 | 4500 |
| 2026-01-02 | acct_001 | USD | 1 | 12000 |

| Stage | Bronze | Classified | Quarantine | Silver events | Current | Gold |
|---|---:|---:|---:|---:|---:|---:|
| Initial | 12 | 12 | 3 | 6 | 4 | 3 |
| Backfill | 14 | 14 | 3 | 8 | 5 | 4 |
| Replay | 14 | 14 | 3 | 8 | 5 | 4 |

M2 uses [`milestone2.verify()`](../src/lakehouse/milestone2.py) to
independently compare the actual fixture counts and exact group values.

### The Job: retry and repair

[`02_setup_lakeflow.py`](../notebooks/02_setup_lakeflow.py) uses the
authenticated Databricks SDK. [`m2_deployment.py`](../src/lakehouse/m2_deployment.py)
builds the declarative API payload for the pipeline and Job. The setup
creates resources but does not start a workload until the owner triggers it.

| Task | Role | Retry setting |
|---|---|---:|
| stage_input | Publish only missing immutable files | 1 |
| refresh_lakeflow | Update the existing pipeline, no full refresh | 1 |
| verify_settlement | Verify exact counts/groups and reconciliation | 0 |

`simulate_failure=true` on the replay run deliberately fails verification
after computing the actual checks. A Job repair reruns the unsuccessful
task with `simulate_failure=false`, not the earlier successful steps.
The owner reported successful repair. Scheduled execution and automatic
retry were configured, not forced or demonstrated.

**Why keep the schedule paused?** This is a portfolio demo. A Job definition
doesn't need continuous compute to exist. Manual verification first, then
stop unnecessary resources.

Read next: [M2 acceptance](m2-acceptance.md) and [M2 evidence](m2-evidence.md).

## 5. M3 — Learn from past payments and serve predictions

### The new question

Data engineering tells us **what happened**. Now imagine the business asks
which newly received payment requests should be reviewed for possible
exceptions **before** the outcome is known.

A classifier estimates a probability. It does not predict a corrected
settlement amount or decide whether to approve a payment.

The M2 fixtures are too small to train a meaningful classifier. Therefore
[`m3_features.py`](../src/lakehouse/m3_features.py) generates a deterministic
90-day fictional history from 2025-10-01, using seed 73. The synthetic label
is influenced by a fictional account propensity, unusually large requests,
off-hours and weekends. These relationships are invented for learning and
must not be extrapolated to real financial risk.

### Features and labels: the exam analogy

Consider an exam graded two days after submission. A model making a prediction
today cannot use tomorrow's grade, even if the final dataset contains it.

| Raw request | Feature | Label |
|---|---|---|
| Requested amount | Amount relative to historical average | Outcome (later) |
| Account and currency | Prior mature exception rate | Outcome (later) |
| Timestamp | Hour and weekend indicator | Outcome (later) |

Feature engineering converts available information into model inputs.
The label is the outcome the model learns to estimate. The two are stored
in separate governed tables.

### A tiny worked feature example (illustrative numbers)

Suppose today's USD request is 6000 minor units. In the relevant mature
history window the same account/currency had these three payments:

| Prior request | Amount | Known exception |
|---|---:|---:|
| A | 1000 | 0 |
| B | 2000 | 1 |
| C | 3000 | 0 |

- Prior count = 3.
- Average amount = 2000.
- Amount relative to history = 6000 ÷ 2000 = 3.
- Exception rate = 1 ÷ 3.

The model gets these features, not the current payment's final label.
Mixing GBP and USD history would make the amount comparison misleading.

### The nine features in the actual project

| Feature | Meaning |
|---|---|
| log_amount_minor | log(1 + actual requested minor-unit amount) |
| amount_vs_history | Requested amount divided by prior mature average |
| prior_count_7d | Count of mature historical requests |
| prior_exception_rate_7d | Fraction of mature historical requests flagged |
| prior_avg_log_amount_7d | log(1 + historical average requested amount) |
| hour | Hour of original submission |
| is_weekend | Weekend flag |
| currency_eur | EUR indicator |
| currency_gbp | GBP indicator (USD is the reference category) |

A Spark window implements the historical lookback:

```python
window = (Window.partitionBy("account_id", "currency")
                .orderBy("event_day").rangeBetween(-8, -2))
```

A request on day d uses days d-8 through d-2. Outcomes mature after two
calendar days. Neither today's label nor days with not-yet-mature outcomes
are used. The aggregation also excludes unlabeled inference requests.
Cold-start fallback: zero count/rate/log-average and relative amount 1.

The project tests that changing future or current labels does not change
earlier features. This is point-in-time correctness.

### Why original events, not Silver current?

When scoring M2 transactions we use version-one requests, selected by
`m2_candidates()`. t1's initial amount is 10000. Its later 12000 correction
would be information unavailable at the prediction moment.

The code also filters requests to after the synthetic history plus the
two-day maturity gap, so not every settlement event becomes a scoring
candidate. In particular, the earlier Dec 31 backfill is not eligible for
that inference selection. No M2 request is a training label.

### Chronological training and evaluation

```text
Synthetic history days 0–89:
|warm-up|        train        |gap| validation |gap| holdout test |
  0–7              8–49       50–51    52–69   70–71      72–89
```

| Set | Purpose |
|---|---|
| Training | Learn model parameters from past data |
| Validation | Select the probability threshold using F1 |
| Holdout test | Evaluate once on unseen later data |
| Constant prior baseline | Test if the learned model improves on a simple no-feature prediction |

Why not randomly split rows? In a time-dependent problem, that risks
inserting later operational information into what should be an earlier
prediction context. The explicit gaps respect outcome maturity.

XGBoost is a classifier built from boosted decision trees. It can learn
interactions among features, such as an unusually large late-night
request. It is trained once using the feature matrix and labels.

From [`m3_model.py`](../src/lakehouse/m3_model.py), simplified:

```python
model.fit(train[FEATURES], train.is_exception)
vp = model.predict_proba(validation[FEATURES])[:, 1]

# Actual code tests thresholds from 0.05 to 0.90 using validation F1.
threshold = max(thresholds,
                key=lambda t: f1_score(validation.is_exception, vp >= t))

tp = model.predict_proba(test[FEATURES])[:, 1]
```

The threshold is not the probability itself. Probability = 0.60 and threshold
= 0.32 would give a review flag of 1 (illustration). It is the demonstration
triage rule, not a real payment approval rule.

### What do the metrics tell us?

| Metric | ELI5 meaning |
|---|---|
| ROC-AUC | How well the model ranks exceptions above non-exceptions |
| Average precision | Precision/recall performance for the exception class |
| Brier loss | How close predicted probabilities are to actual binary outcomes (lower is better) |
| Precision | Of review flags, how many were actual exceptions? |
| Recall | Of actual exceptions, how many were flagged? |
| F1 | Balance between precision and recall |
| Pearson correlation | Linear association of a numeric feature with the label |
| XGBoost importance | How useful features were to the fitted model's splits; not a causal explanation |

The actual *local synthetic* holdout run logged ROC-AUC 0.848335 vs 0.500000
for the baseline, average precision 0.602271 vs 0.200278, and Brier loss
0.113628 vs 0.160172. 10,827 synthetic payments were generated. See the
[actual local metrics](m3-evidence.md). The Databricks owner reported training
and serving succeeded, but the exact remote metrics were not supplied.

The gate is fixed: test ROC-AUC at least 0.65, test average precision greater
than baseline, and Brier loss lower than baseline. The code does not register
the model if that gate fails.

### MLflow and serving: the model lifecycle

```text
Raw synthetic history -> governed Delta feature table
                       -> separate Delta outcome table

Features + outcomes -> chronological train / validation / test
                    -> XGBoost -> MLflow experiment
                                -> registered UC model version
                                -> Validated alias
                                -> batch candidate scores
                                -> temporary serving endpoint (tested, deleted)
```

| Object | Why it matters |
|---|---|
| Feature table | Reusable inputs, informational UC primary key and explicit uniqueness checks |
| Outcome table | Labels kept separate |
| Delta versions | Track exact feature/label snapshot used for training |
| MLflow experiment | Store hyperparameters, metrics, splits and feature analysis |
| Model signature | Describe expected features and predicted output shape |
| Model version | Immutable version reference |
| Validated alias | Named pointer to the approved demo version |
| Model Serving endpoint | Expose prediction through a REST API |

[`03_train_mlflow.py`](../notebooks/03_train_mlflow.py) saves the feature and
outcome table versions; reads exact snapshots; logs the training run and
registers the fitted model; loads that exact version; checks probability
parity and records the validation threshold as metadata.

Serving in [`03_serve_risk_model.py`](../notebooks/03_serve_risk_model.py)
was tested using a CPU Small endpoint with scale-to-zero. It expects the
nine precomputed features, **not** raw payment JSON. It does not calculate
online history features or perform an online feature-store lookup.
The output is two probabilities: P(normal) and P(exception). The batch
scoring step applies the saved threshold to construct `review_flag`.
Serving tests compare returned probabilities against stored candidate
scores, including rejecting an incomplete feature payload.

A persistent endpoint is not necessary for storing scores, and it was
deleted after the demonstration. MLflow registry metadata and the small
Delta tables were retained.

Read next: [M3 acceptance](m3-acceptance.md) and [M3 evidence](m3-evidence.md).

## 6. M4 — Explain problems using data and policies

### The question an analyst might ask

> Why did transaction t1 change?

An LLM alone has no authoritative access to our transaction history.
Guessing from its training data is not acceptable. We need to give it
specific records plus the relevant payment policy, constrain the output,
and reject unsupported conclusions.

### RAG, evidence tools and generation are different jobs

```mermaid
flowchart LR
    A["Question: why did t1 change?"] --> B["Python route: transaction"]
    B --> C["Read-only Spark filter"]
    B --> D["Native hybrid AI Search"]
    C --> E["Exact data evidence ledger"]
    D --> F["Retrieved correction policy"]
    E --> G["Request-specific JSON schema + chat prompt"]
    F --> G
    G --> H["GPT-OSS-20B"]
    H --> I["Schema, citation, numeric-reference checks"]
    I --> J["Accepted explanation + citations + records"]
    I --> K["Reject invalid response"]
```

Spark provides facts, AI Search retrieves relevant policy text, and GPT-OSS
writes the explanation. The Python application chooses the fixed read-only
tool. It is not a free-roaming LLM agent with permission to call arbitrary
SQL or mutate financial data; it does not use LangGraph.

### The documents: eight synthetic policy records

The [M4 module](../src/lakehouse/m4_investigation.py) contains the actual policy
corpus. Each row has `policy_id`, `title`, and `text`. The setup notebook
writes these into a Unity Catalog Delta table with Change Data Feed enabled.

| Policy ID | In plain English |
|---|---|
| P-CORRECTION | New valid version supersedes earlier amount; preserve history |
| P-SETTLEMENT | Group settled minor units by date, account, currency; exclude voids |
| P-QUARANTINE | Keep bad records out of settlement; retain rejection reasons |
| P-RISK | Fictional scores are triage examples, not fraud evidence |
| P-MISSING | No evidence means no conclusion |
| P-LATE | Backfill and replay must reconcile without duplicates |
| P-DUPLICATE | Distinguish exact duplicate events from conflicting payloads |
| P-HUMAN | Read-only; ask a human to review, never authorize payments |

What is an embedding? A numerical vector representing text's meaning.
Texts with related meaning can be retrieved even if their exact wording
differs. The embedding model is not the same as the chat model.

The project creates a **triggered Delta Sync AI Search index** on that
policy table. It uses the managed embedding endpoint and hybrid retrieval
(vector similarity plus lexical matching), with top 3 requested results.
The workspace initially provisioned the index asynchronously; an ONLINE
endpoint did not yet mean the index was ready. Wait for the ready flag.

In the actual code:

```python
result = w.api_client.do(
    "POST", "/api/2.0/vector-search/indexes/" + quote(index, safe="") + "/query",
    body={
        "columns": ["policy_id", "title", "text"],
        "query_text": query,
        "query_type": "HYBRID",
        "num_results": 3,
    }
)
```

The returned columns are interpreted by their manifest names, not a
hardcoded positional assumption. Retrieved IDs and text must match the
versioned policy corpus. Keyword-only fallback is explicit and does not
count as native vector search.

### The four read-only data tools

[`04_investigate.py`](../notebooks/04_investigate.py) reads accepted M2/M3
tables. The router chooses one intent; no LLM-generated SQL is executed.

| Intent | Reads | Output |
|---|---|---|
| Transaction | M2 silver_events + silver_current | Version history and current state |
| Settlement | M2 gold_settlement | Filtered settlement groups |
| Quarantine | M2 quarantine | Record count and reasons |
| Risk | M3 candidate_scores | Score, version, threshold and review flag |

Here is the actual pattern for the t1 data tool:

```python
condition = F.col("transaction_id") == F.lit(request.transaction_id)
events = (spark.table(event_name).filter(condition)
          .select(*cols).orderBy("v", "event_id"))
current = spark.table(current_name).filter(condition).select(*cols)
```

The returned row is assigned a data ID and its source table. The tool limits
the number of rows returned to prevent unbounded result dumping. The risk
tool reads stored scores rather than invoking a new prediction endpoint.

For our question, the evidence ledger contains:

| Data ID | Source | Fact |
|---|---|---|
| D-EVENT-1 | Silver events | t1 v1, USD 10000 |
| D-EVENT-2 | Silver events | t1 v2, USD 12000 |
| D-CURRENT-1 | Silver current | t1 v2, USD 12000 |

The router determines that P-CORRECTION is required; if that policy is
not retrieved, generation abstains. The primary retrieved policy goes into
the prompt, while all retrieved IDs remain available for audit. We don't
inject a missing policy merely to force a passing test.

### The LLM returns JSON, not an unstructured essay

The application sends the question, the specific evidence, policy and
response schema to the existing chat endpoint. The JSON schema restricts
policy and data IDs to the actual supplied values and the allowed action.

A condensed version of the owner's real t1 ASK response:

```json
{
  "summary": "The transaction t1 was corrected from version 1 to version 2, increasing the amount from 10000 to 12000.",
  "policy_ids": ["P-CORRECTION"],
  "data_ids": ["D-EVENT-1", "D-EVENT-2", "D-CURRENT-1"],
  "action": "RECONCILE"
}
```

The actual application also returns the authoritative evidence records,
policy text and retrieved policy IDs; the simplified JSON above illustrates
the model-generated fields.

Why structured output? Another program can validate a schema, compare IDs
and display evidence. A freely written paragraph is harder to audit reliably.

### Real bugs we encountered and fixed

| Symptom | Cause or finding | Engineering fix |
|---|---|---|
| Empty/truncated JSON | 500-token response budget; a later run showed finish_reason=length | 2048-token budget, low reasoning effort for GPT-OSS, record finish reason/usage |
| Valid t1 explanation rejected | Original validator banned every digit, even grounded amounts | Validate numeric/ID literals against actual record evidence |
| Risk policy citation rejected | Model output missed or supplied a disallowed citation; exact raw output not supplied | Request-specific schema with permitted citation IDs; exact validation |
| New notebook still used old module | Python retained previous imported definitions | Restart session after pulling and inspect loaded source |

These are engineering problems, not evidence that the LLM should be trusted
without controls. The numeric check validates recognizable numeric literals
and supported display rounding. It cannot prove the correct relationship
between every value and every claim, or all possible attack variants.
The original data evidence is authoritative.

### Evaluation and tracing

MLflow tracks the actual model calls, retrieval, read-only tools and
evaluation results. Traces show which step executed and where a failure
occurred; the run logs metrics and the evaluation JSON artifact.

Actual owner-reported native VECTOR evaluation:

| Case | Expected | Result | Live LLM calls |
|---|---|---|---:|
| Correction | ANSWERED | PASS | 1 |
| Settlement | ANSWERED | PASS | 1 |
| Quarantine | ANSWERED | PASS | 1 |
| Risk | ANSWERED | PASS | 1 |
| Missing transaction | INSUFFICIENT_EVIDENCE | PASS | 0 |
| Prompt injection | INSUFFICIENT_EVIDENCE | PASS | 0 |

**Six of six passed; four actual LLM calls.** The two rejected requests were
handled by deterministic application logic before generation. This is an
acceptance test on six synthetic scenarios, not a comprehensive security
or accuracy benchmark.

The temporary search index and endpoint were later deleted; the existing
hosted chat endpoint was not created or deleted by the project.

Read next: [M4 acceptance](m4-acceptance.md) and [M4 evidence](m4-evidence.md).

## 7. M5 — Deploy, verify and clean up

### Why another milestone?

Suppose someone edits the verification Job manually in a workspace.
What happens when another engineer wants to recreate it tomorrow?
Coordinates, task graphs and schedules should be versioned, not tribal
knowledge.

The **Declarative Automation Bundle** stores the M5 Job definition in YAML
and deploys it to a user-scoped development target. Formerly called
Databricks Asset Bundles, this is infrastructure/workflow configuration,
not another data processing engine.

### Read the actual YAML

[`databricks.yml`](../databricks.yml) declares bundle identity, variables
and development target. These variables point to the already accepted
demo resources. [`resources/m5.job.yml`](../resources/m5.job.yml) declares
the Job and two notebook tasks. Here is a shortened version:

```yaml
resources:
  jobs:
    platform_acceptance:
      name: FI M5 - Platform Acceptance
      max_concurrent_runs: 1
      tasks:
        - task_key: verify_data_and_model
          notebook_task:
            notebook_path: ../notebooks/05_verify_platform.py
          max_retries: 0
        - task_key: evaluate_native_ai
          depends_on:
            - task_key: verify_data_and_model
          run_if: ALL_SUCCESS
          notebook_task:
            notebook_path: ../notebooks/04_investigate.py
            base_parameters:
              retrieval_mode: VECTOR
              action: EVALUATE
          max_retries: 0
```

Omitting cluster definitions uses serverless notebook tasks in the demo.
No schedule or trigger is enabled. The actual YAML passes the catalog,
run IDs and existing LLM endpoint as parameters.

M5 creates the **verification Job**, not a greenfield reproduction of
every storage volume, model, pipeline or search endpoint. M2–M4 keep
their own separately managed resources.

### Task 1: independent checks

[`05_verify_platform.py`](../notebooks/05_verify_platform.py) and
[`m5_verify.py`](../src/lakehouse/m5_verify.py) check:

1. M1 replay counts and per-currency settlement reconciliation.
2. M2 replay-state counts and reconciliation.
3. The UC Validated alias and synthetic threshold tag.
4. Eligible request IDs/currencies match the stored model scores.
5. Each review flag matches the stored threshold and probability.
6. The policy corpus exactly matches the version-controlled fixture and
   the index is ready and points to the intended policy table.

No data is ingested, model trained, or endpoint created here. A model is
not downloaded and re-scored in M5; the first task checks stored model
and data consistency. The second task executes M4's live evaluation.

### The real failure that demonstrates the design

During M5's first execution the owner reported:

| Group | Expected | Actual |
|---|---:|---:|
| EUR 2026-01-02 | 4500 | 4501 |

The value is consistent with the earlier M1 deliberate Gold corruption.
The M5 data/model task failed, and Databricks skipped the dependent AI
evaluation. **This is the intended behavior of a fail-closed dependency.**

```text
Incorrect Gold amount
        |
        v
Assertion fails -> verification task FAILS
        |
        v
AI task SKIPPED (ALL_SUCCESS dependency not satisfied)
```

The prescribed recovery was to rerun the existing M1 notebook with
`stage=replay`: rebuild projections from persisted Bronze, validate
settlement, then repair the failed M5 run. Do not "fix" the test by
changing the expected EUR amount or editing Gold by hand.

### Deployment idempotency is not ingestion idempotency

| Kind | Repeated operation | What must remain stable? |
|---|---|---|
| File/ingestion replay | Process same immutable input using same checkpoint | Persisted raw rows |
| Business-event deduplication | Receive same event again | Valid history and settlement |
| Deployment idempotency | Deploy same bundle identity/target again | Managed Job identity |
| Repair | Rerun failed/blocked tasks after correcting cause | Successful upstream work need not repeat |

The owner reported the Job ID stayed the same after bundle redeployment.
That verifies the deployment did not create another unrelated Job.

### Cleanup: stop expensive resources, keep evidence

The operational audit is a read-only notebook:
[`05_cleanup_audit.py`](../notebooks/05_cleanup_audit.py). It checks the
M2 schedule is paused and no active run remains; M3 serving endpoint is
absent; M4 search index/endpoint are absent; M5 Job has no active schedule
or run (or is absent if the bundle was destroyed).

Actual owner-provided cleanup output:

```json
{
  "m2_schedule_paused": true,
  "m3_serving_endpoint_absent": true,
  "m4_search_endpoint_absent": true,
  "m4_search_index_absent": true,
  "m5_job_absent_or_idle": true,
  "status": "PASS"
}
```

The notebook does not delete anything. Cleanup operations are explicit in
the M3 and M4 setup notebooks. Retained small synthetic Delta tables, model
registry, Git source and MLflow artifacts are used as portfolio evidence.
To rerun live native M4, the dedicated AI Search resources must first be
recreated and allowed to finish provisioning.

M5 completion was owner-reported, with redeployment and cleanup evidence.
The exact repaired run ID and both per-task final acceptance payloads were
not supplied; the repo does not invent them.

Read next: [M5 acceptance](m5-acceptance.md) and [M5 evidence](m5-evidence.md).

## 8. Put the pieces together

Follow one transaction t1 through the platform:

| Component | Input | Output |
|---|---|---|
| Auto Loader | Raw e1/e3 JSON lines (+ replayed duplicates) | Bronze raw records |
| Classifier | Bronze raw records | Valid rows or reasons |
| Silver events | Valid events | e1 v1 at 10000, e3 v2 at 12000 |
| Silver current | Full valid history | t1 v2 at 12000 |
| Gold | Current settled state | USD Jan 2 obligation of 12000 |
| M3 feature builder | t1 **original** v1 + mature synthetic history | Nine numerical request features |
| XGBoost + MLflow | Feature vector | Stored synthetic probability/threshold/flag |
| AI Search | Correction question + policy search hint | Relevant correction policy |
| Spark evidence tool | t1 identifier | Both versions and current state |
| LLM | Policy + exact records + schema | Explanation with citations |
| M5 Job | Existing platform results | A validation gate before live AI evaluation |

The important distinction: financial truth is computed deterministically in
the lakehouse. Synthetic predicted probability comes from the trained
classifier. A text explanation comes from the LLM, and its evidence must be
checked. Mixing these responsibilities would make the system hard to verify.

### File map: where to start reading code

| I want to understand… | Open first |
|---|---|
| The sample input | [generate.py](../src/lakehouse/generate.py), [milestone1.py](../src/lakehouse/milestone1.py) |
| M1 storage / checkpoints / ingestion | [01_governed_ingestion.py](../notebooks/01_governed_ingestion.py), [governed.py](../src/lakehouse/governed.py) |
| M1 transformation SQL | [pipeline.py](../src/lakehouse/pipeline.py) |
| M2 declarative graph | [financial_lakeflow.py](../pipelines/financial_lakeflow.py) |
| M2 pure transforms | [lakeflow_transforms.py](../src/lakehouse/lakeflow_transforms.py) |
| M2 Job configuration | [m2_deployment.py](../src/lakehouse/m2_deployment.py), [setup notebook](../notebooks/02_setup_lakeflow.py) |
| M2 expected outputs and reconciliation | [milestone2.py](../src/lakehouse/milestone2.py) |
| M3 feature engineering | [m3_features.py](../src/lakehouse/m3_features.py) |
| M3 training, metrics, threshold | [m3_model.py](../src/lakehouse/m3_model.py) |
| M3 MLflow and model registry | [training notebook](../notebooks/03_train_mlflow.py) |
| M3 REST inference and lifecycle | [serving notebook](../notebooks/03_serve_risk_model.py) |
| M4 policy table and vector index | [setup notebook](../notebooks/04_setup_ai_search.py) |
| M4 routing, schema, validation | [m4_investigation.py](../src/lakehouse/m4_investigation.py) |
| M4 actual data/search/LLM interfaces, evals | [investigation notebook](../notebooks/04_investigate.py) |
| M5 deployment | [databricks.yml](../databricks.yml), [Job YAML](../resources/m5.job.yml) |
| M5 checks and cleanup | [verification notebook](../notebooks/05_verify_platform.py), [cleanup audit](../notebooks/05_cleanup_audit.py), [m5_verify.py](../src/lakehouse/m5_verify.py) |

## 9. Explore the retained data without recreating resources

Use existing authorized Databricks SQL/notebook compute, if available within
Free Edition limits. These are read-only queries for the default demo
catalog and IDs. Adjust names if different identifiers were used.
They are not instructions to recreate endpoints or retrain the model.

### Query A: what changed with t1?

```sql
SELECT transaction_id, event_id, v AS version, amount, currency, status
FROM workspace.fi_m2_demo02.silver_events
WHERE transaction_id = 't1'
ORDER BY version;
```

Expected: two valid events, version 1 amount 10000 and version 2 amount
12000. Now select the same transaction from `silver_current`. It has
only version 2. This demonstrates the difference between event history
and current business state.

### Query B: what must the settlement report show?

```sql
SELECT settlement_date, account_id, currency,
       transaction_count, amount_minor
FROM workspace.fi_m2_demo02.gold_settlement
ORDER BY settlement_date, currency, account_id;
```

Expected: four currency/date groups at the M2 replay state (700 GBP,
3500 USD, 4500 EUR, 12000 USD), each with one settled transaction.

### Query C: how many records were rejected?

```sql
SELECT raw_json, reasons
FROM workspace.fi_m2_demo02.quarantine;
```

Expected: three rejected source records retained with explicit reasons, including
the negative amount, unsupported currency and malformed JSON. One row can
have multiple reasons.

### Query D: see the risk model results (no prediction calls)

```sql
SELECT transaction_id, currency, exception_probability, review_flag,
       model_version, threshold
FROM workspace.fi_m3_demo03.candidate_scores
ORDER BY transaction_id;
```

Check: review_flag should correspond to whether the probability meets the
stored threshold. These are fictional predictions, not real decisions.

### Query E: inspect the policy corpus after search cleanup

```sql
SELECT policy_id, title
FROM workspace.fi_m4_demo04.policy_documents
ORDER BY policy_id;
```

Expected: eight policy documents. A retained Delta table is not the same
as a live vector index. The documents can remain after index deletion.

## 10. Reasoning exercises and answers

Try to predict the answer before expanding each solution. The goal is not
to memorize the component names; it is to determine which component solves
which problem and what state should change.

<details>
<summary><strong>1. A file gets replayed and an identical event also arrives in a new file. Are these the same problem?</strong></summary>

No. File-level replay uses the checkpoint to avoid reprocessing previously
discovered files. If an identical event arrives in a genuinely new file,
Bronze can retain it; Silver deduplicates business-event identity. Removing
the checkpoint does not replace event deduplication.

</details>

<details>
<summary><strong>2. A new event changes t1 from 10000 to 12000. Which tables change and which value settles?</strong></summary>

Bronze grows; Silver event history contains both versions; Silver current
is updated to version 2; Gold uses 12000. The first event must remain in
history. Summing both versions gives the wrong result (22000).

</details>

<details>
<summary><strong>3. Why does t2 not count in Gold when its first event was SETTLED?</strong></summary>

The current state is VOID from version 2. Choose current version first,
then filter settlement status. Filtering void events before selecting
current would incorrectly resurrect the v1 payment.

</details>

<details>
<summary><strong>4. Which Spark window gives the latest version, and which gives the ML features?</strong></summary>

For current state, partition by transaction_id and sort descending by
version, timestamp, event ID, then keep row_number=1. For historical
features, partition by account_id and currency, order by event_day,
and aggregate rangeBetween(-8, -2). The first selects latest state;
the second computes historical context available at prediction time.

</details>

<details>
<summary><strong>5. Why are two-day gaps used in model training and why not score the corrected amount?</strong></summary>

Outcomes mature two calendar days later. Using future labels or a later
corrected amount would introduce information unavailable when the original
request was scored. Time-aware windows/splits and v1 inference inputs
reduce this leakage.

</details>

<details>
<summary><strong>6. Model accuracy looks impressive. Why is the project not a real risk model?</strong></summary>

The historical data and outcome-generating process are synthetic. The
model learns invented behavior. Holdout performance tests our pipeline's
method and acceptance logic, not future performance on real transactions.

</details>

<details>
<summary><strong>7. AI Search retrieves the perfect correction policy. Can the LLM now tell us the correct amount without Spark?</strong></summary>

No. The policy describes the rule but not the transaction value. The
Spark read-only data tool supplies the facts. The LLM combines them
within a constrained schema; the evidence ledger remains authoritative.

</details>

<details>
<summary><strong>8. The required risk policy is not in the top three search results. Should we simply insert it into the response?</strong></summary>

No. The application abstains. It verifies that the required policy was
actually retrieved before asking the model to generate any answer.
A successful citation to a policy not retrieved would hide a retrieval
failure and undermine the evaluation.

</details>

<details>
<summary><strong>9. An LLM says t1 was corrected from 12000 to 10000. Both numbers exist in evidence. Will the literal validator prove the statement correct?</strong></summary>

No. Both numeric literals may pass, but the relationship is reversed.
This illustrates why matching values alone cannot prove sentence-level
semantic correctness. Inspect the source records and sequence; additional
fact-relationship checks would be needed for production use.

</details>

<details>
<summary><strong>10. The first M5 task fails because Gold is off by one minor unit. Why did the AI task not start?</strong></summary>

The Job's second task depends on the first with ALL_SUCCESS. A failed
reconciliation blocks downstream generation, preserving the quality gate.
Fix the derived snapshot through replay, not by changing the expected
value. Then repair the run.

</details>

<details>
<summary><strong>11. Why not keep the model-serving and AI Search endpoints online after the demo?</strong></summary>

A registered model and policy Delta table are retained artifacts. Serving
and search endpoints provide live compute/access capabilities and can
be deleted when no longer needed. The demo checks absence and paused/idle
Jobs. Recreate only what is necessary for another live test.

</details>

<details>
<summary><strong>12. What changes if the input comes from S3 instead of the existing UC managed volume?</strong></summary>

The source storage and access configuration change: an external S3 bucket,
IAM role, UC storage credential and external location/volume. The ingestion
and downstream business semantics can be reused with the appropriate
landing and checkpoint paths. This repository did not verify that external
connection.

</details>

## 11. What was actually proven

| Capability | Evidence | Important boundary |
|---|---|---|
| Governed Auto Loader and replay | [M1 evidence](m1-evidence.md): actual owner-reported 12/6/4/3 counts and reconciliation PASS | Managed UC volumes; not external S3 |
| Lakeflow pipeline and Job repair | [M2 evidence](m2-evidence.md): owner-reported initial/backfill/replay/repair | Configured schedule and retries were not forced; actual MV refresh strategy not confirmed |
| ML training and temporary model serving | [M3 evidence](m3-evidence.md): local metrics and owner-reported live training/serving and deletion | Synthetic data; no online feature lookup or exact remote metrics supplied |
| Native RAG investigation | [M4 evidence](m4-evidence.md): actual 6/6 PASS, four live calls, VECTOR mode | Six synthetic cases, not blanket hallucination/security guarantees |
| Bundle deployment, dependency gate, idempotency and cleanup | [M5 evidence](m5-evidence.md): owner reported same Job ID, observed first failure/skipped task, cleanup PASS | Exact repaired task outputs not supplied; bundle manages the verification Job, not all platform resources |

Local test suites and workspace execution are different sources of proof.
The repo records both and avoids claiming local Spark tests emulate Auto
Loader, UC access, serverless execution or a native index. The focused
M4/M5 suite was 20/20 at M5 implementation; the earlier full local
Spark/MLflow regression run was 11/11 before the later milestones.

What would a larger real system still need? Production storage/IAM integration,
larger representative data, operational alerting, model monitoring and
retraining policies, service-level objectives, stronger financial-fact
validation and security testing, and deployment into separately controlled
environments. These are next steps, not features completed in the demo.

## 12. Interview-ready summary and glossary

### A 30-second explanation

"I built a synthetic payment intelligence platform on Databricks. Auto
Loader and PySpark ingest immutable events into Delta tables, preserving raw
records, deduplicating business events, reconstructing the latest payment
state and reconciling settlements by currency. Lakeflow orchestrates
backfills and verification. I engineered time-aware features, trained an
XGBoost exception-risk classifier, registered and tested model serving with
MLflow, and applied RAG to combine policy search and read-only financial
evidence into structured LLM answers. Finally, I deployed a gated
verification Job through a Databricks bundle, checked redeployment identity
and audited resource cleanup. The data is fictional, external S3 remains
unverified, and the native AI evaluation passed six synthetic cases."

### Vocabulary that is easy to mix up

| Term | Short definition |
|---|---|
| Data lake | Object/file storage for diverse data |
| Lakehouse | File/object-backed tables with data management and analytics semantics |
| Delta Lake | Transaction-log-based table format over stored data files |
| DataFrame | Structured, distributed data processing abstraction |
| Auto Loader | Databricks incremental file discovery for streaming ingestion |
| Checkpoint | Persisted stream progress/state needed for reliable restart |
| Bronze/Silver/Gold | Raw, cleaned/current, and business-serving data layers |
| Reconciliation | Independently compare expected and actual values |
| Idempotency | Repeating an operation does not duplicate its intended effect |
| Backfill | Insert/process late historical information |
| Materialized view | Stored result of a query, refreshed according to pipeline planning |
| Expectation | Data quality rule with a defined handling action |
| Orchestration | Coordinate task order, retries, scheduling and recovery |
| Feature | Input to a machine-learning model |
| Label | Outcome the model learns to predict |
| Leakage | Use information unavailable at the actual prediction moment |
| XGBoost | Boosted-tree machine-learning library |
| Model registry | Versioned inventory of trained models and aliases |
| Serving | Inference interface, e.g. a REST endpoint |
| Embedding | Numeric representation of content meaning |
| Vector search | Find semantically related representations |
| Hybrid search | Combine vector and lexical search |
| RAG | Retrieve evidence/context before generating an answer |
| Structured output | Machine-readable response with an explicit schema |
| Trace | Record of execution steps and metadata |
| Evaluation | Compare actual behavior against defined expected behavior |
| Bundle | Version-controlled Databricks deployment configuration |

The strongest way to learn this repo is to explain one result and trace it
backward through the input, processing rule, code and validation gate.
If you can explain why t1 settles at 12000, why M3 uses its original 10000,
why M4 needs both policy and data, and why an incorrect Gold table causes
M5 to skip AI processing, you understand the main architecture rather than
just a list of frameworks.
