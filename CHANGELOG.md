# Changelog

## 0.2.0 development — ELI5 learning guide

- Add a detailed case-driven engineering walkthrough of M1–M5, exact fixture data, code excerpts, verified outputs and known limitations, safe inspection SQL, real failure analysis and reasoning exercises.

## 0.2.0 development — milestone completion evidence

- Record the owner-reported successful M5 bundle redeployment with unchanged Job ID, and the failed reconciliation gate that skipped the dependent AI task.
- Preserve the owner's successful resource cleanup audit (M2 paused, M3/M4 endpoints and index absent, M5 Job absent or idle).
- Record owner-reported completion without inventing the repaired Job's missing per-task outputs; external S3 connectivity remains unverified.

## 0.2.0 development — M5

- Record owner-verified M4 native vector evaluation (6/6, four live LLM calls).
- Add a user-scoped Declarative Automation Bundle with a manual-only serverless Job.
- Verify existing M1/M2 reconciled snapshots, M3 registered model version and score consistency, M4 corpus and index readiness, then run the original native M4 evaluation.
- Add read-only cleanup audit, redeployment check instructions and focused local regression coverage. Databricks bundle deployment acceptance pending.

## 0.2.0 development — M4 citation-schema fix

- Record the owner's 5/6 native search and live LLM evaluation.
- Constrain policy, data IDs and action to a per-request schema; provide only the primary retrieved policy to generation, and retain the original retrieval audit.
- Verify exact citations and fail closed if the primary policy is absent. Add regression tests; full live acceptance pending.

## 0.2.0 development — M4 response-validation fix

- Increase the response token budget and configure low reasoning effort for GPT-OSS; log finish reason and token usage.
- Validate numeric and identifier references against record evidence rather than rejecting all digits.
- Add regression coverage for the actual live correction response and fabricated numeric references; final live evaluation pending.

## 0.2.0 development — M4

- Preserve the owner's tested M3 CPU dependencies and serving race fixes.
- Remove the stray M1 stage expression and move manual volume creation and deliberate corruption to documentation; normal runs do not corrupt Gold.
- Add synthetic policy Delta table, optional triggered Databricks AI Search index, fixed read-only Spark tools, and structured LLM responses with evidence IDs.
- Add MLflow traces, six live evaluation scenarios, eight offline regression tests and explicit resource cleanup.
- Record M3 owner verification and endpoint deletion; M4 Databricks execution remains pending.

## 0.2.0 development — M3

- Record owner-confirmed M2 Job runs and failed-task repair.
- Add synthetic historical payment fixtures, leakage-safe Spark feature engineering and UC offline feature table.
- Add temporal split, CPU XGBoost, baseline and validation-selected threshold, training Pearson correlations and importance.
- Log MLflow metrics/signature, register version and alias, score M2 original requests, and add temporary serving endpoint acceptance/cleanup.

## 0.2.0 development — M2

- Record M1 owner-reported managed-storage acceptance and recovery.
- Add triggered Lakeflow streaming table and materialized views, warning/fail expectations and quarantine.
- Add serverless Jobs setup, paused schedule, task dependencies, retry policy and independent verification.
- Add late historical backfill and failed-task repair acceptance scenario.

## 0.2.0 development — M1

- Add Unity Catalog named managed Delta tables and Auto Loader with persistent checkpoints.
- Preserve every source line; deduplicate business events downstream.
- Verify per-date/account/currency settlement, malformed JSON, corrections, late arrivals and replay.
- Add staged Databricks acceptance notebook and local Spark regression coverage.
- Keep the v0.1 notebook and evidence unchanged.

## 0.1.0 — 2026-11-03

- Add deterministic synthetic payments and Delta Bronze ingestion.
- Add validation, quarantine, event deduplication and versioned current state.
- Add Spark SQL settlement, reconciliation and idempotency regression tests.
- Add local demo, Databricks notebook and architecture/execution documentation.
