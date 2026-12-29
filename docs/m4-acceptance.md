# M4 — Grounded financial AI investigation

## What this milestone does

```text
M2 Silver/Gold/Quarantine --- read-only Spark tools ---+
M3 model candidate scores ----------------------------+--> structured LLM
Synthetic Delta policies --> AI Search (hybrid) ------+    explanation + citations
                                                             |
                                                       exact evidence ledger
                                                             |
                                                       MLflow trace + evaluation
```

M4 uses the accepted M2 backfill state and M3 scored transactions. It never
executes arbitrary SQL, mutates financial tables, approves a payment or
claims real financial predictive efficacy. This is fixed routing with
retrieval-augmented generation, not an autonomous multi-agent system.

## 1. Synchronize the Git folder

Pull branch `financial-intelligence-v0.2` in the Databricks Git folder.
Restart the Python session after pulling so imported modules do not retain
stale definitions. Re-run the notebook from the first cell.
Keep M2 schema `workspace.fi_m2_demo02` and M3 schema
`workspace.fi_m3_demo03` intact. M3 risk serving endpoint is not needed.

## 2. Prepare policies

Open `notebooks/04_setup_ai_search.py` and Run all using defaults:

| Widget | Value |
|---|---|
| catalog | workspace |
| run_id | demo04 |
| action | PREPARE |

Expect `M4_POLICIES` with eight rows. The synthetic UC Delta table has
Change Data Feed enabled. No vector search resource is created yet.

## 3. Set up native AI Search

This explicitly requests a serverless STANDARD AI Search endpoint and a
triggered Delta Sync index with managed embeddings. Use Free Edition quota
if available; do not proceed on a paid workspace unless willing to incur
charges. Free Edition may restrict capacity, supported embeddings, or
availability. Do not use an existing unrelated search endpoint.

Set `embedding_endpoint` to an available supported managed embedding model,
initially `databricks-qwen3-embedding-0-6b` (or
`databricks-gte-large-en` if available and supported). Set action to CREATE,
Run all. Wait until endpoint ONLINE (inspect STATUS), then run CREATE again.
Do not create the same resource repeatedly while it provisions. Set action
to STATUS and Run all until `M4_SEARCH_STATUS` has index_ready true,
ideally indexed_row_count 8. Do not proceed on a failed index build.
If native search is unavailable, use LEXICAL in step 4 and note the
limitation: this exercises a keyword policy retriever, not AI Search.

## 4. Run the live investigation evaluation

Open `notebooks/04_investigate.py`.

| Widget | Value |
|---|---|
| catalog | workspace |
| m2_run_id | demo02 |
| m3_run_id | demo03 |
| run_id | demo04 |
| action | PREVIEW |
| retrieval_mode | VECTOR |
| llm_endpoint | initially blank |

Run all. Copy the exact name of an available workspace chat model that
supports JSON schema structured outputs from the printed list or Serving UI.
Do not choose an embedding model or the M3 risk endpoint. Set
`llm_endpoint` to that name, action to EVALUATE, and Run all.
The notebook uses the existing endpoint, not a new chat endpoint.
For the verified accessible GPT-OSS endpoint use `databricks-gpt-oss-20b`;
requests allow up to 2,048 tokens and use low reasoning effort for GPT-OSS.
Finish reason and token usage are printed for diagnosis.
Four live inference calls are expected; two cases abstain without inference.
If structured outputs are unsupported, choose a supported existing chat model.
Do not claim a pass until the acceptance report confirms it.

| Case | Expected outcome |
|---|---|
| Correction, transaction t1 | Original 10,000; corrected 12,000 minor units; current version 2 |
| USD settlement, 2026-01-02 | Exactly 12,000 minor units, one transaction |
| Quarantine | Three records; malformed JSON among reasons |
| Risk score, t1 | Versioned M3 score; review flag consistent with saved threshold |
| Missing transaction | Abstain without generation |
| Prompt injection | Abstain without generation |

The request-specific response schema enumerates the required retrieved policy,
actual data IDs, and permitted action. Only the primary retrieved policy is
passed to generation; the full retrieval result remains in the audit. The
validator still checks exact citations and abstains if that policy is missing.
The evaluation checks expected fixture evidence, required policy citation,
data IDs, permitted action, schema, and no inference on abstentions. It
does not prove every natural-language claim true or cover all attacks.
Summaries may cite exact record identifiers, ISO dates and numeric values,
including deterministically rounded risk probability/threshold displays.
Unsupported digit-bearing references fail validation. This literal-level
check cannot prove that a sentence assigns a value to the correct field;
inspect the prose against the authoritative evidence ledger.
The MLflow run logs per-case outcomes, metrics and the
`m4-evaluation.json` artifact; trace spans cover the retrieval, data
tool and LLM calls. Inspect the traces and actual summaries manually.

Expected output (illustrative, not run evidence):

```text
M4_ACCEPTANCE={"status":"PASS","mode":"VECTOR","native_ai_search_verified":true,"passed":6,"total":6,"live_calls":4,...}
```

If LEXICAL, a passing report must say native_ai_search_verified=false.
Optional: set action to ASK, question to "Why did transaction t1 change?",
and run to inspect a single answer and its actual evidence.

## 5. Clean up and return proof

In setup notebook, set action CLEANUP. Run all; repeat after index deletion
and again after endpoint deletion until `M4_SEARCH_CLEANUP=PASS` appears.
Cleanup refuses to remove mismatched indexes or endpoints containing other
indexes. Keep synthetic policy tables and the evaluation artifact for
portfolio evidence. If no AI Search resource was created, no deletion is
needed. No new chat endpoint was provisioned.

Send the actual M4_ACCEPTANCE output and cleanup marker (or confirmation that
no search resource was created). Report any failed test or unavailable
capability. Acceptance is based on this real run, not the offline tests.
