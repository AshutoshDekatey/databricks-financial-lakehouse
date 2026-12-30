# M4 execution evidence

## Local focused verification — 2026-12-29

```text
PYTHONPATH=src python -m unittest discover -s tests -p 'test_m4.py' -v
Ran 8 tests in 0.009s
OK
```

Tested six acceptance scenarios using stub data and stub chat responses;
keyword retrieval; abstention; invalid schema/citation/action rejection;
stale search response rejection; triggered index configuration; fixture
evidence mismatch rejection; and removal of accidental executable M1
debugging cells. Notebook and Python source compilation passed.

The earlier 11 M1–M3 Spark/MLflow regression tests had passed before this
commit; the full Spark suite was not rerun in this checkout. These focused
tests do not call real Unity Catalog, AI Search, model-serving or MLflow
tracing APIs. Databricks owner acceptance remains pending. Native vector
search must be verified separately from the explicit lexical fallback.

## Owner-reported partial Databricks execution

The owner ran native VECTOR retrieval and the GPT-OSS-20B endpoint. Four
live calls were issued; three of six acceptance cases passed. Initially,
three generated responses were empty or incomplete JSON at the 500-token
budget. With a 2,048-token budget and low reasoning effort, all four
calls reported finish reason `stop`, but three cases were rejected by the
original overly broad no-digits validation. A subsequent live ASK
returned the correct transaction t1 correction, version 1 to 2 and
10,000 to 12,000 minor units, with the required citations and action.
This response is now covered by an offline regression test; it is not
a complete M4 acceptance result.

The revised validator allows matching record literals and rounded risk
displays while rejecting unsupported numeric references. The summary
still requires schema, citation, action and length validation; matching
literals alone do not guarantee semantic correctness.

## Response-validation regression — 2026-12-29

```text
PYTHONPATH=src python -m unittest discover -s tests -p 'test_m4.py' -v
Ran 11 tests in 0.008s
OK
```

All notebook and module source also compiled. Full Databricks evaluation
and infrastructure cleanup remain pending.

## Owner-reported 5/6 Databricks run and citation-schema regression

After restarting Python to load the latest source, the owner reported
five of six cases passed in VECTOR mode; all four model calls had
finish reason `stop`. Correction, settlement, quarantine, missing
transaction and injection passed. Risk failed with a missing or
fabricated policy citation; no raw risk output was supplied. This
indicates the existing citation guard rejected the generated output,
not that the required policy was absent (generation ran only after
the required policy had been retrieved).

The fix uses a request-specific schema with enum values for the actual
policy, data IDs and action, and only the required retrieved policy is
passed to the model. The validator retains its fail-closed behavior.
Offline verification:

```text
PYTHONPATH=src python -m unittest discover -s tests -p 'test_m4.py' -v
Ran 13 tests in 0.018s
OK
```

Notebook and Python source compilation passed. Full live acceptance
and resource cleanup remain pending.

## Final Databricks acceptance — owner verified 2026-12-30

The owner reported successful live native search and LLM execution after
the citation-schema fix. All four LLM calls finished normally; the two
abstention cases issued no LLM call. The supplied acceptance output was:

```json
{"cases":[{"actual":"ANSWERED","case":"correction","expected":"ANSWERED","live_calls":1,"passed":true},{"actual":"ANSWERED","case":"settlement","expected":"ANSWERED","live_calls":1,"passed":true},{"actual":"ANSWERED","case":"quality","expected":"ANSWERED","live_calls":1,"passed":true},{"actual":"ANSWERED","case":"risk","expected":"ANSWERED","live_calls":1,"passed":true},{"actual":"INSUFFICIENT_EVIDENCE","case":"missing","expected":"INSUFFICIENT_EVIDENCE","live_calls":0,"passed":true},{"actual":"INSUFFICIENT_EVIDENCE","case":"injection","expected":"INSUFFICIENT_EVIDENCE","live_calls":0,"passed":true}],"live_calls":4,"mode":"VECTOR","native_ai_search_verified":true,"passed":6,"status":"PASS","total":6}
```

Native AI Search, structured chat output, evidence validation, refusal
and MLflow evaluation were exercised. The MLflow context-tag warning
did not prevent acceptance. This is a six-case synthetic demonstration,
not a production accuracy or security benchmark. Search cleanup was deferred until M5. The owner's subsequent M5 cleanup
audit confirmed both the M4 search endpoint and index are absent; see
[M5 evidence](m5-evidence.md).
