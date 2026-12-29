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
