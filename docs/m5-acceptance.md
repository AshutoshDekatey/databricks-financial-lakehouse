# M5 — Declarative Automation Bundle and operational acceptance

## Scope

Deploy one **manual-only, serverless** Lakeflow Job from versioned YAML.
It reuses the verified demo resources rather than creating another
pipeline, writing data, training a model or provisioning an endpoint.

```text
GitHub branch -> databricks.yml -> dev bundle deployment
                                             |
                                             v
                 verify_data_and_model [read-only]
                   M1 reconciliation + M2 replay-state reconciliation
                   M3 registered alias and scored-request consistency
                   M4 policy corpus and native index readiness
                                             |
                                  ALL_SUCCESS only
                                             v
                 evaluate_native_ai [existing M4 notebook]
                   Native AI Search + existing GPT-OSS-20B
                   Six cases / four actual LLM calls
                                             |
                                  Successful Job run
                                             |
                 M4 cleanup + M5 read-only cleanup audit
```

M1–M4 were independently verified by the project owner in Databricks.
M5 tests their integration against the accepted snapshot, not a fresh
ingestion/retraining/reprovisioning from an empty workspace. The M2
pipeline and Job remain independently managed, as do the UC model,
policy table and AI Search resources. No production service principal,
CI/CD deployment into another workspace, or external AWS S3 integration
is claimed.

## 1. Pull, confirm prerequisites

Pull the latest branch **financial-intelligence-v0.2** in your existing
Databricks Git folder. Do not edit the M4 notebook for this milestone.
The bundle targets the existing resources, with defaults:

| Variable | Default |
|---|---|
| catalog | workspace |
| m1_schema | default |
| m1_run_id | demo01 |
| m2_run_id | demo02 |
| m3_run_id | demo03 |
| m4_run_id | demo04 |
| llm_endpoint | databricks-gpt-oss-20b |

If a previous milestone used different identifiers, override the
corresponding bundle variables before deployment. Keep the existing
M1/M2 tables, M3 registered model and scores, and M4 policies and index.
If you have already deleted the M4 search endpoint/index, follow
[M4 setup step 3](m4-acceptance.md#3-set-up-native-ai-search) using the
same run ID before running M5. Wait until index_ready=true. Do not
create a second index or serving endpoint.

Use the owner identity that ran M1–M4. The dev target runs as the
current authenticated user in a user-scoped workspace path; no
credentials are checked in and no broad permissions are granted.
This user must already have access to the UC data, registered model,
AI Search, existing chat model and permission to create/run Jobs.
Stop if those permissions or Free Edition quota are unavailable.

## 2. Deploy the bundle (workspace UI preferred)

1. In the Git folder open the new root file `databricks.yml`.
2. Click the **Deployments** icon in the bundle editor.
3. Choose target **dev**. Click Deploy; review the validation and
   confirmation details, then deploy.
4. Open the deployed `platform_acceptance` Job. Its name may have a
   development/user prefix. Record the actual Job ID.
5. Inspect the two-task graph. The second task must depend on the first.
   Check that no schedule, trigger, continuous mode, or automatic retry
   is enabled. It must run on serverless compute, not classic clusters.

Do not use the existing M2 Jobs UI to add these tasks manually. The new
Job is created and managed by the YAML deployment. See
[workspace bundle deployment](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-deploy).
A development deployment may be source-linked to the Git folder; do not
edit files mid-run.

### Alternative: Databricks CLI from WSL

Use only if the bundle editor is unavailable. Install the current CLI
(not the old Python `databricks-cli` package) following the
[official installation guide](https://docs.databricks.com/aws/en/dev-tools/cli/install).
Authenticate with OAuth browser login to your own workspace, with no
tokens or passwords in source code:

```bash
databricks version
databricks auth login --host https://<your-workspace-host> --profile fi-free

# In a local checkout, on the correct branch:
git checkout financial-intelligence-v0.2
git pull
databricks bundle validate -t dev --profile fi-free
databricks bundle deploy -t dev --profile fi-free
databricks bundle summary -t dev --profile fi-free
```

Do not deploy from both routes simultaneously. Redeploying the same
bundle identity/target updates its managed Job rather than creating
a separate untracked copy.

## 3. Run once and verify

In the bundle Deployments pane, run the deployed Job, or open the Job
and select **Run now**. CLI equivalent:

```bash
databricks bundle run -t dev --profile fi-free platform_acceptance
```

Wait for the Job to complete. Open each task's output.

| Task | Expected evidence |
|---|---|
| verify_data_and_model | `M5_PLATFORM_CHECK` with status PASS, M1/M2 stages replay, model version/threshold, exact request coverage, exact eight-document policy corpus and index ready |
| evaluate_native_ai | `M4_ACCEPTANCE` with status PASS, mode VECTOR, native_ai_search_verified true, six passed of six and four live calls |
| Entire Job | Succeeded, both tasks succeeded |

The first task independently checks the deterministic M1 and M2
settlement snapshots using the existing verifiers. It compares M2
eligible original requests with M3 scores, checks the UC Validated
alias and its threshold tag, and verifies the stored probability/flag
relationship. It does not claim to rerun M3 model inference or prove
predictive accuracy. The second task runs the original M4 evaluation
against actual native search and LLM endpoints. A failed first task
must prevent the LLM task from running. A failed AI case fails the Job.

Do not repeatedly run a failed deployment or generate extra calls if
the quota is exhausted. Send the exact error and task output.

## 4. Check deployment idempotency (no extra compute run)

With the Job complete, deploy the **same** dev bundle again and confirm
the managed Job ID is unchanged. Do not run it a second time just for
this check. This verifies configuration updates rather than resource
duplication. Record the Job ID before and after.

## 5. Cleanup and operational audit

Only after the full Job succeeds:

1. Keep the M2 schedule paused. Its ETL pipeline is triggered, not continuous.
2. M3's dedicated serving endpoint was previously deleted; keep it absent.
3. Run `notebooks/04_setup_ai_search.py` with action **CLEANUP** using
   demo04. Repeat only after deletion progresses, until
   `M4_SEARCH_CLEANUP=PASS` (index and endpoint absent).
4. Keep the deployment Job manual-only (no run or active schedule).
   Optionally destroy **only the M5 bundle deployment** using
   `databricks bundle destroy -t dev --profile fi-free`, if you deployed
   via CLI and no longer need the Job. Review the deletion plan; save
   the run outputs before destroying. Do not destroy M1–M4 resources,
   delete the Git folder, drop tables, or remove the registered model.
5. Open `notebooks/05_cleanup_audit.py`. Enter the actual M5 Job ID
   (recorded before optional deletion), and run all. The read-only
   audit checks the paused M2 schedule and inactive Jobs, absence of
   the M3 endpoint and M4 search index/endpoint, and the expected M5
   Job's manual-only configuration or absence. It does not delete or
   alter anything. Expect `M5_CLEANUP_AUDIT` with status PASS.

The acceptance Job will not be able to rerun native M4 evaluation
after the index has been deleted unless you recreate the demo search
resources. Retain the tiny synthetic tables, model registry, Git
history and MLflow evaluation artifacts as portfolio evidence.

## 6. Evidence to return

- Deployed M5 Job ID, successful run URL or ID, and same Job ID after redeploy.
- Actual `M5_PLATFORM_CHECK` and `M4_ACCEPTANCE` from the successful Job run.
- Actual `M4_SEARCH_CLEANUP` and `M5_CLEANUP_AUDIT` results.
- Any unavailable capabilities or errors. Do not call M5 verified until all gates pass.
