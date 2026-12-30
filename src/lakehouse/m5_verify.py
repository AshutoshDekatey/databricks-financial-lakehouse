"""Read-only deployment acceptance helpers; never provision or mutate resources."""
from math import isclose, isfinite


def check_candidate_scores(expected, scored, *, model_version, threshold):
    """Verify exact request IDs/currencies, registered version and triage flags."""
    expected = list(expected)
    scored = list(scored)
    if not expected:
        raise ValueError("No eligible inference requests")
    want = {r["transaction_id"]: r["currency"] for r in expected}
    if len(want) != len(expected):
        raise ValueError("Duplicate eligible requests")
    ids = {r["transaction_id"] for r in scored}
    if len(ids) != len(scored) or ids != set(want):
        raise ValueError("Missing, extra or duplicate candidate scores")
    threshold = float(threshold)
    if not isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError("Invalid registered threshold")
    for row in scored:
        transaction_id = row["transaction_id"]
        if row["currency"] != want[transaction_id]:
            raise ValueError(f"Currency mismatch: {transaction_id}")
        if str(row["model_version"]) != str(model_version):
            raise ValueError(f"Model version mismatch: {transaction_id}")
        probability = float(row["exception_probability"])
        row_threshold = float(row["threshold"])
        if not isfinite(probability) or not 0 <= probability <= 1:
            raise ValueError(f"Invalid probability: {transaction_id}")
        if not isfinite(row_threshold) or not isclose(row_threshold, threshold, rel_tol=0, abs_tol=1e-9):
            raise ValueError(f"Threshold mismatch: {transaction_id}")
        if row["review_flag"] != int(probability >= row_threshold):
            raise ValueError(f"Review flag mismatch: {transaction_id}")
    return {"candidate_count": len(scored), "model_version": str(model_version),
            "threshold": threshold, "exact_request_coverage": True,
            "score_threshold_consistent": True}


def check_policy_corpus(expected, observed):
    """Check exact document rows, including duplicate IDs; no writes."""
    observed = list(observed)
    actual = {r["policy_id"]: r for r in observed}
    if len(actual) != len(observed) or actual != expected:
        raise ValueError("Policy corpus differs from the versioned fixture")
    return {"policy_count": len(observed), "exact_policy_match": True}


def platform_report(m1, m2, m3, policy, search_ready):
    """The data/model task gate, not the entire job or a claim of live AI success."""
    if m1.get("status") != "PASS" or m2.get("status") != "PASS":
        raise ValueError("Lakehouse acceptance is not PASS")
    if not m3.get("exact_request_coverage") or not m3.get("score_threshold_consistent"):
        raise ValueError("Model score acceptance failed")
    if not policy.get("exact_policy_match") or not search_ready:
        raise ValueError("Policy corpus or index not ready")
    return {"status": "PASS", "m1": m1, "m2": m2, "m3": m3, "policies": policy,
            "native_search_index_ready": True, "read_only": True}


def check_idle_job(settings, *, require_paused_schedule=False):
    """Reject active schedules/triggers/continuous modes without modifying them."""
    schedule = settings.get("schedule")
    if require_paused_schedule and (not schedule or schedule.get("pause_status") != "PAUSED"):
        raise ValueError("Expected an explicitly paused M2 job schedule")
    for key in ("schedule", "trigger", "continuous"):
        config = settings.get(key)
        if config and config.get("pause_status") != "PAUSED":
            raise ValueError(f"Active or unknown {key}; review the job before leaving it idle")
    return True


def cleanup_report(*, m2_idle, m3_endpoint_absent, m4_index_absent, m4_endpoint_absent, bundle_job_idle):
    checks = {"m2_schedule_paused": m2_idle, "m3_serving_endpoint_absent": m3_endpoint_absent,
              "m4_search_index_absent": m4_index_absent, "m4_search_endpoint_absent": m4_endpoint_absent,
              "m5_job_absent_or_idle": bundle_job_idle}
    return {"status": "PASS" if all(checks.values()) else "FAIL", **checks}
