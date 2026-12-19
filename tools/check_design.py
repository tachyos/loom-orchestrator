#!/usr/bin/env python3
"""Offline checks for Loom design schemas and examples."""
from __future__ import annotations
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
inference_reference_pattern = r"^tachy-infer:infer-plan:[^\s:#@]+@[^\s:#@]+#sha256=[0-9a-f]{64}$"
backend_reference_pattern = r"^tachy-infer:backend-variant:[^\s:#@]+@[^\s:#@]+#sha256=[0-9a-f]{64}$"
for path in sorted((ROOT / "schema").glob("*.json")):
    json.loads(path.read_text())
for path in sorted((ROOT / "examples").glob("*.json")):
    payload = json.loads(path.read_text())
    if path.name == "token-factory.json":
        required = {"factory_id", "cells", "runtime_profiles", "provider_registry", "tenant_policies"}
    elif path.name == "schedule-decision.json":
        required = {"decision_id", "run_id", "run_epoch", "action", "environment_epoch", "policy_revision", "hard_constraints", "data_demand_ref", "warp_factor"}
        factor_required = {"value", "baseline_ref", "confidence", "environment_epoch", "policy_revision", "expires_at"}
        factor_missing = factor_required - payload["warp_factor"].keys()
        if factor_missing:
            raise SystemExit(f"{path}: warp_factor missing {sorted(factor_missing)}")
    elif path.name == "completion.json":
        required = {"completion_id", "run_id", "activation_id", "quantum_id", "run_epoch", "attempt", "outcome", "failure_class", "provider_revision", "resource_usage", "accepted_output_units", "idempotency_key", "observed_at_ms"}
    elif path.name == "tool-intent.json":
        required = {"tool_run_id", "run_id", "run_epoch", "idempotency_key", "capability_grant_ref", "input_ref"}
    elif path.name == "tool-receipt.json":
        required = {"tool_run_id", "idempotency_key", "outcome", "observed_at_ms"}
    else:
        required = {"run_id", "kind", "tenant_id", "profile_ref", "submission_key", "root_budget"}
    missing = required - payload.keys()
    if missing:
        raise SystemExit(f"{path}: missing {sorted(missing)}")
    serialized = json.dumps(payload)
    for forbidden in ("gpu_pointer", "mr_handle", "qp_handle", "file_descriptor", "private_key", "secret_value"):
        if forbidden in serialized:
            raise SystemExit(f"{path}: forbidden portable field {forbidden}")
schedule_schema = json.loads((ROOT / "schema/schedule-decision.v0.5.json").read_text())
for field in ("inference_plan_ref", "backend_variant_ref"):
    expected_pattern = inference_reference_pattern if field == "inference_plan_ref" else backend_reference_pattern
    if schedule_schema["properties"][field].get("pattern") != expected_pattern:
        raise SystemExit(f"schedule-decision.v0.5 missing canonical pattern for {field}")
print("Loom design checks passed")
