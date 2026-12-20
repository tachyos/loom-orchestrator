#!/usr/bin/env python3
"""Local HTTP security matrix for Loom activation preview.

Starts only the reference Loom control service on localhost:7312. It never
contacts a provider, GPU, data layer, or external network endpoint.
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
URL = "http://127.0.0.1:7312/v1/activation/preview"


def payload(route_tenant: str = "tenant-a", expires_at_ms: int = 1000) -> dict:
    return {
        "run": {
            "run_id": "run-http-preview-1",
            "kind": "Inference",
            "tenant_id": "tenant-a",
            "profile_ref": {"id": "profile", "revision": "r1"},
            "submission_key": "submit-http-preview-1",
            "root_budget": {
                "gpu_seconds": 1.0,
                "max_children": 1,
                "max_inflight_tools": 1,
                "max_event_bytes": 100,
                "max_state_bytes": 100,
            },
            "run_epoch": 0,
            "state": "Submitted",
            "event_bytes": 0,
            "state_bytes": 0,
            "children": 0,
            "inflight_tools": 0,
        },
        "decision": {
            "decision_id": "decision-http-preview-1",
            "run_id": "run-http-preview-1",
            "run_epoch": 0,
            "action": "continue_local",
            "target_cell": None,
            "environment_epoch": 4,
            "policy_revision": "policy-v1",
            "hard_constraints": [],
            "warp_factor": {
                "value": 1.0,
                "baseline_ref": "baseline",
                "confidence": 0.9,
                "environment_epoch": 4,
                "policy_revision": "policy-v1",
                "expires_at_ms": 1000,
            },
            "required_data_layout": "paged-kv-v1",
            "inference_plan_ref": None,
            "backend_variant_ref": None,
            "data_performance_commitment": None,
            "data_demand_ref": None,
            "max_data_queue_wait_ms": None,
            "runtime_performance_window": None,
            "require_data_performance_reservation": False,
        },
        "route": {
            "scope_id": "scope-http-preview-1",
            "tenant_id": route_tenant,
            "namespace_digest": "sha256:namespace",
            "selected_endpoint": "infer",
            "lease_epoch": 7,
            "fencing_token_digest": "digest:f-1",
            "activation_fencing_digest": "digest:f-1",
            "provider_revision": "mock-v1",
            "layout_fingerprint": "paged-kv-v1",
            "environment_epoch_ref": "env-4",
            "expires_at_ms": expires_at_ms,
        },
        "now_ms": 10,
    }


def request(body: dict) -> tuple[int, dict]:
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        URL,
        data=data,
        method="POST",
        headers={"Content-Type": "application/json", "Content-Length": str(len(data))},
    )
    try:
        with urllib.request.urlopen(req, timeout=3) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def main() -> None:
    env = {**os.environ, "LOOM_BIND": "127.0.0.1", "LOOM_PORT": "7312"}
    process = subprocess.Popen(
        ["cargo", "run", "-p", "loom-service", "--quiet"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(50):
            try:
                status, _ = request(payload())
                if status in (200, 422):
                    break
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.1)
        else:
            raise SystemExit("loom-service did not become ready on 127.0.0.1:7312")

        status, body = request(payload())
        assert status == 200, (status, body)
        assert body["ok"] is True
        assert body["read_only"] is True
        assert body["security_gate"]["state_written"] is False
        assert body["security_gate"]["provider_called"] is False
        encoded = json.dumps(body)
        assert "fencing_token_digest" not in encoded
        assert "activation_fencing_digest" not in encoded

        status, body = request(payload(route_tenant="tenant-b"))
        assert status == 422, (status, body)
        assert body["security_gate"]["state_written"] is False
        assert body["security_gate"]["provider_called"] is False
        assert "tenant identity" in body["error"]

        status, body = request(payload(expires_at_ms=10))
        assert status == 422, (status, body)
        assert body["security_gate"]["state_written"] is False
        assert body["security_gate"]["provider_called"] is False
        assert "route expired" in body["error"]
        print("activation preview HTTP security matrix passed")
    finally:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)


if __name__ == "__main__":
    main()
