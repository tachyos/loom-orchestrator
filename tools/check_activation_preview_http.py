#!/usr/bin/env python3
"""Local HTTP security matrix for Loom activation preview.

Starts only its own Loom control service on a loopback test port. It never
contacts a provider, GPU, data layer, or external network endpoint.
"""
from __future__ import annotations

import http.client
import json
import os
import re
import secrets
import signal
import socket
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"


def preview_port() -> int:
    raw = os.environ.get("LOOM_PREVIEW_PORT")
    if raw is not None and (not re.fullmatch(r"[1-9][0-9]{0,4}", raw)
                            or "4" in raw or int(raw) > 65535):
        raise SystemExit("invalid LOOM_PREVIEW_PORT")
    # Some kernels allocate consecutive ports. An entire run of port-zero
    # probes may contain the forbidden digit, so sample the dynamic range.
    for _ in range(64):
        port = int(raw) if raw is not None else 50000 + secrets.randbelow(15000)
        if "4" in str(port):
            continue
        with socket.socket() as probe:
            try:
                # Match TcpListener's TIME_WAIT behavior without sharing
                # a port with another listener.
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind((HOST, port))
                probe.listen(1)
            except OSError as error:
                if raw is None:
                    continue
                raise SystemExit(f"Loom preview port unavailable ({raw}): {error}") from error
            return port
    raise SystemExit("no suitable Loom preview port")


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


def matrix(process: subprocess.Popen, port: int) -> None:
    def request(body: dict) -> tuple[int, dict]:
        if process.poll() is not None:
            raise SystemExit("Loom child exited before preview")
        connection = http.client.HTTPConnection(HOST, port, timeout=3)
        try:
            connection.request("POST", "/v1/activation/preview", json.dumps(body).encode(),
                               {"Content-Type": "application/json"})
            response = connection.getresponse()
            data = response.read(1_048_577)
            if len(data) > 1_048_576:
                raise SystemExit("oversized Loom preview response")
        finally:
            connection.close()
        if process.poll() is not None:
            raise SystemExit("Loom child exited during preview")
        return response.status, json.loads(data)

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


def interrupt(signum, _frame):
    raise SystemExit(128 + signum)


def main() -> None:
    if not __debug__:
        raise SystemExit("preview assertions require non-optimized Python")
    port = preview_port()
    if os.environ.get("CARGO_TARGET_DIR"):
        os.environ["CARGO_TARGET_DIR"] = os.path.abspath(os.environ["CARGO_TARGET_DIR"])
    build = subprocess.run(
        ["cargo", "build", "--locked", "--offline", "--message-format=json-render-diagnostics",
         "-p", "loom-service", "--bin", "loom-service"],
        cwd=ROOT, check=True, stdout=subprocess.PIPE,
    )
    [service] = [item["executable"] for item in map(json.loads, build.stdout.splitlines())
                 if item["reason"] == "compiler-artifact" and item.get("executable")
                 and item["target"]["name"] == "loom-service"]
    env = dict(os.environ, LOOM_BIND=HOST, LOOM_PORT=str(port))
    # A port probe alone cannot rule out a racing listener. Require the
    # post-bind log from this exact child before sending the first request.
    with tempfile.TemporaryDirectory(prefix="tachy-loom-preview-") as temp:
        log = Path(temp) / "service.log"
        with log.open("xb") as output:
            process = subprocess.Popen([service], cwd=ROOT, env=env, stdout=output,
                                       stderr=subprocess.STDOUT)
            try:
                for sig in (signal.SIGTERM, signal.SIGHUP):
                    signal.signal(sig, interrupt)
                marker = f"loom-service listen={HOST}:{port}"
                deadline = time.monotonic() + 5
                while marker not in log.read_text(encoding="utf-8").splitlines():
                    if process.poll() is not None or time.monotonic() >= deadline:
                        raise SystemExit(f"Loom child failed to bind {HOST}:{port}")
                    time.sleep(0.025)
                matrix(process, port)
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=3)


if __name__ == "__main__":
    main()
