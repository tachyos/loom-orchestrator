#!/usr/bin/env python3
"""Offline validation for the local Loom/Warp joint-runner contract."""
from __future__ import annotations
import json
from pathlib import Path

root = Path(__file__).resolve().parents[1]
path = root / "examples/local_joint_runner/token-run.json"
payload = json.loads(path.read_text())
for section in ("run", "quantum", "activation", "provider", "state"):
    if section not in payload:
        raise SystemExit(f"missing section {section}")
run = payload["run"]
if run["tenant_id"] != payload["state"]["tenant_id"]:
    raise SystemExit("state tenant does not match run tenant")
if payload["provider"]["layout"] != payload["state"]["layout_fingerprint"]:
    raise SystemExit("provider layout does not match state layout")
if payload["provider"]["environment_epoch"] != 1:
    raise SystemExit("local runner must use explicit environment epoch")
for forbidden in ("gpu_pointer", "mr_handle", "qp_handle", "file_descriptor", "private_key", "secret_value"):
    if forbidden in json.dumps(payload):
        raise SystemExit(f"forbidden portable field {forbidden}")

# When the sibling Warp checkout is available, compare the shared logical
# contracts. The check is optional for a standalone Loom checkout.
warp_root = Path(__file__).resolve().parents[2] / "warp-runtime"
if warp_root.exists():
    for name in ("completion.v0.1.json", "tool-intent.v0.1.json", "tool-receipt.v0.1.json"):
        loom_schema = json.loads((root / "schema" / name).read_text())
        warp_schema = json.loads((warp_root / "schema" / name).read_text())
        if loom_schema["required"] != warp_schema["required"]:
            raise SystemExit(f"shared schema required fields drifted: {name}")
        if sorted(loom_schema["properties"]) != sorted(warp_schema["properties"]):
            raise SystemExit(f"shared schema properties drifted: {name}")
print("local joint-runner contract passed")
