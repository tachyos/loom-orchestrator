#![forbid(unsafe_code)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
fn response(status: &str, value: serde_json::Value) -> Vec<u8> {
    let body = value.to_string();
    format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).into_bytes()
}
struct HttpRequest {
    method: String,
    path: String,
    body: Vec<u8>,
}
fn request(s: &mut TcpStream) -> Option<HttpRequest> {
    let mut bytes = Vec::new();
    let mut buf = [0_u8; 4096];
    let (header_end, content_length) = loop {
        let n = s.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        bytes.extend_from_slice(&buf[..n]);
        if bytes.len() > 32 * 1024 {
            return None;
        }
        if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let header = std::str::from_utf8(&bytes[..pos]).ok()?;
            let length = header
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    (name.eq_ignore_ascii_case("content-length"))
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if length > 32 * 1024 {
                return None;
            }
            if bytes.len() >= pos + 4 + length {
                break (pos, length);
            }
        }
    };
    let header = std::str::from_utf8(&bytes[..header_end]).ok()?;
    let line = header
        .lines()
        .next()?
        .split_whitespace()
        .collect::<Vec<_>>();
    if line.len() < 2 {
        return None;
    }
    Some(HttpRequest {
        method: line[0].to_owned(),
        path: line[1].to_owned(),
        body: bytes[header_end + 4..header_end + 4 + content_length].to_vec(),
    })
}
fn handle(method: &str, path: &str, body: &[u8]) -> (String, serde_json::Value) {
    if method == "GET" && (path == "/healthz" || path == "/v1/healthz") {
        return (
            "200 OK".into(),
            serde_json::json!({"ok":true,"service":"loom","control_only":true,"port":7312}),
        );
    }
    if method == "GET" && path == "/v1/capabilities" {
        return (
            "200 OK".into(),
            serde_json::json!({
                "ok": true,
                "service": "loom",
                "control_only": true,
                "contract_version": "loom-capabilities.v0.1",
                "source_revision": "loom-service-reference-v1.8",
                "environment_epoch": "local-dev",
                "scheduling": {"hard_constraints": true, "warp_factor": true, "dynamic_performance_window": false},
                "safety": {"epoch_fencing": true, "idempotency_reference": true, "completion_ledger": true, "distributed_consensus": false, "production_provider": false},
                "contract_gate": "tachy-contract-ref"
            }),
        );
    }
    if method == "POST" && path == "/v1/schedule/validate" {
        let payload = serde_json::from_slice::<serde_json::Value>(body).ok();
        let plan = payload
            .as_ref()
            .and_then(|v| v.get("inference_plan_ref"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let backend = payload
            .as_ref()
            .and_then(|v| v.get("backend_variant_ref"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let ok = loom_core::validate_inference_contract_refs(plan, backend).is_ok();
        return (
            if ok {
                "200 OK"
            } else {
                "422 Unprocessable Entity"
            }
            .into(),
            serde_json::json!({"ok":ok,"service":"loom","inference_plan_ref":plan,"backend_variant_ref":backend,"contract_gate":"tachy-contract-ref","error":if ok {serde_json::Value::Null} else {serde_json::json!("invalid or incomplete inference contract references")}}),
        );
    }
    if method == "POST" && path == "/v1/activation/preview" {
        return activation_preview(body);
    }
    (
        "404 Not Found".into(),
        serde_json::json!({"ok":false,"error":"not found"}),
    )
}

/// Read-only control-plane preview. The endpoint converts already verified
/// Loom and routing facts, but never contacts Warp, a provider, or a data
/// store. Its response intentionally omits fencing digests and other replay
/// material that should remain inside the activation boundary.
fn activation_preview(body: &[u8]) -> (String, serde_json::Value) {
    let payload = match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(value) => value,
        Err(_) => return preview_error("invalid JSON request"),
    };
    let run = match payload
        .get("run")
        .cloned()
        .and_then(|value| serde_json::from_value::<loom_core::Run>(value).ok())
    {
        Some(run) => run,
        None => return preview_error("invalid run envelope"),
    };
    let decision = match payload
        .get("decision")
        .cloned()
        .and_then(|value| serde_json::from_value::<loom_core::ScheduleDecision>(value).ok())
    {
        Some(decision) => decision,
        None => return preview_error("invalid schedule decision"),
    };
    let route =
        match payload.get("route").cloned().and_then(|value| {
            serde_json::from_value::<loom_core::RouteActivationContext>(value).ok()
        }) {
            Some(route) => route,
            None => return preview_error("invalid route context"),
        };
    let now_ms = match payload.get("now_ms").and_then(serde_json::Value::as_u64) {
        Some(now_ms) => now_ms,
        None => return preview_error("now_ms is required"),
    };
    match loom_core::adapt_schedule_decision(&run, &decision, &route, now_ms) {
        Ok(request) => (
            "200 OK".into(),
            serde_json::json!({
                "ok": true,
                "service": "loom",
                "read_only": true,
                "security_gate": {
                    "tenant_bound": true,
                    "run_epoch_bound": true,
                    "environment_epoch_bound": true,
                    "lease_fencing_present": true,
                    "provider_revision_bound": true,
                    "layout_bound": true,
                    "route_expiry_checked": true,
                    "provider_called": false,
                    "state_written": false
                },
                "activation": {
                    "decision_id": request.decision_id,
                    "scope_id": request.scope_id,
                    "run_id": request.run_id,
                    "tenant_id": request.tenant_id,
                    "selected_endpoint": request.selected_endpoint,
                    "run_epoch": request.run_epoch,
                    "environment_epoch": request.environment_epoch,
                    "environment_epoch_ref": request.environment_epoch_ref,
                    "lease_epoch": request.lease_epoch,
                    "provider_revision": request.provider_revision,
                    "layout_fingerprint": request.layout_fingerprint,
                    "expires_at_ms": request.expires_at_ms
                }
            }),
        ),
        Err(error) => (
            "422 Unprocessable Entity".into(),
            serde_json::json!({
                "ok": false,
                "service": "loom",
                "read_only": true,
                "security_gate": {
                    "provider_called": false,
                    "state_written": false,
                    "rejected_before_activation": true
                },
                "error": error.to_string(),
                "error_debug": format!("{error:?}")
            }),
        ),
    }
}

fn preview_error(message: &str) -> (String, serde_json::Value) {
    (
        "422 Unprocessable Entity".into(),
        serde_json::json!({
            "ok": false,
            "service": "loom",
            "read_only": true,
            "security_gate": {"provider_called": false, "state_written": false},
            "error": message
        }),
    )
}
fn main() {
    let port = std::env::var("LOOM_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(7312);
    let bind = std::env::var("LOOM_BIND").unwrap_or_else(|_| "127.0.0.1".into());
    let l = TcpListener::bind((bind.as_str(), port)).expect("bind Loom control port");
    eprintln!("loom-service listen={bind}:{port}");
    for mut s in l.incoming().flatten() {
        if let Some(req) = request(&mut s) {
            let r = handle(&req.method, &req.path, &req.body);
            let _ = s.write_all(&response(&r.0, r.1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(tenant_id: &str, expires_at_ms: u64) -> Vec<u8> {
        serde_json::json!({
            "run": {
                "run_id": "run-preview-1",
                "kind": "Inference",
                "tenant_id": tenant_id,
                "profile_ref": {"id": "profile", "revision": "r1"},
                "submission_key": "submit-preview-1",
                "root_budget": {"gpu_seconds": 1.0, "max_children": 1, "max_inflight_tools": 1, "max_event_bytes": 100, "max_state_bytes": 100},
                "run_epoch": 0,
                "state": "Submitted",
                "event_bytes": 0,
                "state_bytes": 0,
                "children": 0,
                "inflight_tools": 0
            },
            "decision": {
                "decision_id": "decision-preview-1",
                "run_id": "run-preview-1",
                "run_epoch": 0,
                "action": "continue_local",
                "target_cell": null,
                "environment_epoch": 4,
                "policy_revision": "policy-v1",
                "hard_constraints": [],
                "warp_factor": {"value": 1.0, "baseline_ref": "baseline", "confidence": 0.9, "environment_epoch": 4, "policy_revision": "policy-v1", "expires_at_ms": 1000},
                "required_data_layout": "paged-kv-v1",
                "inference_plan_ref": null,
                "backend_variant_ref": null,
                "data_performance_commitment": null,
                "data_demand_ref": null,
                "max_data_queue_wait_ms": null,
                "runtime_performance_window": null,
                "require_data_performance_reservation": false
            },
            "route": {
                "scope_id": "scope-preview-1",
                "tenant_id": tenant_id,
                "namespace_digest": "sha256:namespace",
                "selected_endpoint": "infer",
                "lease_epoch": 7,
                "fencing_token_digest": "digest:f-1",
                "activation_fencing_digest": "digest:f-1",
                "provider_revision": "mock-v1",
                "layout_fingerprint": "paged-kv-v1",
                "environment_epoch_ref": "env-4",
                "expires_at_ms": expires_at_ms
            },
            "now_ms": 10
        })
        .to_string()
        .into_bytes()
    }

    #[test]
    fn activation_preview_returns_redacted_success_without_side_effects() {
        let (status, body) = activation_preview(&payload("tenant-a", 1_000));
        assert_eq!(status, "200 OK");
        assert_eq!(body["ok"], true);
        assert_eq!(body["read_only"], true);
        assert_eq!(body["security_gate"]["provider_called"], false);
        assert_eq!(body["security_gate"]["state_written"], false);
        assert!(body["activation"].get("fencing_token_digest").is_none());
        assert_eq!(body["activation"]["tenant_id"], "tenant-a");
    }

    #[test]
    fn activation_preview_rejects_cross_tenant_route() {
        let mut request: serde_json::Value =
            serde_json::from_slice(&payload("tenant-a", 1_000)).unwrap();
        request["route"]["tenant_id"] = serde_json::json!("tenant-b");
        let (status, body) = activation_preview(&request.to_string().into_bytes());
        assert_eq!(status, "422 Unprocessable Entity");
        assert_eq!(body["security_gate"]["rejected_before_activation"], true);
        assert!(body["error"].as_str().unwrap().contains("tenant identity"));
    }

    #[test]
    fn activation_preview_rejects_expired_route() {
        let (status, body) = activation_preview(&payload("tenant-a", 10));
        assert_eq!(status, "422 Unprocessable Entity");
        assert_eq!(body["security_gate"]["provider_called"], false);
        assert!(body["error"].as_str().unwrap().contains("route expired"));
    }
}
