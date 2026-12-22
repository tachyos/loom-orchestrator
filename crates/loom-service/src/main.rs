#![forbid(unsafe_code)]
use serde::Deserialize;
use std::{io, net::TcpListener};
use tachy_control_http::{object, port, respond};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct References {
    inference_plan_ref: String,
    backend_variant_ref: String,
}

fn handle(method: &str, path: &str, body: &[u8], actual_port: u16) -> (String, serde_json::Value) {
    if method == "GET" && (path == "/healthz" || path == "/v1/healthz") {
        return (
            "200 OK".into(),
            serde_json::json!({"ok":true,"service":"loom","control_only":true,"port":actual_port,"execution_enabled":false}),
        );
    }
    if method == "GET" && path == "/v1/capabilities" {
        return (
            "200 OK".into(),
            serde_json::json!({
                "ok": true,
                "service": "loom",
                "control_only": true,
                "execution_enabled":false,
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
        if let Some(references) = object::<References>(body)
            && loom_core::validate_inference_contract_refs(
                &references.inference_plan_ref,
                &references.backend_variant_ref,
            )
            .is_ok()
        {
            return (
                "200 OK".into(),
                serde_json::json!({
                    "ok": true, "service": "loom", "contract_gate": "tachy-contract-ref",
                    "inference_plan_ref": references.inference_plan_ref,
                    "backend_variant_ref": references.backend_variant_ref,
                    "validation":"reference_shape_only", "execution_enabled":false, "error":null
                }),
            );
        }
        return (
            "422 Unprocessable Entity".into(),
            serde_json::json!({
                "ok":false, "service":"loom", "execution_enabled":false,
                "error":"invalid or incomplete inference contract references"
            }),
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    run: loom_core::Run,
    decision: loom_core::ScheduleDecision,
    route: loom_core::RouteActivationContext,
    now_ms: u64,
}

/// Read-only translation of a hypothetical snapshot. No issuer, provider,
/// ledger or reservation is contacted. Client facts cannot enable execution.
fn activation_preview(body: &[u8]) -> (String, serde_json::Value) {
    let Some(Preview {
        run,
        decision,
        route,
        now_ms,
    }) = object::<Preview>(body)
    else {
        return preview_error("invalid activation preview");
    };
    match loom_core::adapt_schedule_decision(&run, &decision, &route, now_ms) {
        Ok(request) => (
            "200 OK".into(),
            serde_json::json!({
                "ok": true,
                "service": "loom",
                "read_only": true, "execution_enabled": false,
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
                "read_only": true, "execution_enabled": false,
                "security_gate": {
                    "provider_called": false,
                    "state_written": false,
                    "rejected_before_activation": true
                },
                "error": error.to_string()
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
            "read_only": true, "execution_enabled": false,
            "security_gate": {"provider_called": false, "state_written": false, "rejected_before_activation":true},
            "error": message
        }),
    )
}

fn main() -> io::Result<()> {
    let port = port(std::env::var_os("LOOM_PORT").as_deref(), 7312)?;
    let bind = std::env::var_os("LOOM_BIND")
        .unwrap_or_else(|| "127.0.0.1".into())
        .into_string()
        .map_err(|_| io::Error::other("invalid bind address"))?;
    let listener = TcpListener::bind((bind.as_str(), port))?;
    let actual_port = listener.local_addr()?.port();
    eprintln!("loom-service listen={bind}:{actual_port}");
    for mut stream in listener.incoming().flatten() {
        let _ = respond(&mut stream, |m, p, body| handle(m, p, body, actual_port));
    }
    Ok(())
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

    #[test]
    fn typed_pair_does_not_accept_duplicate_unknown_or_future_fields() {
        let plan = format!("tachy-infer:infer-plan:p@v1#sha256={}", "a".repeat(64));
        let variant = format!("tachy-infer:backend-variant:b@v1#sha256={}", "b".repeat(64));
        let pair = serde_json::json!({"inference_plan_ref":plan,"backend_variant_ref":variant})
            .to_string();
        let path = "/v1/schedule/validate";
        let (code, payload) = handle("POST", path, pair.as_bytes(), 17635);
        assert_eq!(code, "200 OK");
        assert_eq!(payload["validation"], "reference_shape_only");
        assert_eq!(payload["execution_enabled"], false);
        for bad in [
            pair.replacen('{', r#"{"inference_plan_ref":"bad","#, 1),
            pair.replacen('{', r#"{"extra":false,"#, 1),
            pair.replace("@v1", "@v2"),
            serde_json::json!([plan, variant]).to_string(),
        ] {
            let (status, result) = handle("POST", path, bad.as_bytes(), 17635);
            assert!(status.starts_with("422"));
            assert!(result.get("inference_plan_ref").is_none());
        }
    }

    #[test]
    fn preview_health_reports_bound_port_and_stays_disabled() {
        let (code, payload) = handle("GET", "/healthz", b"", 17635);
        assert_eq!(code, "200 OK");
        assert_eq!(payload["port"], 17635);
        assert_eq!(payload["execution_enabled"], false);
        assert_eq!(payload["control_only"], true);
    }

    #[test]
    fn deny_ambiguous_preview_before_translation() {
        let good = String::from_utf8(payload("tenant-a", 1000)).unwrap();
        for bad in [
            good.replacen('{', r#"{"now_ms":99,"#, 1),
            good.replacen('{', r#"{"execution_enabled":true,"#, 1),
            good.replacen(r#""run":{"#, r#""run":{"tenant_id":"other","#, 1),
            good.replacen(r#""decision":{"#, r#""decision":{"approval":true,"#, 1),
            good.replacen(r#""warp_factor":{"#, r#""warp_factor":{"revoked":true,"#, 1),
            good.replacen(
                r#""profile_ref":{"#,
                r#""profile_ref":{"issuer":"unknown","#,
                1,
            ),
        ] {
            assert_ne!(bad, good);
            let (code, result) = activation_preview(bad.as_bytes());
            assert!(code.starts_with("422"));
            assert_eq!(result["execution_enabled"], false);
            assert_eq!(result["security_gate"]["provider_called"], false);
            assert_eq!(result["security_gate"]["state_written"], false);
            assert!(result.get("activation").is_none());
        }
    }
}
