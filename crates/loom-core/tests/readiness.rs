use loom_core::{DeploymentReadiness, ReadinessReason};
fn sample() -> DeploymentReadiness {
    DeploymentReadiness {
        scope: "compute".into(),
        cluster: "c1".into(),
        domain: "kv6".into(),
        model: "GLM-5.3-Flash".into(),
        instance: "i1".into(),
        source_revision: "loom-v1".into(),
        deployment: 9,
        layout_fingerprint: "tp8-v1".into(),
        generation: 3,
        observed_at_ms: 100,
        expires_at_ms: 200,
        required_ranks: vec![0, 1, 2, 3],
        ready_ranks: vec![0, 1, 2, 3],
        ready: true,
        reasons: vec![],
    }
}
#[test]
fn whole_deployment_is_required_for_admission() {
    let x = sample();
    assert!(x.admits_at(3, 199));
    assert!(!x.admits_at(2, 199));
    assert!(!x.admits_at(3, 200));
    let mut y = x.clone();
    y.ready_ranks.pop();
    assert!(!y.admits_at(3, 150));
}
#[test]
fn rejected_instance_is_explained_and_never_admitted() {
    let mut x = sample();
    x.reject(ReadinessReason::WaitingRelease);
    assert!(!x.ready);
    assert!(x.valid_at(3, 150));
    assert!(!x.admits_at(3, 150));
    assert_eq!(x.reasons, vec![ReadinessReason::WaitingRelease]);
}
