//! Rate is a renewable allowance over time. In-flight capacity is returned
//! only by verified exits. Neither replaces the cumulative root byte cap.
use super::{DataDemand, Lease, Request, ScopeRef, Target};

/// A short-lived projection for one authorized target on a shared path.
/// The local owner binds an Exec observation to the same demand and lease as
/// the readiness hint. Data source selection remains outside Loom. The
/// physical path owner must independently recheck both limits on submission.
#[derive(Clone, Copy)]
pub struct SupplyWindow<'a> {
    pub scope: ScopeRef<'a>,
    pub demand: &'a DataDemand,
    pub lease: &'a Lease,
    pub environment_epoch: u64,
    pub revision: u64,
    pub registration: u64,
    pub observed_ms: u64,
    pub expires_ms: u64,
    /// After all in-flight work and the foreground protection margin.
    pub room_bytes: u64,
    /// None is for paths explicitly configured without rate control. For
    /// a missing observation, omit the target's hint instead.
    pub credit_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SupplyLimit {
    InFlight,
    Rate,
}

impl SupplyWindow<'_> {
    // A transient availability reading never broadens a residency estimate.
    pub(super) fn capacity(&self, headroom: u64) -> u64 {
        headroom
            .min(self.room_bytes)
            .min(self.credit_bytes.unwrap_or(u64::MAX))
    }

    pub(super) fn current(&self, r: &Request<'_>, t: &Target<'_>, now: u64) -> bool {
        self.scope == r.operation.admission.scope
            && self.demand == r.demand
            && self.lease.same(t.lease)
            && self.environment_epoch == r.operation.environment_epoch
            && self.revision == r.revision
            && self.registration == r.registration
            && self.observed_ms == now
            && now < self.expires_ms
    }

    /// Explain which local constraint would block this speculative amount.
    /// This neither validates the snapshot nor reserves any bytes.
    pub fn limit(&self, bytes: u64) -> Option<SupplyLimit> {
        if self.room_bytes < bytes {
            Some(SupplyLimit::InFlight)
        } else if self.credit_bytes.is_some_and(|n| n < bytes) {
            Some(SupplyLimit::Rate)
        } else {
            None
        }
    }
}

impl<'a> Target<'a> {
    /// Intersect two local projections. A mismatched window cannot widen
    /// the scope, prolong a stale forecast or supply a missing readiness hint.
    /// Planning rechecks the resulting interval on the owner's clock.
    pub fn with_supply(mut self, w: SupplyWindow<'_>) -> Self {
        self.hint = self.hint.and_then(|mut h| {
            if h.scope != w.scope
                || h.demand != w.demand
                || !h.lease.same(w.lease)
                || h.environment_epoch != w.environment_epoch
                || h.revision != w.revision
                || h.registration != w.registration
            {
                return None;
            }
            h.observed_ms = h.observed_ms.max(w.observed_ms);
            h.expires_ms = h.expires_ms.min(w.expires_ms);
            h.prefetch_headroom = w.capacity(h.prefetch_headroom);
            Some(h)
        });
        self
    }
}
