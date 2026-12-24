//! One admission path for both a synchronous adapter and an adapter that
//! lends the original allocations across the final local dispatch decision.
use super::{
    CellGroups, Dispatch, PreparationIntent, PreparationTicket, Reject, Request, Scheduler, Target,
};

impl CellGroups {
    /// On each call re-read the current operation, revocation cursor, run,
    /// reservation and target. The adapter must revalidate and retain the
    /// original buffers at this point, including lease and visibility.
    /// For an exclusive borrow across the decision, use [Self::dispatch_with_data].
    pub fn dispatch_prepared(
        &mut self,
        t: &PreparationTicket,
        scheduler: &Scheduler,
        request: Request<'_>,
        target: &Target<'_>,
        revalidated: bool,
        now: u64,
    ) -> Result<Dispatch, Reject> {
        let check = revalidated.then_some(|_: &PreparationIntent<'_>| Ok(()));
        self.dispatch_inner(t, scheduler, request, target, now, check)
            .map(|(state, _)| state)
    }

    /// Check an adapter's original buffers at the consumption boundary.
    /// Only a new [Dispatch::Start] returns `Some(guard)`. Waiting, a busy
    /// group, an invalid request or a replay never invokes the callback.
    ///
    /// The trusted adapter must synchronously verify the exact binding,
    /// time, generation, contiguous ranges and consumer visibility, then
    /// return a guard that keeps those local facts stable until the read.
    /// Do not run I/O, take readers or start computation inside the check.
    /// A guard dropped before use must record no consumption. The existing
    /// intent identifies the admitted work and must not cause a resubmission.
    /// A callback error leaves the preparation charged and the slot free.
    /// The owner must cancel and drain a terminal rejection as usual.
    pub fn dispatch_with_data<G>(
        &mut self,
        t: &PreparationTicket,
        scheduler: &Scheduler,
        request: Request<'_>,
        target: &Target<'_>,
        now: u64,
        check: impl FnOnce(&PreparationIntent<'_>) -> Result<G, Reject>,
    ) -> Result<(Dispatch, Option<G>), Reject> {
        self.dispatch_inner(t, scheduler, request, target, now, Some(check))
    }

    fn dispatch_inner<G>(
        &mut self,
        t: &PreparationTicket,
        scheduler: &Scheduler,
        request: Request<'_>,
        target: &Target<'_>,
        now: u64,
        check: Option<impl FnOnce(&PreparationIntent<'_>) -> Result<G, Reject>>,
    ) -> Result<(Dispatch, Option<G>), Reject> {
        let p = self.current(t, now)?;
        let (binding, end) = request.authorize(scheduler, target, now)?;
        if binding != t.0.binding || !t.0.lease.same(target.lease) {
            return Err(Reject::Stale);
        }
        if p.started {
            return Ok((Dispatch::AlreadyStarted, None));
        }
        // Do not open a buffer guard for a preparation which could no longer
        // expose its intent. Replays above never reissue a previously run job.
        let (missing, ready_ms) = (p.missing, p.ready_ms);
        self.check_preload_limit(&t.0, &request)?;
        let gate = t.0.gate(target, end)?;
        if now < gate || missing != 0 {
            return Ok((Dispatch::Waiting, None));
        }
        let check = check.ok_or(Reject::Incomplete)?;
        let data_ready_ms = ready_ms.ok_or(Reject::Incomplete)?;
        if self.status(&t.0.lease, now)?.free_slots == 0 {
            return Err(Reject::Busy);
        }
        let guard = check(&t.0.intent(now, end))?;
        // The group is exclusively borrowed. A scoped Run read can still
        // advance its shared revocation cursor during the local callback.
        if t.0.account.current() != binding.revocation {
            return Err(Reject::Stale);
        }
        self.charge(&t.0.lease, binding.stage, now)?;
        self.pending(t)?.started = true;
        Ok((
            Dispatch::Start {
                data_ready_ms,
                start_ms: now,
                extra_ms: data_ready_ms.saturating_sub(gate),
            },
            Some(guard),
        ))
    }
}
