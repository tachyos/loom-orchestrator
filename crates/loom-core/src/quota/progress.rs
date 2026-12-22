//! C39. Read-only projection of the registered timers of one admitted Run.
use super::{GpuWindow, LoomError, QualityContext, UsageTicket};

/// Amounts cover only the registered subset. Missing registrations are
/// counted separately. Never infer a refund from an elapsed deadline, a
/// cancellation request, a full cumulative reading or a broken connection.
#[derive(Debug, PartialEq, Eq)]
pub struct GpuProgress {
    pub valid_until_ms: u64,
    pub unregistered: usize,
    pub open: usize,
    // These three subsets of open may overlap.
    pub disconnected: usize,
    pub expired: usize,
    pub cancel_pending: usize,
    pub finalized: usize,
    pub recorded: usize,
    pub reserved_ms: u64,
    pub observed_ms: u64,
    pub held_ms: u64,
    pub returned_ms: u64,
    pub recorded_ms: u64,
}

impl GpuWindow {
    /// Called after the owning ledger authenticates the current owner,
    /// admission, epoch and live window identity. Reads are bounded by the
    /// ledger capacity. Do not visit, aggregate or report neighboring Runs.
    pub(crate) fn progress<'a>(
        &self,
        ctx: &QualityContext<'_>,
        tickets: impl ExactSizeIterator<Item = &'a UsageTicket>,
        recorded: usize,
        recorded_ms: u64,
    ) -> Result<GpuProgress, LoomError> {
        let root = self
            .charged
            .get(ctx.run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        let mut p = GpuProgress {
            valid_until_ms: ctx.auth.expires_at_ms,
            unregistered: root
                .timers
                .checked_sub(tickets.len())
                .ok_or(LoomError::AdmissionDenied)?,
            open: 0,
            disconnected: 0,
            expired: 0,
            cancel_pending: 0,
            finalized: 0,
            recorded,
            reserved_ms: 0,
            observed_ms: 0,
            held_ms: 0,
            returned_ms: 0,
            recorded_ms,
        };
        for ticket in tickets {
            let r = self
                .reservations
                .get(&ticket.quantum_id)
                .filter(|r| {
                    &r.ticket == ticket && ticket.run_id == ctx.run_id && r.receipt.is_some()
                })
                .ok_or(LoomError::AdmissionDenied)?;
            // Historical grants may cumulatively exceed the window as
            // returned units are reassigned. Check even the gross amount.
            p.reserved_ms = p
                .reserved_ms
                .checked_add(r.amount)
                .ok_or(LoomError::BudgetExceeded)?;
            p.observed_ms += r.spent;
            let remaining = r.amount - r.spent;
            if r.settled {
                p.finalized += 1;
                p.returned_ms += remaining;
                continue;
            }
            p.open += 1;
            p.held_ms += remaining;
            p.cancel_pending += usize::from(r.cancel_requested);
            let share = self
                .shares
                .get(&ticket.cell_id)
                .filter(|s| s.generation == ticket.generation && !s.closed)
                .ok_or(LoomError::AdmissionDenied)?;
            p.disconnected += usize::from(!share.connected);
            if ctx.now_ms >= ticket.expires_at_ms {
                p.expired += 1;
            } else {
                p.valid_until_ms = p.valid_until_ms.min(ticket.expires_at_ms);
            }
        }
        if p.recorded > p.finalized || p.recorded_ms > p.observed_ms {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(p)
    }
}
