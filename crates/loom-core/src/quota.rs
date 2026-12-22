//! CT-T08: one authenticated scope, one window, one integer resource.
//! This is an in-process Factory/Cell accounting model. Issuance, connectivity
//! and cumulative usage confirmations are trusted control-plane inputs. It does
//! not provide persisted consensus or attest device cleanup. A tracked
//! reservation additionally requires confirmation from its local WR4 slot.

mod progress;
pub use progress::GpuProgress;

use crate::{
    Admission, Cell, ExecutionQuantum, LoomError, ProfileRef, QuantumState, RootBudget, Run,
    RunKind, RunState,
    admission::{CellInstance, QualityOwner, RunAccount},
    facts::quality::{InferenceAttempt, QualityContext},
};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicU64, Ordering},
};
use tachy_contract_ref::{ScopeRef, canonical_digest, valid_identifier};

#[cfg(feature = "authorized-route")]
use warp_core::execution::RunPublication;
use warp_core::execution::{AssignmentId, PublicationReceipt};
use warp_core::memory::{MemoryDispatch, MemoryFence, MemoryReceipt};

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
pub struct WindowTotals {
    pub unassigned: u64,
    pub available: u64,
    pub in_flight: u64,
    pub spent: u64,
}

impl WindowTotals {
    fn assigned(&self) -> u64 {
        self.available + self.in_flight + self.spent
    }
}

#[derive(Debug)]
struct RunCharge {
    principal: String,
    intent_digest: String,
    cell_id: String,
    authority: Arc<Mutex<RunAuthority>>,
    quality: Option<QualityOwner>,
    kind: RunKind,
    profile: ProfileRef,
    submission_key: String,
    budget: RootBudget,
    charged: u64,
    // Every reservation retained in this window, even a zero-cost release.
    timers: usize,
    // One whole-result slot survives release, retries and migration.
    #[cfg(feature = "authorized-route")]
    publication: RunPublication,
    // Only in-flight local assignments for this root, never a global scan.
    #[cfg(feature = "authorized-route")]
    active: HashMap<String, AssignmentId>,
}

#[cfg(feature = "authorized-route")]
impl RunCharge {
    fn stop_assignments(&mut self) {
        for (_, id) in self.active.drain() {
            id.fence();
        }
    }
}

#[cfg(feature = "authorized-route")]
impl Drop for RunCharge {
    fn drop(&mut self) {
        self.stop_assignments();
    }
}

#[cfg(feature = "authorized-route")]
pub(crate) struct DispatchSlot<'a> {
    pub(crate) publication: &'a RunPublication,
    reserved: &'a mut Reservation,
    active: &'a mut HashMap<String, AssignmentId>,
}

#[cfg(feature = "authorized-route")]
impl DispatchSlot<'_> {
    pub(crate) fn assign(self, id: &AssignmentId) {
        self.active
            .insert(self.reserved.ticket.quantum_id.clone(), id.clone());
        self.reserved.dispatched = Some(id.clone());
    }
}

// The Factory alone moves this fence. A bound ledger cannot elect a new
// owner by observing a replica, or keep using a destroyed window.
#[derive(Debug)]
struct RunAuthority {
    cell: CellInstance,
    epoch: u64,
    account: Arc<RunAccount>,
}

impl RunAuthority {
    fn authorize(&self, cell: &CellInstance, epoch: u64, revocation: u64) -> Result<(), LoomError> {
        if self.cell != *cell || self.epoch != epoch || revocation != self.account.current() {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(())
    }
}

pub(crate) struct QualityFence {
    root: Weak<Mutex<RunAuthority>>,
    clock: Arc<AtomicU64>,
}

impl QualityFence {
    pub(crate) fn belongs_to(&self, window: &GpuWindow) -> bool {
        Arc::ptr_eq(&self.clock, &window.observed_ms)
    }

    pub(crate) fn observe(&self, cell: &CellInstance, now_ms: u64) -> Result<(), LoomError> {
        let root = self.root.upgrade().ok_or(LoomError::AdmissionDenied)?;
        let state = root.lock().map_err(|_| LoomError::AdmissionDenied)?;
        if state.cell != *cell || now_ms < self.clock.fetch_max(now_ms, Ordering::Relaxed) {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(())
    }

    pub(crate) fn authorize(
        &self,
        cell: &CellInstance,
        epoch: u64,
        revocation: u64,
    ) -> Result<(), LoomError> {
        self.root
            .upgrade()
            .ok_or(LoomError::AdmissionDenied)?
            .lock()
            .map_err(|_| LoomError::AdmissionDenied)?
            .authorize(cell, epoch, revocation)
    }
}

impl RunCharge {
    fn matches(&self, auth: &Admission<'_>, run: &Run) -> bool {
        self.principal == auth.principal
            && self.intent_digest == auth.intent_digest
            && self.kind == run.kind
            && self.profile == run.profile_ref
            && self.submission_key == run.submission_key
            && self.budget == run.root_budget
    }
}

#[derive(Debug)]
struct Share {
    generation: u64,
    expires_at_ms: u64,
    available: u64,
    in_flight: u64,
    unsettled: u64,
    connected: bool,
    closed: bool,
}

// Only equality within the actual accounting window is meaningful. A
// restarted or adjacent window can have the same external identifiers.
// A ticket keeps the identity alive; compare allocations, not unit values.
#[derive(Debug, Clone)]
struct Instance(Arc<()>);
impl PartialEq for Instance {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Instance {}

/// Interpret exact round trips from integer milliseconds without applying a
/// tolerance. Other positive fractional budgets round down, including when
/// floating point multiplication itself rounded up to the next whole unit.
fn root_millis(seconds: f64) -> Result<u64, LoomError> {
    let scaled = seconds * 1000.0;
    if !scaled.is_finite() || seconds < 0.0 || scaled > (1_u64 << 53) as f64 {
        return Err(LoomError::BudgetExceeded);
    }
    let integral = scaled.round();
    if integral / 1000.0 == seconds {
        let ms = integral as u64;
        // Reject ambiguous integer milliseconds at the edge of f64 precision.
        if ms > 0 && (ms - 1) as f64 / 1000.0 == seconds || (ms + 1) as f64 / 1000.0 == seconds {
            return Err(LoomError::BudgetExceeded);
        }
        return Ok(ms);
    }
    let whole = scaled.floor();
    let rounded_up = seconds.mul_add(1000.0, -whole) < 0.0;
    Ok((whole as u64).saturating_sub(u64::from(rounded_up)))
}

/// Opaque reservation identity, issued once and checked on every event.
/// A process restart requires reconciliation, never reconstruction by a caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageTicket {
    instance: Instance,
    window_id: String,
    pub(crate) scope_digest: String,
    cell_id: String,
    generation: u64,
    pub(crate) run_id: String,
    pub(crate) run_epoch: u64,
    pub(crate) revocation_epoch: u64,
    pub(crate) quantum_id: String,
    lease_id: String,
    pub(crate) expires_at_ms: u64,
}

impl UsageTicket {
    pub(crate) fn late_digest(&self, attempt: u32, used: u64) -> Result<String, LoomError> {
        canonical_digest(
            "loom/late-gpu-usage/v1",
            &[
                self.window_id.as_bytes(),
                self.scope_digest.as_bytes(),
                self.cell_id.as_bytes(),
                &self.generation.to_be_bytes(),
                self.run_id.as_bytes(),
                &self.run_epoch.to_be_bytes(),
                &self.revocation_epoch.to_be_bytes(),
                self.quantum_id.as_bytes(),
                self.lease_id.as_bytes(),
                &self.expires_at_ms.to_be_bytes(),
                &attempt.to_be_bytes(),
                &used.to_be_bytes(),
            ],
        )
        .map_err(|_| LoomError::AdmissionDenied)
    }
}

/// The receiver can read the final receipt, never mint or edit it.
#[derive(Debug)]
struct Settlement {
    millis: u64,
    cancellation_requested: bool,
}

pub(crate) struct FinalGpu {
    cost: Arc<OnceLock<Settlement>>,
    assignment: Option<AssignmentId>,
}
impl FinalGpu {
    pub(crate) fn millis(&self) -> Result<u64, LoomError> {
        self.cost
            .get()
            .map(|r| r.millis)
            .ok_or(LoomError::AdmissionDenied)
    }

    pub(crate) fn permits_unpublished(&self) -> bool {
        self.assignment
            .as_ref()
            .is_none_or(AssignmentId::stopped_without_publication)
    }

    pub(crate) fn permits_publication(&self, receipt: &PublicationReceipt) -> bool {
        self.cost.get().is_some_and(|r| !r.cancellation_requested)
            && self
                .assignment
                .as_ref()
                .is_some_and(|id| id.matches(receipt))
    }
}

#[derive(Debug)]
struct Reservation {
    memory: Option<MemoryReceipt>,
    ticket: UsageTicket,
    amount: u64,
    spent: u64,
    dispatched: Option<AssignmentId>,
    cancel_requested: bool,
    settled: bool,
    receipt: Option<Arc<OnceLock<Settlement>>>,
}

#[derive(Debug)]
pub struct GpuWindow {
    instance: Instance,
    observed_ms: Arc<AtomicU64>,
    window_id: String,
    scope_digest: String,
    effective_limit: u64,
    end_ms: u64,
    totals: WindowTotals,
    shares: HashMap<String, Share>,
    reservations: HashMap<String, Reservation>,
    // Consumed plus outstanding across Cells and migration within the window.
    charged: HashMap<String, RunCharge>,
}

impl GpuWindow {
    pub fn new(
        window_id: &str,
        scope: ScopeRef<'_>,
        limit_ms: u64,
        start_ms: u64,
        end_ms: u64,
    ) -> Result<Self, LoomError> {
        if !valid_identifier(window_id) || start_ms >= end_ms || limit_ms == 0 {
            return Err(LoomError::BudgetExceeded);
        }
        Ok(Self {
            instance: Instance(Arc::new(())),
            observed_ms: Arc::new(AtomicU64::new(start_ms)),
            window_id: window_id.into(),
            scope_digest: scope.digest().map_err(|_| LoomError::AdmissionDenied)?,
            effective_limit: limit_ms,
            end_ms,
            totals: WindowTotals {
                unassigned: limit_ms,
                ..Default::default()
            },
            shares: HashMap::new(),
            reservations: HashMap::new(),
            charged: HashMap::new(),
        })
    }

    // now_ms is read by the trusted window owner, never a caller timestamp.
    // Rejection may advance the observed clock, never balances or ownership.
    // This also prevents expiry from being undone by a backwards wall clock.
    fn observe(&mut self, now_ms: u64) -> Result<(), LoomError> {
        if now_ms < self.observed_ms.fetch_max(now_ms, Ordering::Relaxed) || now_ms >= self.end_ms {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(())
    }

    pub fn totals(&self) -> WindowTotals {
        self.totals
    }

    /// Shrinking below outstanding allocations freezes new reservations.
    /// A policy update alone cannot make any of those units available.
    pub fn reduce_limit(&mut self, limit_ms: u64) -> Result<(), LoomError> {
        if limit_ms > self.effective_limit {
            return Err(LoomError::BudgetExceeded);
        }
        self.effective_limit = limit_ms;
        self.totals.unassigned = limit_ms.saturating_sub(self.totals.assigned());
        Ok(())
    }

    pub fn issue(
        &mut self,
        cell_id: &str,
        generation: u64,
        amount_ms: u64,
        expires_at_ms: u64,
        now_ms: u64,
    ) -> Result<(), LoomError> {
        self.observe(now_ms)?;
        if !valid_identifier(cell_id)
            || generation == 0
            || amount_ms == 0
            || now_ms >= expires_at_ms
            || expires_at_ms > self.end_ms
            || self
                .shares
                .get(cell_id)
                .is_some_and(|s| !s.closed || generation <= s.generation)
            || amount_ms > self.totals.unassigned
        {
            return Err(LoomError::BudgetExceeded);
        }
        self.shares.insert(
            cell_id.into(),
            Share {
                generation,
                expires_at_ms,
                available: amount_ms,
                in_flight: 0,
                unsettled: 0,
                connected: true,
                closed: false,
            },
        );
        self.totals.unassigned -= amount_ms;
        self.totals.available += amount_ms;
        Ok(())
    }

    pub fn set_connected(
        &mut self,
        cell_id: &str,
        generation: u64,
        connected: bool,
    ) -> Result<(), LoomError> {
        let share = self
            .shares
            .get_mut(cell_id)
            .filter(|s| s.generation == generation && !s.closed)
            .ok_or(LoomError::AdmissionDenied)?;
        share.connected = connected;
        Ok(())
    }

    /// The issuer must confirm closure of the old generation locally before
    /// redistribution. Expiry and connection loss are never such confirmation.
    pub fn confirm_closed(&mut self, cell_id: &str, generation: u64) -> Result<(), LoomError> {
        let share = self
            .shares
            .get_mut(cell_id)
            .filter(|s| {
                s.generation == generation
                    && s.connected
                    && !s.closed
                    && s.in_flight == 0
                    && s.unsettled == 0
            })
            .ok_or(LoomError::AdmissionDenied)?;
        self.totals.available -= share.available;
        self.totals.unassigned = self.effective_limit.saturating_sub(self.totals.assigned());
        share.available = 0;
        share.closed = true;
        Ok(())
    }

    /// Commit an authenticated Factory handover *before* resuming dispatch.
    /// A Cell-local epoch or a failed request must not decide ownership.
    /// Successful fencing changes no balances. Old receipts may still settle
    /// their original tickets, even if the new owner has no spare budget.
    /// The enclosing control plane serializes this step and reconnection.
    pub fn fence_migration(
        &mut self,
        cell: &Cell,
        run_id: &str,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        now_ms: u64,
    ) -> Result<(), LoomError> {
        self.observe(now_ms)?;
        let instance = cell.instance()?;
        let run = cell.run_scoped(run_id, auth, current_revocation_epoch, now_ms)?;
        let root = self
            .charged
            .get_mut(run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        if auth
            .scope
            .digest()
            .map_err(|_| LoomError::AdmissionDenied)?
            != self.scope_digest
            || !root.matches(auth, run)
            || run.state != RunState::Active
            || run.run_epoch == 0
            || !self
                .shares
                .get(&cell.cell_id)
                .is_some_and(|s| !s.closed && s.connected && now_ms < s.expires_at_ms)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let owner = root.authority.clone();
        let mut authority = owner.lock().map_err(|_| LoomError::AdmissionDenied)?;
        if root.cell_id == cell.cell_id {
            // Only the original recipient may retry a committed handover.
            return authority.authorize(&instance, run.run_epoch, current_revocation_epoch);
        }
        if current_revocation_epoch < authority.account.current()
            || authority.epoch.checked_add(1) != Some(run.run_epoch)
            || !self
                .shares
                .get(&root.cell_id)
                .is_some_and(|s| s.closed || !s.connected)
        {
            return Err(LoomError::AdmissionDenied);
        }
        let account = cell.account(run)?;
        // Without a bound ledger, a quota-only move reserves both entries
        // under a private identity that cannot publish or price old results.
        // A local writer at either end blocks this move without losing ownership.
        let quality = root.quality.clone().unwrap_or_else(QualityOwner::new);
        quality.handover(&authority.account, &account)?;
        #[cfg(feature = "authorized-route")]
        root.stop_assignments();
        root.quality = Some(quality);
        root.cell_id.clone_from(&cell.cell_id);
        *authority = RunAuthority {
            cell: instance,
            epoch: run.run_epoch,
            account,
        };
        Ok(())
    }

    /// Timer-only path. A host with a tracked Warp allocation must use
    /// reserve_tracked instead. This method cannot arm a tracked allocation.
    pub fn reserve(
        &mut self,
        cell: &Cell,
        request: GpuReservation<'_>,
        now_ms: u64,
    ) -> Result<UsageTicket, LoomError> {
        self.reserve_inner(cell, request, None, now_ms)
    }

    /// Bind a single committed quantum to its trusted local memory allocation.
    /// In case of rejection the host must cancel and drain that allocation.
    /// The trusted dispatcher serializes reservation and first use.
    pub fn reserve_tracked(
        &mut self,
        cell: &Cell,
        request: GpuReservation<'_>,
        fence: MemoryFence,
        now_ms: u64,
    ) -> Result<UsageTicket, LoomError> {
        self.reserve_inner(cell, request, Some(fence), now_ms)
    }

    fn reserve_inner(
        &mut self,
        cell: &Cell,
        request: GpuReservation<'_>,
        fence: Option<MemoryFence>,
        now_ms: u64,
    ) -> Result<UsageTicket, LoomError> {
        self.observe(now_ms)?;
        let GpuReservation {
            auth,
            current_revocation_epoch,
            generation,
            quantum: q,
            amount_ms,
        } = request;
        let instance = cell.instance()?;
        let run = cell.run_scoped(&q.run_id, auth, current_revocation_epoch, now_ms)?;
        if auth
            .scope
            .digest()
            .map_err(|_| LoomError::AdmissionDenied)?
            != self.scope_digest
        {
            return Err(LoomError::AdmissionDenied);
        }
        // An authenticated current cursor survives rejected/duplicate requests.
        // Neither a reservation nor a lookup can elect a new Cell.
        let charged = match self.charged.get(&q.run_id) {
            Some(root) if root.matches(auth, run) => {
                root.authority
                    .lock()
                    .map_err(|_| LoomError::AdmissionDenied)?
                    .authorize(&instance, run.run_epoch, current_revocation_epoch)?;
                root.charged
            }
            None if run.run_epoch == 0 => 0,
            _ => return Err(LoomError::AdmissionDenied),
        };
        let share = self
            .shares
            .get_mut(&cell.cell_id)
            .ok_or(LoomError::AdmissionDenied)?;
        if share.closed
            || !share.connected
            || generation != share.generation
            || run.state != RunState::Active
            || run.run_epoch != q.run_epoch
            || q.state != QuantumState::Committed
            || !valid_identifier(&q.quantum_id)
            || !valid_identifier(&q.lease_id)
            || now_ms >= q.expires_at_ms
            || q.expires_at_ms > share.expires_at_ms.min(auth.expires_at_ms)
        {
            return Err(LoomError::AdmissionDenied);
        }
        if self.reservations.contains_key(&q.quantum_id) {
            return Err(LoomError::DuplicateQuantum);
        }
        let root_ms = root_millis(run.root_budget.gpu_seconds)?;
        if amount_ms == 0
            || amount_ms > share.available
            || amount_ms > root_ms.saturating_sub(charged)
            || self.totals.assigned() > self.effective_limit
        {
            return Err(LoomError::BudgetExceeded);
        }
        let account = cell.account(run)?;
        let ticket = UsageTicket {
            instance: self.instance.clone(),
            window_id: self.window_id.clone(),
            scope_digest: self.scope_digest.clone(),
            cell_id: cell.cell_id.clone(),
            generation,
            run_id: q.run_id.clone(),
            run_epoch: q.run_epoch,
            revocation_epoch: current_revocation_epoch,
            quantum_id: q.quantum_id.clone(),
            lease_id: q.lease_id.clone(),
            expires_at_ms: q.expires_at_ms,
        };
        // Last fallible step before the debit. A failed match neither
        // activates work nor consumes quota or the idempotency key.
        let memory = fence
            .map(|link| {
                link.bind(
                    MemoryDispatch {
                        scope: auth.scope,
                        run_id: &q.run_id,
                        run_epoch: q.run_epoch,
                        revocation_epoch: current_revocation_epoch,
                        quantum_id: &q.quantum_id,
                        lease_id: &q.lease_id,
                        expires_at_ms: q.expires_at_ms,
                    },
                    now_ms,
                )
                .map_err(|_| LoomError::AdmissionDenied)
            })
            .transpose()?;
        self.reservations.insert(
            q.quantum_id.clone(),
            Reservation {
                memory,
                ticket: ticket.clone(),
                amount: amount_ms,
                spent: 0,
                dispatched: None,
                cancel_requested: false,
                settled: false,
                receipt: None,
            },
        );
        let root = self
            .charged
            .entry(q.run_id.clone())
            .or_insert_with(|| RunCharge {
                principal: auth.principal.into(),
                intent_digest: auth.intent_digest.into(),
                cell_id: cell.cell_id.clone(),
                authority: Arc::new(Mutex::new(RunAuthority {
                    cell: instance,
                    epoch: q.run_epoch,
                    account,
                })),
                quality: None,
                kind: run.kind.clone(),
                profile: run.profile_ref.clone(),
                submission_key: run.submission_key.clone(),
                budget: run.root_budget.clone(),
                charged: 0,
                timers: 0,
                #[cfg(feature = "authorized-route")]
                publication: RunPublication::default(),
                #[cfg(feature = "authorized-route")]
                active: HashMap::new(),
            });
        root.charged += amount_ms;
        // Bounded by reservations.len(), which already contains this ticket.
        root.timers += 1;
        share.unsettled += 1;
        share.available -= amount_ms;
        share.in_flight += amount_ms;
        self.totals.available -= amount_ms;
        self.totals.in_flight += amount_ms;
        Ok(ticket)
    }

    /// Only the single in-process ledger bound at the original owner can
    /// follow this root across handovers. No second local copy on restart.
    pub(crate) fn bind_quality(
        &mut self,
        ctx: &QualityContext<'_>,
        run: &Run,
        quality: &QualityOwner,
    ) -> Result<QualityFence, LoomError> {
        self.observe(ctx.now_ms)?;
        let root = self
            .charged
            .get_mut(ctx.run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        if root.quality.is_some()
            || run.run_epoch != 0
            || run.state != RunState::Active
            || !root.matches(ctx.auth, run)
            || ctx
                .auth
                .scope
                .digest()
                .map_err(|_| LoomError::AdmissionDenied)?
                != self.scope_digest
        {
            return Err(LoomError::AdmissionDenied);
        }
        root.authority
            .lock()
            .map_err(|_| LoomError::AdmissionDenied)?
            .authorize(
                &ctx.cell.instance()?,
                run.run_epoch,
                ctx.current_revocation_epoch,
            )?;
        quality.check(ctx.cell, run, true)?;
        root.quality = Some(quality.clone());
        Ok(QualityFence {
            root: Arc::downgrade(&root.authority),
            clock: self.observed_ms.clone(),
        })
    }

    /// The current Factory owner rechecks the exact live reservation. A
    /// rejected or repeated dispatch does not change the balance or ticket.
    #[cfg(feature = "authorized-route")]
    pub(crate) fn dispatch_slot<'a>(
        &'a mut self,
        cell: &Cell,
        auth: &Admission<'_>,
        current_revocation_epoch: u64,
        ticket: &UsageTicket,
        now_ms: u64,
    ) -> Result<DispatchSlot<'a>, LoomError> {
        self.observe(now_ms)?;
        let run = cell.run_scoped(&ticket.run_id, auth, current_revocation_epoch, now_ms)?;
        let root = self
            .charged
            .get_mut(&ticket.run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        if !root.publication.is_open()
            || run.state != RunState::Active
            || run.run_epoch != ticket.run_epoch
            || ticket.revocation_epoch != current_revocation_epoch
            || !root.matches(auth, run)
            || ticket.cell_id != cell.cell_id
            || auth.scope.digest().as_deref() != Ok(ticket.scope_digest.as_str())
            || now_ms >= ticket.expires_at_ms
            || !self.shares.get(&ticket.cell_id).is_some_and(|s| {
                s.connected
                    && !s.closed
                    && s.generation == ticket.generation
                    && now_ms < s.expires_at_ms
            })
        {
            return Err(LoomError::AdmissionDenied);
        }
        root.authority
            .lock()
            .map_err(|_| LoomError::AdmissionDenied)?
            .authorize(&cell.instance()?, run.run_epoch, current_revocation_epoch)?;
        let reservation = self
            .reservations
            .get_mut(&ticket.quantum_id)
            .filter(|r| {
                r.ticket == *ticket
                    && !r.settled
                    && !r.cancel_requested
                    && r.dispatched.is_none()
                    && r.receipt.is_none()
                    && r.spent == 0
            })
            .ok_or(LoomError::AdmissionDenied)?;
        Ok(DispatchSlot {
            publication: &root.publication,
            reserved: reservation,
            active: &mut root.active,
        })
    }

    /// Called once before dispatch. The original reservation and the attempt
    /// share a write-once, in-process receipt, never a client-provided amount.
    pub(crate) fn track_quality(
        &mut self,
        ctx: &QualityContext<'_>,
        ticket: &UsageTicket,
        expected: Option<InferenceAttempt<'_>>,
    ) -> Result<FinalGpu, LoomError> {
        self.observe(ctx.now_ms)?;
        let reservation = self
            .reservations
            .get_mut(&ticket.quantum_id)
            .filter(|r| {
                r.ticket == *ticket && r.receipt.is_none() && !r.settled && !r.cancel_requested
            })
            .ok_or(LoomError::AdmissionDenied)?;
        if reservation.dispatched.as_ref().is_some_and(|id| {
            !expected.is_some_and(|e| {
                e.activation_id == id.activation_id()
                    && e.attempt == id.attempt()
                    && e.completion_id == id.completion_id()
            })
        }) || ticket.run_id != ctx.run_id
            || ticket.cell_id != ctx.cell.cell_id
            || ctx.now_ms >= ticket.expires_at_ms
            || !self
                .shares
                .get(&ticket.cell_id)
                .is_some_and(|s| s.generation == ticket.generation && s.connected && !s.closed)
        {
            return Err(LoomError::AdmissionDenied);
        }
        if let Some(id) = &reservation.dispatched {
            // Last fallible step. A conflicting registration cannot consume
            // either the legitimate ticket or the node's activation ID.
            id.bind_execution(expected.ok_or(LoomError::AdmissionDenied)?.execution_digest)
                .map_err(|_| LoomError::AdmissionDenied)?;
        }
        let receipt = Arc::new(OnceLock::new());
        reservation.receipt = Some(receipt.clone());
        Ok(FinalGpu {
            cost: receipt,
            assignment: reservation.dispatched.clone(),
        })
    }

    /// Cancellation is a request to fence the attempt. Its reservation remains
    /// charged until the authoritative, final cumulative receipt arrives.
    pub fn cancel(&mut self, ticket: &UsageTicket) -> Result<(), LoomError> {
        let r = self
            .reservations
            .get_mut(&ticket.quantum_id)
            .filter(|r| &r.ticket == ticket && !r.settled)
            .ok_or(LoomError::AdmissionDenied)?;
        if r.dispatched.as_ref().is_some_and(|id| !id.fence()) {
            return Err(LoomError::SubmissionConflict);
        }
        r.cancel_requested = true;
        Ok(())
    }

    pub fn cancellation_pending(&self, ticket: &UsageTicket) -> bool {
        self.reservations
            .get(&ticket.quantum_id)
            .is_some_and(|r| &r.ticket == ticket && r.cancel_requested && !r.settled)
    }

    pub fn report_used(
        &mut self,
        ticket: &UsageTicket,
        cumulative_ms: u64,
    ) -> Result<(), LoomError> {
        self.account(ticket, cumulative_ms, false)
    }

    pub fn confirm_release(
        &mut self,
        ticket: &UsageTicket,
        cumulative_ms: u64,
    ) -> Result<(), LoomError> {
        self.account(ticket, cumulative_ms, true)
    }

    fn account(
        &mut self,
        ticket: &UsageTicket,
        used: u64,
        final_receipt: bool,
    ) -> Result<(), LoomError> {
        let share = self
            .shares
            .get_mut(&ticket.cell_id)
            .filter(|s| s.generation == ticket.generation && !s.closed && s.connected)
            .ok_or(LoomError::AdmissionDenied)?;
        let r = self
            .reservations
            .get_mut(&ticket.quantum_id)
            .filter(|r| &r.ticket == ticket)
            .ok_or(LoomError::AdmissionDenied)?;
        if r.settled {
            return if final_receipt && used == r.spent {
                Ok(())
            } else {
                Err(LoomError::SubmissionConflict)
            };
        }
        if used < r.spent || used > r.amount {
            return Err(LoomError::BudgetExceeded);
        }
        // Account for work during drain. Neither a zero refund nor the
        // disappearance of a pool proves that its slot is safe to release.
        if final_receipt && r.memory.as_ref().is_some_and(|m| !m.released()) {
            return Err(LoomError::AdmissionDenied);
        }
        let delta = used - r.spent;
        let refund = if final_receipt { r.amount - used } else { 0 };
        let charge = self
            .charged
            .get_mut(&ticket.run_id)
            .ok_or(LoomError::AdmissionDenied)?;
        charge.charged -= refund;
        if final_receipt {
            // Final use and a new publication cannot cross. An already issued
            // receipt remains available for delayed quality accounting.
            #[cfg(feature = "authorized-route")]
            if let Some(id) = charge.active.remove(&ticket.quantum_id) {
                id.fence();
            }
            share.unsettled -= 1;
        }
        r.spent = used;
        r.settled = final_receipt;
        share.in_flight -= delta + refund;
        share.available += refund;
        self.totals.in_flight -= delta + refund;
        self.totals.available += refund;
        self.totals.spent += delta;
        if final_receipt && let Some(receipt) = &r.receipt {
            // Only the serialized writer enters this branch, exactly once.
            receipt.get_or_init(|| Settlement {
                millis: used,
                cancellation_requested: r.cancel_requested,
            });
        }
        Ok(())
    }
}

/// Trusted local quantum and authenticated owner snapshot, never wire input.
pub struct GpuReservation<'a> {
    pub auth: &'a Admission<'a>,
    pub current_revocation_epoch: u64,
    pub generation: u64,
    pub quantum: &'a ExecutionQuantum,
    pub amount_ms: u64,
}

#[cfg(test)]
mod rounding {
    use super::*;
    #[test]
    fn millisecond_roundtrip_uses_no_generic_tolerance() {
        for ms in [
            0_u64,
            1,
            2,
            13,
            17,
            100,
            333,
            1000,
            1001,
            1002,
            4097,
            100_001,
            9_000_000,
            1_000_000_001,
        ] {
            let seconds = ms as f64 / 1000.0;
            assert_eq!(root_millis(seconds), Ok(ms));
            if ms > 0 {
                assert_eq!(root_millis(seconds.next_down()), Ok(ms - 1));
            }
            assert_eq!(root_millis(seconds.next_up()), Ok(ms));
        }
        assert_eq!(root_millis(0.999_999_99), Ok(999));
        assert_eq!(root_millis(1.000_999), Ok(1000));
        for seconds in [f64::INFINITY, f64::NAN, -1.0, 1e18] {
            assert_eq!(root_millis(seconds), Err(LoomError::BudgetExceeded));
        }
    }
}
