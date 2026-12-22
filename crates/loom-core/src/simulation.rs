//! Deterministic M1 simulation primitives.
//!
//! These types are deliberately in-memory. They provide a replayable control
//! loop for local development and contract tests without claiming distributed
//! consensus or external data-plane authority.

use crate::{LoomError, Run, RunState};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MockClock {
    now_ms: u64,
}

impl MockClock {
    pub fn new(now_ms: u64) -> Self {
        Self { now_ms }
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    pub fn advance_ms(&mut self, delta_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(delta_ms);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunEventKind {
    RunSubmitted,
    StateTransition { from: RunState, to: RunState },
    EpochBumped { from: u64, to: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunEvent {
    pub run_id: String,
    pub run_epoch: u64,
    pub sequence: u64,
    pub observed_at_ms: u64,
    pub kind: RunEventKind,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct EventJournal {
    events: Vec<RunEvent>,
    next_sequence: HashMap<String, u64>,
}

impl EventJournal {
    pub fn append(
        &mut self,
        run_id: impl Into<String>,
        run_epoch: u64,
        observed_at_ms: u64,
        kind: RunEventKind,
        reason: Option<String>,
    ) -> Result<RunEvent, LoomError> {
        let run_id = run_id.into();
        let sequence = self.next_sequence.get(&run_id).copied().unwrap_or(0);
        if let RunEventKind::EpochBumped { from, to } = &kind
            && (from.checked_add(1) != Some(*to) || run_epoch != *to)
        {
            return Err(LoomError::ConstraintViolation(
                "epoch bump is not contiguous".into(),
            ));
        }
        let event = RunEvent {
            run_id: run_id.clone(),
            run_epoch,
            sequence,
            observed_at_ms,
            kind,
            reason,
        };
        self.events.push(event.clone());
        self.next_sequence
            .insert(run_id, sequence.saturating_add(1));
        Ok(event)
    }

    pub fn events(&self) -> &[RunEvent] {
        &self.events
    }

    pub fn events_for(&self, run_id: &str) -> impl Iterator<Item = &RunEvent> {
        self.events
            .iter()
            .filter(move |event| event.run_id == run_id)
    }
}

pub fn replay_run(mut run: Run, events: &[RunEvent]) -> Result<Run, LoomError> {
    let mut expected_sequence = 0;
    for event in events {
        if event.run_id != run.run_id {
            return Err(LoomError::ConstraintViolation(
                "event belongs to a different run".into(),
            ));
        }
        if event.sequence != expected_sequence {
            return Err(LoomError::ConstraintViolation(
                "event sequence is not contiguous".into(),
            ));
        }
        expected_sequence = expected_sequence.saturating_add(1);
        match &event.kind {
            RunEventKind::RunSubmitted => {
                if event.run_epoch != run.run_epoch {
                    return Err(LoomError::StaleEpoch {
                        expected: run.run_epoch,
                        actual: event.run_epoch,
                    });
                }
            }
            RunEventKind::StateTransition { from, to } => {
                if event.run_epoch != run.run_epoch || &run.state != from {
                    return Err(LoomError::ConstraintViolation(
                        "state transition does not match replay state".into(),
                    ));
                }
                run.transition(to.clone())?;
            }
            RunEventKind::EpochBumped { from, to } => {
                if *from != run.run_epoch
                    || Some(*to) != from.checked_add(1)
                    || event.run_epoch != *to
                {
                    return Err(LoomError::StaleEpoch {
                        expected: run.run_epoch,
                        actual: *from,
                    });
                }
                run.run_epoch = *to;
            }
        }
    }
    Ok(run)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuantumState {
    Proposed,
    Reserved,
    Committed,
    Releasing,
    Released,
    Expired,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionQuantum {
    pub quantum_id: String,
    pub run_id: String,
    pub run_epoch: u64,
    pub lease_id: String,
    pub expires_at_ms: u64,
    pub state: QuantumState,
}

impl ExecutionQuantum {
    pub fn proposed(
        quantum_id: impl Into<String>,
        run_id: impl Into<String>,
        run_epoch: u64,
        lease_id: impl Into<String>,
    ) -> Self {
        Self {
            quantum_id: quantum_id.into(),
            run_id: run_id.into(),
            run_epoch,
            lease_id: lease_id.into(),
            expires_at_ms: 0,
            state: QuantumState::Proposed,
        }
    }

    pub fn reserve(&mut self, now_ms: u64, ttl_ms: u64) -> Result<(), LoomError> {
        if self.state != QuantumState::Proposed {
            return Err(LoomError::ConstraintViolation(
                "quantum is not proposed".into(),
            ));
        }
        self.expires_at_ms = now_ms
            .checked_add(ttl_ms)
            .filter(|end| *end > now_ms)
            .ok_or_else(|| LoomError::ConstraintViolation("invalid quantum lease window".into()))?;
        self.state = QuantumState::Reserved;
        Ok(())
    }

    pub fn commit(&mut self, now_ms: u64, expected_epoch: u64) -> Result<(), LoomError> {
        self.check_lease(now_ms, expected_epoch)?;
        if self.state != QuantumState::Reserved {
            return Err(LoomError::ConstraintViolation(
                "quantum is not reserved".into(),
            ));
        }
        self.state = QuantumState::Committed;
        Ok(())
    }

    pub fn release(&mut self, now_ms: u64, expected_epoch: u64) -> Result<(), LoomError> {
        self.check_lease(now_ms, expected_epoch)?;
        if !matches!(self.state, QuantumState::Reserved | QuantumState::Committed) {
            return Err(LoomError::ConstraintViolation(
                "quantum is not releasable".into(),
            ));
        }
        self.state = QuantumState::Releasing;
        self.state = QuantumState::Released;
        Ok(())
    }

    pub fn expire_if_needed(&mut self, now_ms: u64) -> bool {
        if matches!(self.state, QuantumState::Reserved | QuantumState::Committed)
            && now_ms >= self.expires_at_ms
        {
            self.state = QuantumState::Expired;
            true
        } else {
            false
        }
    }

    fn check_lease(&self, now_ms: u64, expected_epoch: u64) -> Result<(), LoomError> {
        if expected_epoch != self.run_epoch {
            return Err(LoomError::StaleEpoch {
                expected: self.run_epoch,
                actual: expected_epoch,
            });
        }
        if now_ms >= self.expires_at_ms {
            return Err(LoomError::ConstraintViolation(
                "quantum lease expired".into(),
            ));
        }
        Ok(())
    }
}

/// Owns one Cell and cannot be cloned into a second tool dispatch authority.
/// Use `cell.run_scoped(...).cloned()` for an authenticated run snapshot or
/// `replay_run` for a detached projection of the legacy simulation journal.
#[derive(Debug)]
pub struct LocalOrchestrator {
    pub clock: MockClock,
    pub cell: crate::Cell,
    pub journal: EventJournal,
    pub initials: HashMap<String, Run>,
    pub quanta: HashMap<String, ExecutionQuantum>,
}

impl LocalOrchestrator {
    pub fn new(cell_id: impl Into<String>, now_ms: u64) -> Self {
        Self {
            clock: MockClock::new(now_ms),
            cell: crate::Cell::new(cell_id),
            journal: EventJournal::default(),
            initials: HashMap::new(),
            quanta: HashMap::new(),
        }
    }

    pub fn submit(&mut self, run: Run) -> Result<(), LoomError> {
        let run_id = run.run_id.clone();
        let epoch = run.run_epoch;
        self.cell.submit(run.clone())?;
        self.initials.insert(run_id.clone(), run);
        self.journal.append(
            run_id,
            epoch,
            self.clock.now_ms(),
            RunEventKind::RunSubmitted,
            None,
        )?;
        Ok(())
    }

    pub fn transition(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        next: RunState,
        reason: Option<String>,
    ) -> Result<(), LoomError> {
        let from = self
            .cell
            .run(run_id)
            .ok_or(LoomError::UnknownRun)?
            .state
            .clone();
        self.cell.transition(run_id, expected_epoch, next.clone())?;
        self.journal.append(
            run_id,
            expected_epoch,
            self.clock.now_ms(),
            RunEventKind::StateTransition { from, to: next },
            reason,
        )?;
        Ok(())
    }

    pub fn migrate(&mut self, run_id: &str, expected_epoch: u64) -> Result<u64, LoomError> {
        let from = self
            .cell
            .run(run_id)
            .ok_or(LoomError::UnknownRun)?
            .state
            .clone();
        let next_epoch = self.cell.migrate(run_id, expected_epoch)?;
        self.journal.append(
            run_id,
            expected_epoch,
            self.clock.now_ms(),
            RunEventKind::StateTransition {
                from,
                to: RunState::Queued,
            },
            Some("migration queued".into()),
        )?;
        self.journal.append(
            run_id,
            next_epoch,
            self.clock.now_ms(),
            RunEventKind::EpochBumped {
                from: expected_epoch,
                to: next_epoch,
            },
            Some("local migration".into()),
        )?;
        Ok(next_epoch)
    }

    pub fn reserve_quantum(
        &mut self,
        run_id: &str,
        expected_epoch: u64,
        quantum_id: impl Into<String>,
        lease_id: impl Into<String>,
        ttl_ms: u64,
    ) -> Result<(), LoomError> {
        let quantum_id = quantum_id.into();
        if self.quanta.contains_key(&quantum_id) {
            return Err(LoomError::DuplicateQuantum);
        }
        let run = self.cell.run(run_id).ok_or(LoomError::UnknownRun)?;
        if run.run_epoch != expected_epoch {
            return Err(LoomError::StaleEpoch {
                expected: run.run_epoch,
                actual: expected_epoch,
            });
        }
        let mut quantum = ExecutionQuantum::proposed(quantum_id, run_id, expected_epoch, lease_id);
        quantum.reserve(self.clock.now_ms(), ttl_ms)?;
        let id = quantum.quantum_id.clone();
        self.quanta.insert(id, quantum);
        Ok(())
    }

    pub fn commit_quantum(
        &mut self,
        quantum_id: &str,
        expected_epoch: u64,
    ) -> Result<(), LoomError> {
        let quantum = self
            .quanta
            .get_mut(quantum_id)
            .ok_or(LoomError::ConstraintViolation("unknown quantum".into()))?;
        quantum.commit(self.clock.now_ms(), expected_epoch)
    }

    pub fn release_quantum(
        &mut self,
        quantum_id: &str,
        expected_epoch: u64,
    ) -> Result<(), LoomError> {
        let quantum = self
            .quanta
            .get_mut(quantum_id)
            .ok_or(LoomError::ConstraintViolation("unknown quantum".into()))?;
        quantum.release(self.clock.now_ms(), expected_epoch)
    }

    pub fn replay(&self, run_id: &str) -> Result<Run, LoomError> {
        let initial = self
            .initials
            .get(run_id)
            .cloned()
            .ok_or(LoomError::UnknownRun)?;
        let events = self.journal.events_for(run_id).cloned().collect::<Vec<_>>();
        replay_run(initial, &events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ProfileRef, RootBudget, RunKind};

    fn run() -> Run {
        Run::new(
            "run-1",
            RunKind::Inference,
            "tenant-a",
            ProfileRef {
                id: "profile".into(),
                revision: "r1".into(),
            },
            "submission-1",
            RootBudget {
                gpu_seconds: 1.0,
                max_children: 1,
                max_inflight_tools: 1,
                max_event_bytes: 100,
                max_state_bytes: 100,
            },
        )
    }

    #[test]
    fn journal_replay_is_deterministic() {
        let mut clock = MockClock::new(10);
        let mut journal = EventJournal::default();
        let initial = run();
        journal
            .append("run-1", 0, clock.now_ms(), RunEventKind::RunSubmitted, None)
            .unwrap();
        clock.advance_ms(5);
        journal
            .append(
                "run-1",
                0,
                clock.now_ms(),
                RunEventKind::StateTransition {
                    from: RunState::Submitted,
                    to: RunState::Queued,
                },
                Some("admitted".into()),
            )
            .unwrap();
        let replayed = replay_run(initial, journal.events()).unwrap();
        assert_eq!(replayed.state, RunState::Queued);
        assert_eq!(replayed.run_epoch, 0);
    }

    #[test]
    fn replay_rejects_sequence_gap() {
        let initial = run();
        let events = vec![RunEvent {
            run_id: "run-1".into(),
            run_epoch: 0,
            sequence: 1,
            observed_at_ms: 0,
            kind: RunEventKind::RunSubmitted,
            reason: None,
        }];
        assert!(matches!(
            replay_run(initial, &events),
            Err(LoomError::ConstraintViolation(_))
        ));
    }

    #[test]
    fn invalid_epoch_and_lease_windows_are_not_repaired() {
        for (now, ttl) in [(10, 0), (u64::MAX - 1, 2), (u64::MAX, 1)] {
            let mut q = ExecutionQuantum::proposed("q", "run-1", 0, "lease");
            assert!(q.reserve(now, ttl).is_err());
            assert_eq!(q.state, QuantumState::Proposed);
            assert_eq!(q.expires_at_ms, 0);
        }
        let mut journal = EventJournal::default();
        for (from, to, epoch) in [(0, 1, 0), (u64::MAX, u64::MAX, u64::MAX)] {
            let kind = RunEventKind::EpochBumped { from, to };
            assert!(
                journal
                    .append("run-1", epoch, 100, kind.clone(), None)
                    .is_err()
            );
            assert!(journal.events().is_empty());
            let mut initial = run();
            initial.run_epoch = from;
            let event = RunEvent {
                run_id: "run-1".into(),
                run_epoch: epoch,
                sequence: 0,
                observed_at_ms: 100,
                kind,
                reason: None,
            };
            assert!(replay_run(initial, &[event]).is_err());
        }
        let mut exhausted = run();
        exhausted.run_epoch = u64::MAX;
        exhausted.state = RunState::Suspended;
        assert!(exhausted.migrate().is_err());
        assert_eq!(exhausted.state, RunState::Suspended);
        assert_eq!(exhausted.run_epoch, u64::MAX);
    }

    #[test]
    fn quantum_lease_expiry_is_a_hard_boundary() {
        let mut quantum = ExecutionQuantum::proposed("q-1", "run-1", 3, "lease-1");
        quantum.reserve(100, 10).unwrap();
        assert_eq!(
            quantum.commit(110, 3),
            Err(LoomError::ConstraintViolation(
                "quantum lease expired".into()
            ))
        );
        assert!(quantum.expire_if_needed(110));
        assert_eq!(quantum.state, QuantumState::Expired);
    }

    #[test]
    fn local_orchestrator_runs_replayable_quantum() {
        let mut orchestrator = LocalOrchestrator::new("cell-a", 100);
        orchestrator.submit(run()).unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Queued, Some("admitted".into()))
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Active, Some("quantum ready".into()))
            .unwrap();
        orchestrator
            .reserve_quantum("run-1", 0, "q-1", "lease-1", 100)
            .unwrap();
        orchestrator.commit_quantum("q-1", 0).unwrap();
        orchestrator.release_quantum("q-1", 0).unwrap();
        let replayed = orchestrator.replay("run-1").unwrap();
        assert_eq!(replayed.state, RunState::Active);
        assert_eq!(orchestrator.quanta["q-1"].state, QuantumState::Released);
    }

    #[test]
    fn local_orchestrator_rejects_stale_quantum_after_migration() {
        let mut orchestrator = LocalOrchestrator::new("cell-a", 100);
        orchestrator.submit(run()).unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Queued, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Active, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Pausing, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Suspended, None)
            .unwrap();
        assert_eq!(orchestrator.migrate("run-1", 0), Ok(1));
        assert_eq!(
            orchestrator.reserve_quantum("run-1", 0, "q-old", "lease-old", 100),
            Err(LoomError::StaleEpoch {
                expected: 1,
                actual: 0
            })
        );
    }

    #[test]
    fn duplicate_quantum_id_is_rejected_without_overwrite() {
        let mut orchestrator = LocalOrchestrator::new("cell-a", 100);
        orchestrator.submit(run()).unwrap();
        orchestrator
            .reserve_quantum("run-1", 0, "q-1", "lease-1", 100)
            .unwrap();
        assert_eq!(
            orchestrator.reserve_quantum("run-1", 0, "q-1", "lease-2", 100),
            Err(LoomError::DuplicateQuantum)
        );
        assert_eq!(orchestrator.quanta["q-1"].lease_id, "lease-1");
    }

    #[test]
    fn migration_replays_state_transition_and_epoch_bump() {
        let mut orchestrator = LocalOrchestrator::new("cell-a", 100);
        orchestrator.submit(run()).unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Queued, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Active, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Pausing, None)
            .unwrap();
        orchestrator
            .transition("run-1", 0, RunState::Suspended, None)
            .unwrap();
        orchestrator.migrate("run-1", 0).unwrap();
        let replayed = orchestrator.replay("run-1").unwrap();
        assert_eq!(replayed.state, RunState::Queued);
        assert_eq!(replayed.run_epoch, 1);
    }

    #[test]
    fn quantum_rejects_old_epoch() {
        let mut quantum = ExecutionQuantum::proposed("q-1", "run-1", 3, "lease-1");
        quantum.reserve(100, 100).unwrap();
        assert!(matches!(
            quantum.commit(101, 2),
            Err(LoomError::StaleEpoch { .. })
        ));
    }
}
