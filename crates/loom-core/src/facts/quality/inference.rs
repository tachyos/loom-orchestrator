//! CT2/4. Join a pre-registered, scoped Warp attempt with its sealed result
//! and the original Factory timer. This path consumes no user-supplied counts.
use super::{
    AttemptOutcome, AttemptUsage, GpuWindow, LoomError, Publication, PublicationReceipt,
    QualityContext, QualityLedger, QualityProjection, Run, RunKind, Tracked, UsageTicket,
    is_sha256, valid_identifier,
};

/// The trusted dispatcher supplies the identity, execution commitment and
/// data-layer completion *before* starting this attempt. No wire decoding.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct InferenceAttempt<'a> {
    pub attempt: u32,
    pub activation_id: &'a str,
    pub execution_digest: &'a str,
    pub completion_id: &'a str,
}

pub(super) struct RegisteredInference {
    attempt: u32,
    activation_id: String,
    execution_digest: String,
    completion_id: String,
    registered_ms: u64,
}

impl RegisteredInference {
    pub(super) fn new(
        expected: InferenceAttempt<'_>,
        run: &Run,
        registered_ms: u64,
    ) -> Result<Self, LoomError> {
        if run.kind != RunKind::Inference
            || expected.attempt == 0
            || !valid_identifier(expected.activation_id)
            || !is_sha256(expected.execution_digest)
            || !valid_identifier(expected.completion_id)
        {
            return Err(LoomError::AdmissionDenied);
        }
        Ok(Self {
            attempt: expected.attempt,
            activation_id: expected.activation_id.into(),
            execution_digest: expected.execution_digest.into(),
            completion_id: expected.completion_id.into(),
            registered_ms,
        })
    }

    pub(super) fn as_attempt(&self) -> InferenceAttempt<'_> {
        InferenceAttempt {
            attempt: self.attempt,
            activation_id: &self.activation_id,
            execution_digest: &self.execution_digest,
            completion_id: &self.completion_id,
        }
    }

    pub(super) fn check(
        &self,
        ctx: &QualityContext<'_>,
        tracked: &Tracked,
        usage: &AttemptUsage<'_>,
        receipt: Option<&PublicationReceipt>,
    ) -> Result<(), LoomError> {
        if usage.completion_id != self.completion_id
            || usage.execution_digest != self.execution_digest
        {
            return Err(LoomError::AdmissionDenied);
        }
        match (usage.outcome, receipt) {
            (AttemptOutcome::Published(p), Some(r))
                if tracked.receipt.permits_publication(r)
                    && r.run_id() == usage.run_id
                    && r.run_epoch() == usage.run_epoch
                    && r.revocation_epoch() == usage.revocation_epoch
                    && r.attempt() == self.attempt
                    && r.activation_id() == self.activation_id
                    && r.scope_digest() == tracked.ticket.scope_digest
                    && r.execution_digest() == self.execution_digest
                    && r.published_at_ms() >= self.registered_ms
                    && r.published_at_ms() < tracked.ticket.expires_at_ms
                    && r.published_at_ms() <= ctx.now_ms
                    && p == Publication::from(r) =>
            {
                Ok(())
            }
            (AttemptOutcome::Published(_), _) | (_, Some(_)) => Err(LoomError::AdmissionDenied),
            // Rejected and cancelled attempts still consume their final cost.
            (_, None) if tracked.receipt.permits_unpublished() => Ok(()),
            (_, None) => Err(LoomError::SubmissionConflict),
        }
    }
}

impl<'a> From<&'a PublicationReceipt> for Publication<'a> {
    fn from(receipt: &'a PublicationReceipt) -> Self {
        Self {
            output_digest: receipt.output_digest(),
            verification_digest: receipt.verification_digest(),
            draft_digest: None,
            rule_revision: receipt.rule_revision(),
            accepted_output_units: receipt.accepted_output_units(),
        }
    }
}

impl QualityLedger {
    /// Opt into receipt-bound accounting on the first registration. Every
    /// subsequent attempt on this root must use the same contract.
    /// Publishing also requires a local assignment on the original ticket.
    /// Without it only cost and non-publication outcomes may be recorded.
    pub fn track_inference(
        &mut self,
        ctx: &QualityContext<'_>,
        window: &mut GpuWindow,
        ticket: &UsageTicket,
        expected: InferenceAttempt<'_>,
    ) -> Result<(), LoomError> {
        self.track(ctx, window, ticket, expected.attempt, Some(expected))
    }

    /// The caller may use Publication::from(receipt) to construct the usage.
    /// Recheck all fields before recording or deduplicating a publication.
    /// Evaluation remains an independent event after the result is recorded.
    pub fn record_publication(
        &mut self,
        ctx: &QualityContext<'_>,
        usage: &AttemptUsage<'_>,
        receipt: &PublicationReceipt,
    ) -> Result<QualityProjection, LoomError> {
        self.record_inner(ctx, usage, Some(receipt))
    }
}
