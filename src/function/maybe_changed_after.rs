#[cfg(feature = "accumulator")]
use crate::accumulator::accumulated_map::InputAccumulatedValues;
use crate::cycle::{CycleHeads, CycleRecoveryStrategy, ProvisionalStatus};
use crate::database::RawDatabase;
use crate::function::memo::{MemoHeader, TryClaimCycleHeadsIter, TryClaimHeadsResult};
use crate::function::sync::ClaimResult;
use crate::function::{Configuration, IngredientImpl, Reentrancy};
use std::sync::atomic::Ordering;

use crate::key::DatabaseKeyIndex;
use crate::zalsa::{MemoIngredientIndex, Zalsa, ZalsaDatabase};
use crate::zalsa_local::{QueryEdge, QueryEdgeKind, QueryOriginRef, QueryRevisions, ZalsaLocal};
use crate::{Id, Revision};

/// Result of memo validation.
#[derive(Debug, Copy, Clone)]
pub enum VerifyResult {
    /// Memo has changed and needs to be recomputed.
    Changed,

    /// Memo remains valid.
    ///
    /// The inner value tracks whether the memo or any of its dependencies have an
    /// accumulated value.
    Unchanged {
        #[cfg(feature = "accumulator")]
        accumulated: InputAccumulatedValues,
    },
}

impl VerifyResult {
    pub(crate) const fn changed_if(changed: bool) -> Self {
        if changed {
            Self::changed()
        } else {
            Self::unchanged()
        }
    }

    pub(crate) const fn changed() -> Self {
        Self::Changed
    }

    pub(crate) const fn unchanged() -> Self {
        Self::Unchanged {
            #[cfg(feature = "accumulator")]
            accumulated: InputAccumulatedValues::Empty,
        }
    }

    #[inline]
    #[cfg(feature = "accumulator")]
    pub(crate) fn unchanged_with_accumulated(accumulated: InputAccumulatedValues) -> Self {
        Self::Unchanged { accumulated }
    }

    #[inline]
    #[cfg(not(feature = "accumulator"))]
    pub(crate) fn unchanged_with_accumulated() -> Self {
        Self::unchanged()
    }

    pub(crate) const fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged { .. })
    }
}

impl<C> IngredientImpl<C>
where
    C: Configuration,
{
    pub(super) fn maybe_changed_after<'db>(
        &'db self,
        db: &'db C::DbView,
        id: Id,
        revision: Revision,
    ) -> VerifyResult {
        let (zalsa, zalsa_local) = db.zalsas();
        let memo_ingredient_index = self.memo_ingredient_index(zalsa, id);
        zalsa.unwind_if_revision_cancelled(zalsa_local);

        let driver = MaybeChangedAfter::new(
            db.into(),
            zalsa,
            zalsa_local,
            &self.sync_table,
            self.index,
            id,
            revision,
            memo_ingredient_index,
            C::CYCLE_STRATEGY,
        );

        loop {
            crate::tracing::debug!(
                "{:?}: maybe_changed_after(revision = {revision:?})",
                self.database_key_index(id),
            );

            // Hot path — entirely non-generic.
            if let Some(result) = driver.maybe_changed_after_hot() {
                return result;
            }

            // Cold path — non-generic verification, generic only for re-execute.
            match driver.maybe_changed_after_cold() {
                ColdOutcome::Done(result) => return result,
                ColdOutcome::Retry => continue,
                ColdOutcome::ReExecute(claim_guard) => {
                    // Only generic part: check if old memo has a value and re-execute.
                    let old_memo = self.get_memo_from_table_for(zalsa, id, memo_ingredient_index);
                    if let Some(old_memo) =
                        old_memo.filter(|m| m.value.is_some() && !m.may_be_provisional())
                    {
                        if let Some(memo) = self.execute(db, claim_guard, Some(old_memo)) {
                            return driver.execute_result_to_verify(&memo.header);
                        }
                        // execute returned None → blocked on cycle head, retry.
                        continue;
                    }
                    return VerifyResult::changed();
                }
            }
        }
    }
}

use crate::function::sync::{ClaimGuard, SyncTable};
use crate::zalsa::IngredientIndex;

/// Outcome of the non-generic cold-path verification.
enum ColdOutcome<'db> {
    /// Verification produced a final answer.
    Done(VerifyResult),
    /// Failed to claim — caller should retry the outer loop.
    Retry,

    /// Verification failed and the memo may be re-executable.
    /// The caller should check `old_memo.value.is_some()`, and if so,
    /// call `execute()` with this [`ClaimGuard`].
    ReExecute(ClaimGuard<'db>),
}

/// State machine for driving `maybe_changed_after` verification.
struct MaybeChangedAfter<'db> {
    db: RawDatabase<'db>,
    zalsa: &'db Zalsa,
    zalsa_local: &'db ZalsaLocal,
    sync_table: &'db SyncTable,
    ingredient_index: IngredientIndex,
    id: Id,
    revision: Revision,
    memo_ingredient_index: MemoIngredientIndex,
    cycle_strategy: CycleRecoveryStrategy,
}

impl<'db> MaybeChangedAfter<'db> {
    fn new(
        db: RawDatabase<'db>,
        zalsa: &'db Zalsa,
        zalsa_local: &'db ZalsaLocal,
        sync_table: &'db SyncTable,
        ingredient_index: IngredientIndex,
        id: Id,
        revision: Revision,
        memo_ingredient_index: MemoIngredientIndex,
        cycle_strategy: CycleRecoveryStrategy,
    ) -> Self {
        Self {
            db,
            zalsa,
            zalsa_local,
            sync_table,
            ingredient_index,
            id,
            revision,
            memo_ingredient_index,
            cycle_strategy,
        }
    }

    fn database_key_index(&self) -> DatabaseKeyIndex {
        DatabaseKeyIndex::new(self.ingredient_index, self.id)
    }

    /// Hot path: check if the memo is already verified in the current revision.
    /// Returns `Some(result)` when no cold-path work is needed.
    #[inline]
    fn maybe_changed_after_hot(&self) -> Option<VerifyResult> {
        let database_key_index = self.database_key_index();
        let header = self
            .zalsa
            .dyn_memo_table_for(self.id)
            .get_memo_header(self.memo_ingredient_index)?;

        let can_shallow_update = shallow_verify_memo(self.zalsa, database_key_index, header);
        if can_shallow_update.yes() && !header.may_be_provisional() {
            update_shallow(self.zalsa, database_key_index, header, can_shallow_update);
            Some(self.changed_at_result(&header.revisions))
        } else {
            None
        }
    }

    /// Cold path: claim, verify (shallow + deep), and return either a final
    /// result or a request to re-execute.
    #[inline(never)]
    fn maybe_changed_after_cold(&self) -> ColdOutcome<'db> {
        let database_key_index = self.database_key_index();

        let claim_guard =
            match self
                .sync_table
                .try_claim(self.zalsa, self.zalsa_local, self.id, Reentrancy::Deny)
            {
                ClaimResult::Claimed(guard) => guard,
                ClaimResult::Running(blocked_on) => {
                    let _ = blocked_on.block_on(self.zalsa);
                    return ColdOutcome::Retry;
                }
                ClaimResult::Cycle { .. } => {
                    return ColdOutcome::Done(maybe_changed_after_cold_cycle(
                        self.zalsa_local,
                        database_key_index,
                        self.cycle_strategy,
                    ));
                }
            };

        // Load the current memo header, if any.
        let Some(header) = self
            .zalsa
            .dyn_memo_table_for(self.id)
            .get_memo_header(self.memo_ingredient_index)
        else {
            return ColdOutcome::Done(VerifyResult::changed());
        };

        crate::tracing::debug!(
            "{database_key_index:?}: maybe_changed_after_cold, successful claim, \
                revision = {:?}",
            self.revision,
        );

        // Shallow verify + validate provisional.
        let can_shallow_update = shallow_verify_memo(self.zalsa, database_key_index, header);
        if can_shallow_update.yes()
            && validate_may_be_provisional(self.zalsa, self.zalsa_local, database_key_index, header)
        {
            update_shallow(self.zalsa, database_key_index, header, can_shallow_update);
            return ColdOutcome::Done(self.changed_at_result(&header.revisions));
        }

        // Deep verify.
        let deep_verify = deep_verify_memo(
            self.db,
            self.zalsa,
            header,
            database_key_index,
            self.cycle_strategy,
        );

        if deep_verify.is_unchanged() {
            return ColdOutcome::Done(if header.revisions.changed_at > self.revision {
                VerifyResult::changed()
            } else {
                deep_verify
            });
        }

        // Verification failed — generic code must decide whether to re-execute.
        ColdOutcome::ReExecute(claim_guard)
    }

    /// Convert a memo's `changed_at` into a [`VerifyResult`] relative to `self.revision`.
    #[inline]
    fn changed_at_result(&self, revisions: &QueryRevisions) -> VerifyResult {
        if revisions.changed_at > self.revision {
            VerifyResult::changed()
        } else {
            VerifyResult::unchanged_with_accumulated(
                #[cfg(feature = "accumulator")]
                revisions.accumulated_inputs.load(),
            )
        }
    }

    /// Convert a freshly-executed memo's header into a [`VerifyResult`].
    #[inline]
    fn execute_result_to_verify(&self, header: &MemoHeader) -> VerifyResult {
        let changed_at = header.revisions.changed_at;

        // Always assume that a provisional value has changed.
        if changed_at > self.revision || header.may_be_provisional() {
            VerifyResult::changed()
        } else {
            VerifyResult::unchanged_with_accumulated(
                #[cfg(feature = "accumulator")]
                match header.revisions.accumulated() {
                    Some(_) => InputAccumulatedValues::Any,
                    None => header.revisions.accumulated_inputs.load(),
                },
            )
        }
    }
}

fn maybe_changed_after_cold_cycle(
    zalsa_local: &ZalsaLocal,
    database_key_index: DatabaseKeyIndex,
    cycle_recovery_strategy: CycleRecoveryStrategy,
) -> VerifyResult {
    match cycle_recovery_strategy {
        // SAFETY: We do not access the query stack reentrantly.
        CycleRecoveryStrategy::Panic => unsafe {
            zalsa_local.with_query_stack_unchecked(|stack| {
                panic!(
                    "dependency graph cycle when validating {database_key_index:#?}, \
                    set cycle_fn/cycle_initial to fixpoint iterate.\n\
                    Query stack:\n{stack:#?}",
                );
            })
        },
        // We flatten the dependencies of queries with cycle handling that participate in a query.
        // Verifying those queries should never result in a cycle because all function dependencies were removed.
        // That means, if we hit this path, then some query introduced a new cycle that didn't exist
        // in the previous revision. We have to consider this query changed so that we ultimately
        // insert the fixpoint initial value in `fetch_cold_cycle`.
        CycleRecoveryStrategy::FallbackImmediate | CycleRecoveryStrategy::Fixpoint => {
            crate::tracing::debug!(
                "hit cycle at {database_key_index:?} in `maybe_changed_after`,  returning changed",
            );

            VerifyResult::changed()
        }
    }
}

fn deep_verify_edges(
    db: RawDatabase,
    zalsa: &Zalsa,
    #[allow(unused)] old_revisions: &QueryRevisions,
    old_verified_at: Revision,
    edges: &[QueryEdge],
    database_key_index: DatabaseKeyIndex,
) -> VerifyResult {
    #[cfg(feature = "accumulator")]
    let mut inputs = InputAccumulatedValues::Empty;

    // Fully tracked inputs? Iterate over the inputs and check them, one by one.
    //
    // NB: It's important here that we are iterating the inputs in the order that
    // they executed. It's possible that if the value of some input I0 is no longer
    // valid, then some later input I1 might never have executed at all, so verifying
    // it is still up to date is meaningless.
    for &edge in edges {
        match edge.kind() {
            QueryEdgeKind::Input(dependency_index) => {
                let input_result = dependency_index.maybe_changed_after(db, zalsa, old_verified_at);

                match input_result {
                    VerifyResult::Changed => {
                        return VerifyResult::changed();
                    }
                    #[cfg(feature = "accumulator")]
                    VerifyResult::Unchanged { accumulated } => {
                        inputs |= accumulated;
                    }
                    #[cfg(not(feature = "accumulator"))]
                    VerifyResult::Unchanged { .. } => {}
                }
            }
            QueryEdgeKind::Output(dependency_index) => {
                // Subtle: Mark outputs as validated now, even though we may
                // later find an input that requires us to re-execute the function.
                // Even if it re-execute, the function will wind up writing the same value,
                // since all prior inputs were green. It's important to do this during
                // this loop, because it's possible that one of our input queries will
                // re-execute and may read one of our earlier outputs
                // (e.g., in a scenario where we do something like
                // `e = Entity::new(..); query(e);` and `query` reads a field of `e`).
                //
                // NB. Accumulators are also outputs, but the above logic doesn't
                // quite apply to them. Since multiple values are pushed, the first value
                // may be unchanged, but later values could be different.
                // In that case, however, the data accumulated
                // by this function cannot be read until this function is marked green,
                // so even if we mark them as valid here, the function will re-execute
                // and overwrite the contents.
                dependency_index.mark_validated_output(zalsa, database_key_index);
            }
        }
    }
    let result = VerifyResult::unchanged_with_accumulated(
        #[cfg(feature = "accumulator")]
        inputs,
    );

    // This value is only read once the memo is verified. It's therefore safe
    // to write a non-final value here.
    #[cfg(feature = "accumulator")]
    old_revisions.accumulated_inputs.store(inputs);

    result
}

/// Check if this memo's cycle heads have all been finalized. If so, mark it verified final and
/// return true, if not return false.
fn validate_provisional(
    zalsa: &Zalsa,
    database_key_index: DatabaseKeyIndex,
    memo_revisions: &QueryRevisions,
    memo_verified_at: Revision,
    cycle_heads: &CycleHeads,
) -> bool {
    crate::tracing::trace!("{database_key_index:?}: validate_provisional({database_key_index:?})",);

    // Test if our cycle heads (with the same revision) are now finalized.
    for cycle_head in cycle_heads {
        let Some(provisional_status) = zalsa
            .lookup_ingredient(cycle_head.database_key_index.ingredient_index())
            .provisional_status(zalsa, cycle_head.database_key_index.key_index())
        else {
            return false;
        };

        match provisional_status {
            ProvisionalStatus::Provisional { .. } => return false,
            ProvisionalStatus::Final {
                iteration,
                verified_at,
                ..
            } => {
                // Only consider the cycle head if it is from the same revision as the memo
                if verified_at != memo_verified_at {
                    return false;
                }

                // It's important to also account for the iteration for the case where:
                // thread 1: `b` -> `a` (but only in the first iteration)
                //               -> `c` -> `b`
                // thread 2: `a` -> `b`
                //
                // If we don't account for the iteration, then `a` (from iteration 0) will be finalized
                // because its cycle head `b` is now finalized, but `b` never pulled `a` in the last iteration.
                if iteration != cycle_head.iteration_count.load() {
                    return false;
                }
            }
        }
    }
    // Relaxed is sufficient here because there are no other writes we need to ensure have
    // happened before marking this memo as verified-final.
    memo_revisions.verified_final.store(true, Ordering::Relaxed);
    true
}

/// If this is a provisional memo, validate that it was cached in the same iteration of the
/// same cycle(s) that we are still executing. If so, it is valid for reuse. This avoids
/// runaway re-execution of the same queries within a fixpoint iteration.
fn validate_same_iteration(
    zalsa: &Zalsa,
    zalsa_local: &ZalsaLocal,
    memo_database_key_index: DatabaseKeyIndex,
    memo_verified_at: Revision,
    cycle_heads: &CycleHeads,
) -> bool {
    crate::tracing::trace!("validate_same_iteration({memo_database_key_index:?})",);

    // This is an optimization to avoid unnecessary re-execution within the same revision.
    // Don't apply it when verifying memos from past revisions. We want them to re-execute
    // to verify their cycle heads and all participating queries.
    if memo_verified_at != zalsa.current_revision() {
        return false;
    }

    // Always return `false` for cycle initial values "unless" they are running in the same thread.
    if cycle_heads
        .iter_not_eq(memo_database_key_index)
        .next()
        .is_none()
    {
        // SAFETY: We do not access the query stack reentrantly.
        let on_stack = unsafe {
            zalsa_local.with_query_stack_unchecked(|stack| {
                stack
                    .iter()
                    .rev()
                    .any(|query| query.database_key_index == memo_database_key_index)
            })
        };

        return on_stack;
    }

    let cycle_heads_iter = TryClaimCycleHeadsIter::new(zalsa, cycle_heads);

    for cycle_head in cycle_heads_iter {
        match cycle_head {
            TryClaimHeadsResult::Cycle {
                head_iteration_count,
                memo_iteration_count: current_iteration_count,
                verified_at: head_verified_at,
            } => {
                if head_verified_at != memo_verified_at {
                    return false;
                }

                if head_iteration_count != current_iteration_count {
                    return false;
                }
            }
            _ => {
                return false;
            }
        }
    }

    true
}

/// VerifyResult::Unchanged if the memo's value and `changed_at` time is up-to-date in the
/// current revision. When this returns Unchanged with no cycle heads, it also updates the
/// memo's `verified_at` field if needed to make future calls cheaper.
///
/// Takes an [`ActiveQueryGuard`] argument because this function recursively
/// walks dependencies of `old_memo` and may even execute them to see if their
/// outputs have changed.
#[inline(never)]
pub(super) fn deep_verify_memo(
    db: RawDatabase,
    zalsa: &Zalsa,
    header: &MemoHeader,
    database_key_index: DatabaseKeyIndex,
    cycle_strategy: CycleRecoveryStrategy,
) -> VerifyResult {
    match header.revisions.origin.as_ref() {
        QueryOriginRef::Derived(edges) => {
            let is_provisional = header.may_be_provisional();

            // If the value is from the same revision but is still provisional, consider it changed
            // because we're now in a new iteration.
            if is_provisional {
                return VerifyResult::changed();
            }

            // If the old memo participate in a cycle, but the query doesn't have cycle handling,
            // always return changed.
            if cycle_strategy == CycleRecoveryStrategy::Panic && header.was_cycle_participant() {
                return VerifyResult::changed();
            }

            let verified_at = header.verified_at.load();

            let result = deep_verify_edges(
                db,
                zalsa,
                &header.revisions,
                verified_at,
                edges,
                database_key_index,
            );

            if result.is_unchanged() {
                header.mark_as_verified(zalsa, database_key_index);
            }

            result
        }

        QueryOriginRef::Assigned(_) => {
            // If the value was assigned by another query,
            // and that query were up-to-date,
            // then we would have updated the `verified_at` field already.
            // So the fact that we are here means that it was not specified
            // during this revision or is otherwise stale.
            VerifyResult::changed()
        }
        QueryOriginRef::DerivedUntracked(_) => {
            // Untracked inputs? Have to assume that it changed.
            VerifyResult::changed()
        }
    }
}

/// `Some` if the memo's value and `changed_at` time is still valid in this revision.
/// Does only a shallow O(1) check, doesn't walk the dependencies.
#[inline(never)]
pub(super) fn shallow_verify_memo(
    zalsa: &Zalsa,
    database_key_index: DatabaseKeyIndex,
    header: &MemoHeader,
) -> ShallowUpdate {
    let verified_at = header.verified_at.load();
    let revision_now = zalsa.current_revision();

    if verified_at == revision_now {
        return ShallowUpdate::Verified;
    }

    let last_changed = zalsa.last_changed_revision(header.revisions.durability);
    crate::tracing::trace!(
        "{database_key_index:?}: check_durability({database_key_index:#?}, last_changed={:?} <= verified_at={:?}) = {:?}",
        last_changed,
        verified_at,
        last_changed <= verified_at,
    );
    if last_changed <= verified_at {
        ShallowUpdate::HigherDurability
    } else {
        ShallowUpdate::No
    }
}

#[inline(never)]
pub(super) fn update_shallow(
    zalsa: &Zalsa,
    database_key_index: DatabaseKeyIndex,
    header: &MemoHeader,
    update: ShallowUpdate,
) {
    if let ShallowUpdate::HigherDurability = update {
        header.mark_as_verified(zalsa, database_key_index);
        header.mark_outputs_as_verified(zalsa, database_key_index);
    }
}

/// Validates this memo if it is a provisional memo. Returns true for:
/// * non provisional memos
/// * provisional memos that have been successfully marked as verified final, that is, its
///   cycle heads have all been finalized.
/// * provisional memos that have been created in the same revision and iteration and are part of the same cycle.
#[inline(never)]
pub(super) fn validate_may_be_provisional(
    zalsa: &Zalsa,
    zalsa_local: &ZalsaLocal,
    database_key_index: DatabaseKeyIndex,
    header: &MemoHeader,
) -> bool {
    if !header.may_be_provisional() {
        return true;
    }

    let cycle_heads = header.cycle_heads();

    if cycle_heads.is_empty() {
        return true;
    }

    let verified_at = header.verified_at.load();

    validate_provisional(
        zalsa,
        database_key_index,
        &header.revisions,
        verified_at,
        cycle_heads,
    ) || validate_same_iteration(
        zalsa,
        zalsa_local,
        database_key_index,
        verified_at,
        cycle_heads,
    )
}

#[derive(Copy, Clone, Eq, PartialEq)]
pub(super) enum ShallowUpdate {
    /// The memo is from this revision and has already been verified
    Verified,

    /// The revision for the memo's durability hasn't changed. It can be marked as verified
    /// in this revision.
    HigherDurability,

    /// The memo requires a deep verification.
    No,
}

impl ShallowUpdate {
    pub(super) fn yes(&self) -> bool {
        matches!(
            self,
            ShallowUpdate::Verified | ShallowUpdate::HigherDurability
        )
    }
}
