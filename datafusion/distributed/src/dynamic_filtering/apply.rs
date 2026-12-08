use crate::MaybeEncoded;
use crate::codec::decode_physical_expr;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use std::sync::Arc;

/// Applies a `source` dynamic filter expression to a `target` dynamic filter expression.
///
/// Copies the predicate in its original producer column space and its completion state,
/// preserving the target consumer's column mapping. Using `source.current()` instead would
/// apply the source consumer's mapping before the target's mapping.
pub(crate) fn apply_dynamic_filter_update(
    target: &Arc<DynamicFilterPhysicalExpr>,
    source: &MaybeEncoded<Arc<dyn PhysicalExpr>>,
    source_schema: &Schema,
    task_ctx: &TaskContext,
) -> Result<()> {
    let source = match source {
        MaybeEncoded::Decoded(source) => Arc::clone(source),
        MaybeEncoded::Encoded(_) => {
            decode_physical_expr(&source.to_proto(task_ctx)?, source_schema, task_ctx)?
        }
    };
    let Some(source) = source.downcast_ref::<DynamicFilterPhysicalExpr>() else {
        return internal_err!("expected a dynamic filter update");
    };
    update_from(target, source)
}

/// Equivalent of `DynamicFilterPhysicalExpr::update_from`, which DataFusion 54 lacks.
///
/// `DynamicFilterPhysicalExpr::update` remaps the new predicate through the instance's remapped
/// children before storing it, so it is called on an instance sharing `target`'s state whose
/// children map onto themselves, which stores the source predicate unchanged.
fn update_from(
    target: &Arc<DynamicFilterPhysicalExpr>,
    source: &DynamicFilterPhysicalExpr,
) -> Result<()> {
    let source_state = source.inner();
    let target_state = target.inner();
    if target_state.expression_id != source_state.expression_id {
        return internal_err!(
            "Cannot update dynamic filters with different expression IDs: {} and {}",
            target_state.expression_id,
            source_state.expression_id
        );
    }
    // Consumers may have stopped tracking this filter after completion.
    if target_state.is_complete {
        return Ok(());
    }
    // Both share the same state already.
    if target_state.generation == source_state.generation
        && Arc::ptr_eq(&target_state.expr, &source_state.expr)
    {
        return Ok(());
    }
    let original_children = target.original_children().to_vec();
    let unmapped = Arc::clone(target).with_new_children(original_children)?;
    let Some(unmapped) = unmapped.downcast_ref::<DynamicFilterPhysicalExpr>() else {
        return internal_err!("expected a dynamic filter");
    };
    unmapped.update(source_state.expr)?;
    if source_state.is_complete {
        unmapped.mark_complete();
    }
    Ok(())
}
