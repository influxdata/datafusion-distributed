use crate::execution_plans::{DistributedLeafExec, MetricsWrapperExec};
use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNodeIterator, TreeNodeRecursion};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use std::borrow::Borrow;
use std::sync::Arc;

/// Stand-in for the `ExecutionPlan::apply_expressions` and
/// `ExecutionPlan::dynamic_expressions_produced` methods that DataFusion 55 introduced.
///
/// DataFusion 54 offers no way for a node to report its expressions, so they are read from the
/// operators that are known to own them: the DataFusion operators that consume or produce
/// dynamic filters plus the ones that evaluate expressions, and this crate's wrapper nodes. Any
/// other node, including custom extension nodes, is treated as having no expressions.
pub trait ExecutionPlanExpressions {
    /// Applies `f` to each root expression that this node owns, without descending into
    /// expression children or child plans.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion>;

    /// Returns the dynamic expressions produced by this node, not including the ones produced
    /// by its children.
    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>>;
}

impl ExecutionPlanExpressions for dyn ExecutionPlan {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if let Some(leaf) = self.downcast_ref::<DistributedLeafExec>() {
            return leaf.original.apply_expressions(f);
        }
        if let Some(wrapper) = self.downcast_ref::<MetricsWrapperExec>() {
            return wrapper.inner().apply_expressions(f);
        }
        if let Some(node) = self.downcast_ref::<DataSourceExec>() {
            let data_source = node.data_source();
            #[cfg(any(feature = "integration", test))]
            if let Some(config) = data_source
                .downcast_ref::<crate::test_utils::work_unit_file_scan::WorkUnitFileScanConfig>(
            ) {
                return apply_file_scan_expressions(&config.fsc, f);
            }
            return match data_source.downcast_ref::<FileScanConfig>() {
                Some(config) => apply_file_scan_expressions(config, f),
                None => Ok(TreeNodeRecursion::Continue),
            };
        }
        if let Some(node) = self.downcast_ref::<FilterExec>() {
            return apply_expression_roots([node.predicate()], f);
        }
        if let Some(node) = self.downcast_ref::<ProjectionExec>() {
            return apply_expression_roots(node.expr().iter().map(|e| &e.expr), f);
        }
        if let Some(node) = self.downcast_ref::<RepartitionExec>() {
            return match node.partitioning() {
                Partitioning::Hash(exprs, _) => apply_expression_roots(exprs, f),
                _ => Ok(TreeNodeRecursion::Continue),
            };
        }
        if let Some(node) = self.downcast_ref::<HashJoinExec>() {
            let join_keys = node
                .on()
                .iter()
                .flat_map(|(left, right)| [Arc::clone(left), Arc::clone(right)]);
            let filter = node
                .filter()
                .into_iter()
                .map(|filter| Arc::clone(filter.expression()));
            let dynamic_filter = node
                .dynamic_filter_expr()
                .into_iter()
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>);
            return apply_expression_roots(join_keys.chain(filter).chain(dynamic_filter), f);
        }
        if let Some(node) = self.downcast_ref::<SortExec>() {
            let dynamic_filter = node
                .dynamic_filter_expr()
                .map(|filter| filter as Arc<dyn PhysicalExpr>);
            return apply_expression_roots(
                node.expr()
                    .iter()
                    .map(|sort_expr| Arc::clone(&sort_expr.expr))
                    .chain(dynamic_filter),
                f,
            );
        }
        if let Some(node) = self.downcast_ref::<AggregateExec>() {
            let group_by = node.group_expr().input_exprs();
            let aggregates = node.aggr_expr().iter().flat_map(|aggr| {
                let expressions = aggr.all_expressions();
                expressions
                    .args
                    .into_iter()
                    .chain(expressions.order_by_exprs)
            });
            let filters = node.filter_expr().iter().flatten().cloned();
            let dynamic_filter = node
                .dynamic_filter_expr()
                .into_iter()
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>);
            return apply_expression_roots(
                group_by
                    .into_iter()
                    .chain(aggregates)
                    .chain(filters)
                    .chain(dynamic_filter),
                f,
            );
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        if let Some(node) = self.downcast_ref::<HashJoinExec>() {
            return (node.dynamic_filter_expr().into_iter())
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>)
                .collect();
        }
        if let Some(node) = self.downcast_ref::<SortExec>() {
            return (node.dynamic_filter_expr().into_iter())
                .map(|filter| filter as Arc<dyn PhysicalExpr>)
                .collect();
        }
        if let Some(node) = self.downcast_ref::<AggregateExec>() {
            return (node.dynamic_filter_expr().into_iter())
                .map(|filter| Arc::clone(filter) as Arc<dyn PhysicalExpr>)
                .collect();
        }
        vec![]
    }
}

impl<T: ExecutionPlan> ExecutionPlanExpressions for T {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        (self as &dyn ExecutionPlan).apply_expressions(f)
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        (self as &dyn ExecutionPlan).dynamic_expressions_produced()
    }
}

fn apply_file_scan_expressions(
    config: &FileScanConfig,
    f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
) -> Result<TreeNodeRecursion> {
    let file_source = config.file_source();
    let projection = file_source
        .projection()
        .into_iter()
        .flat_map(|projection| projection.iter().map(|e| Arc::clone(&e.expr)));
    apply_expression_roots(file_source.filter().into_iter().chain(projection), f)
}

fn apply_expression_roots<E: Borrow<Arc<dyn PhysicalExpr>>>(
    exprs: impl IntoIterator<Item = E>,
    f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
) -> Result<TreeNodeRecursion> {
    exprs.into_iter().apply_until_stop(|expr| f(expr.borrow()))
}
