//! `PIVOT` and `UNPIVOT`. DataFusion parses them, and has a hook for who can plan them.
//!
//! Each becomes what people write without it: an aggregate with a `FILTER` for each column, or a
//! `UNION ALL` of the columns. So lineage and a cluster see nothing new.
//!
//! Tests: `tests/it/pivot.rs`.

use datafusion::common::{plan_err, Column, DFSchema};
use datafusion::error::Result;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{lit, Expr, SessionContext};
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, ExprWithAlias, Function, Ident, NullInclusion,
    PivotValueSource, TableFactor, Value,
};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(crate) fn turn_on(ctx: &SessionContext) -> Result<()> {
    ctx.register_relation_planner(Arc::new(Pivots))
}

#[derive(Debug)]
struct Pivots;

impl RelationPlanner for Pivots {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let (plan, alias) = match relation {
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                alias,
            } => {
                let input = context.plan(*table)?;
                let pivot = Pivot {
                    aggregates: aggregate_functions,
                    columns: value_column,
                    values: value_source,
                    default: default_on_null,
                };
                (pivot.plan(input, context)?, alias)
            }
            TableFactor::Unpivot {
                table,
                value,
                name,
                columns,
                null_inclusion,
                alias,
            } => {
                let input = context.plan(*table)?;
                let unpivot = Unpivot {
                    value,
                    name,
                    columns,
                    keeps_nulls: matches!(null_inclusion, Some(NullInclusion::IncludeNulls)),
                };
                (unpivot.plan(input, context)?, alias)
            }
            other => return Ok(RelationPlanning::Original(Box::new(other))),
        };
        let planned = PlannedRelation::new(plan, alias);
        Ok(RelationPlanning::Planned(Box::new(planned)))
    }
}

struct Pivot {
    aggregates: Vec<ExprWithAlias>,
    columns: Vec<SqlExpr>,
    values: PivotValueSource,
    default: Option<SqlExpr>,
}

impl Pivot {
    fn plan(
        self,
        input: LogicalPlan,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<LogicalPlan> {
        let schema = Arc::clone(input.schema());
        let [by] = self.columns.as_slice() else {
            return plan_err!("PIVOT takes the values of one column after FOR");
        };
        let PivotValueSource::List(values) = self.values else {
            return plan_err!(
                "PIVOT needs its values, as in IN ('jan', 'feb'): the columns of a table can't \
                 depend on its rows"
            );
        };
        let by_column = context.sql_to_expr(by.clone(), &schema)?;
        let mut used: BTreeSet<Column> = by_column.column_refs().into_iter().cloned().collect();
        let default = self.default.map(|d| context.sql_to_expr(d, &schema));
        let default = default.transpose()?;

        let is_one = self.aggregates.len() == 1;
        let mut aggregates = Vec::new();
        let mut columns = Vec::new();
        for value in &values {
            let name = match &value.alias {
                Some(alias) => context.normalize_ident(alias.clone()),
                None => text_of(&value.expr)?,
            };
            for ExprWithAlias { expr, alias } in &self.aggregates {
                let SqlExpr::Function(function) = expr else {
                    return plan_err!("PIVOT needs aggregates such as SUM(amount), not {expr}");
                };
                let filtered = filtered(function, by, &value.expr);
                let aggregate = context.sql_to_expr(SqlExpr::Function(filtered), &schema)?;
                used.extend(aggregate.column_refs().into_iter().cloned());
                let suffix = match alias {
                    Some(alias) => Some(context.normalize_ident(alias.clone())),
                    None if is_one => None,
                    None => Some(function.name.to_string().to_lowercase()),
                };
                let name = match suffix {
                    Some(suffix) => format!("{name}_{suffix}"),
                    None => name.clone(),
                };
                let column = Expr::Column(Column::from_name(aggregate.schema_name().to_string()));
                let column = match &default {
                    Some(default) => coalesce(vec![column, default.clone()]),
                    None => column,
                };
                columns.push(column.alias(name));
                if !aggregates.contains(&aggregate) {
                    aggregates.push(aggregate);
                }
            }
        }
        let groups: Vec<Expr> = others(&schema, &used);
        let kept = groups.iter().cloned().chain(columns);
        LogicalPlanBuilder::from(input)
            .aggregate(groups.clone(), aggregates)?
            .project(kept.collect::<Vec<_>>())?
            .build()
    }
}

/// `function` over the rows where `by` is `value`.
fn filtered(function: &Function, by: &SqlExpr, value: &SqlExpr) -> Function {
    let is_value = SqlExpr::IsNotDistinctFrom(Box::new(by.clone()), Box::new(value.clone()));
    let filter = match &function.filter {
        None => is_value,
        Some(filter) => SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Nested(filter.clone())),
            op: BinaryOperator::And,
            right: Box::new(is_value),
        },
    };
    Function {
        filter: Some(Box::new(filter)),
        ..function.clone()
    }
}

/// The name of the column for a value without an alias.
fn text_of(value: &SqlExpr) -> Result<String> {
    match value {
        SqlExpr::Value(value) => Ok(match &value.value {
            Value::SingleQuotedString(text) => text.clone(),
            other => other.to_string(),
        }),
        other => plan_err!("PIVOT needs a name for {other}: write {other} AS name"),
    }
}

struct Unpivot {
    value: SqlExpr,
    name: Ident,
    columns: Vec<ExprWithAlias>,
    keeps_nulls: bool,
}

impl Unpivot {
    fn plan(
        self,
        input: LogicalPlan,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<LogicalPlan> {
        let schema = Arc::clone(input.schema());
        let SqlExpr::Identifier(value) = self.value else {
            return plan_err!(
                "UNPIVOT needs the name of one column before FOR, not {}",
                self.value
            );
        };
        let (value, name) = (
            context.normalize_ident(value),
            context.normalize_ident(self.name),
        );
        let mut columns = Vec::with_capacity(self.columns.len());
        for ExprWithAlias { expr, alias } in self.columns {
            let Expr::Column(column) = context.sql_to_expr(expr.clone(), &schema)? else {
                return plan_err!("UNPIVOT needs the names of columns, not {expr}");
            };
            let text = match alias {
                Some(alias) => alias.value,
                None => column.name.clone(),
            };
            columns.push((column, text));
        }
        let used = columns.iter().map(|(column, _)| column.clone()).collect();
        let others = others(&schema, &used);
        let mut all: Option<LogicalPlanBuilder> = None;
        for (column, text) in columns {
            let column = Expr::Column(column);
            let mut rows = LogicalPlanBuilder::from(input.clone());
            if !self.keeps_nulls {
                rows = rows.filter(column.clone().is_not_null())?;
            }
            let added = [lit(text).alias(&name), column.alias(&value)];
            let rows = rows.project(others.iter().cloned().chain(added).collect::<Vec<_>>())?;
            all = Some(match all {
                Some(all) => all.union(rows.build()?)?,
                None => rows,
            });
        }
        match all {
            Some(all) => all.build(),
            None => plan_err!("UNPIVOT needs the names of columns"),
        }
    }
}

/// The columns of `schema` that aren't `used`.
fn others(schema: &DFSchema, used: &BTreeSet<Column>) -> Vec<Expr> {
    let columns = schema.columns().into_iter();
    columns
        .filter(|column| !used.contains(column))
        .map(Expr::Column)
        .collect()
}
