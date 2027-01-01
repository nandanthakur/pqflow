//! Column lineage (M31): which source or model columns each output column of a
//! model's logical plan reads, one hop. A source or model is a boundary: the walk
//! names it and does not go past it.
//!
//! The plan is the one before optimisation. A boundary is a `TableScan`, or the
//! `SubqueryAlias` of a view the planner inlined, recognised by its name and schema.
//! What the walk can't follow (a subquery in an expression, `DISTINCT ON`, grouping
//! sets, an unknown node) gives a reason instead of columns.

use crate::events::outcomes::TracedColumn;
use crate::project::dag::Model;
use crate::project::vars::plan_model;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{JoinConstraint, JoinType};
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use datafusion::prelude::SessionContext;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// A column of a source or model.
#[derive(Serialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ColumnRef {
    pub table: String,
    pub column: String,
}

/// What a column reads, or why that can't be followed.
pub type Lineage = Result<BTreeSet<ColumnRef>, String>;

/// Every source and model name with its column names and types, to recognise
/// a view that the planner inlined as a `SubqueryAlias`.
pub type Boundaries = BTreeMap<String, Vec<(String, DataType)>>;

/// The columns of `model`, whose inputs are registered in `ctx`, and what each is made of.
pub(crate) async fn trace_model(
    ctx: &SessionContext,
    model: &Model,
) -> anyhow::Result<Vec<TracedColumn>> {
    let df = plan_model(ctx, model).await?;
    let mut known = Boundaries::new();
    for table in model.sources.iter().chain(&model.deps) {
        let schema = ctx.table_provider(table.as_str()).await?.schema();
        let columns = schema.fields().iter();
        let columns = columns.map(|f| (f.name().clone(), f.data_type().clone()));
        known.insert(table.clone(), columns.collect());
    }
    let types = df.schema().fields().iter().map(|f| f.data_type());
    let traced = trace(df.logical_plan(), &known).into_iter().zip(types);
    let traced = traced.map(|((name, lineage), data_type)| TracedColumn {
        name,
        data_type: data_type.to_string(),
        reads: lineage.ok().map(|from| {
            let from = from.into_iter().map(|c| (c.table, c.column));
            from.collect()
        }),
    });
    Ok(traced.collect())
}

/// The lineage of each output column of `plan`, by column name.
pub fn trace(plan: &LogicalPlan, known: &Boundaries) -> Vec<(String, Lineage)> {
    let names = plan.schema().fields().iter().map(|f| f.name().clone());
    let traced: Vec<(String, Lineage)> = names.zip(walk(plan, known)).collect();
    // Columns are matched by name, so a repeated name can't be told apart.
    let repeated: BTreeSet<String> = traced
        .iter()
        .enumerate()
        .filter(|(i, (n, _))| traced[..*i].iter().any(|(m, _)| m == n))
        .map(|(_, (n, _))| n.clone())
        .collect();
    traced
        .into_iter()
        .map(|(name, lineage)| match repeated.contains(&name) {
            true => {
                let reason = format!("duplicate column name '{name}'");
                (name, Err(reason))
            }
            false => (name, lineage),
        })
        .collect()
}

fn failed(plan: &LogicalPlan, reason: impl Into<String>) -> Vec<Lineage> {
    let reason = reason.into();
    vec![Err(reason); plan.schema().fields().len()]
}

fn walk(plan: &LogicalPlan, known: &Boundaries) -> Vec<Lineage> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let table = scan.table_name.table().to_string();
            if !known.contains_key(&table) {
                return failed(
                    plan,
                    format!("reads '{table}', which is not a source or model"),
                );
            }
            plan.schema()
                .fields()
                .iter()
                .map(|f| Ok(BTreeSet::from([cref(&table, f.name())])))
                .collect()
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let name = alias.alias.table();
            let fields = alias.input.schema().fields();
            let is_view = known.get(name).is_some_and(|cols| {
                cols.len() == fields.len()
                    && cols
                        .iter()
                        .zip(fields)
                        .all(|((n, t), f)| n == f.name() && t == f.data_type())
            });
            if is_view {
                return fields
                    .iter()
                    .map(|f| Ok(BTreeSet::from([cref(name, f.name())])))
                    .collect();
            }
            walk(&alias.input, known)
        }
        LogicalPlan::Projection(p) => exprs(&p.expr, &p.input, &walk(&p.input, known)),
        LogicalPlan::Aggregate(a) => {
            if a.group_expr
                .iter()
                .any(|e| matches!(e, Expr::GroupingSet(_)))
            {
                return failed(plan, "grouping sets");
            }
            let all: Vec<Expr> = a.group_expr.iter().chain(&a.aggr_expr).cloned().collect();
            exprs(&all, &a.input, &walk(&a.input, known))
        }
        LogicalPlan::Window(w) => {
            let input = walk(&w.input, known);
            let window = exprs(&w.window_expr, &w.input, &input);
            input.into_iter().chain(window).collect()
        }
        LogicalPlan::Join(j) => {
            let mut left = walk(&j.left, known);
            let mut right = walk(&j.right, known);
            if j.join_constraint == JoinConstraint::Using {
                // The plan keeps one side's key column, but the key is both sides'.
                for (l, r) in &j.on {
                    let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
                        continue;
                    };
                    let at = (
                        j.left.schema().index_of_column(l),
                        j.right.schema().index_of_column(r),
                    );
                    if let (Ok(li), Ok(ri)) = at {
                        let both = merge([left[li].clone(), right[ri].clone()].into_iter());
                        left[li] = both.clone();
                        right[ri] = both;
                    }
                }
            }
            match j.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    left.into_iter().chain(right).collect()
                }
                JoinType::LeftSemi | JoinType::LeftAnti => left,
                JoinType::RightSemi | JoinType::RightAnti => right,
                _ => failed(plan, "mark join"),
            }
        }
        LogicalPlan::Union(u) => {
            let branches: Vec<Vec<Lineage>> = u.inputs.iter().map(|i| walk(i, known)).collect();
            (0..plan.schema().fields().len())
                .map(|i| merge(branches.iter().map(|b| b[i].clone())))
                .collect()
        }
        LogicalPlan::Filter(f) => walk(&f.input, known),
        LogicalPlan::Sort(s) => walk(&s.input, known),
        LogicalPlan::Limit(l) => walk(&l.input, known),
        LogicalPlan::Repartition(r) => walk(&r.input, known),
        LogicalPlan::Distinct(Distinct::All(input)) => walk(input, known),
        LogicalPlan::Distinct(Distinct::On(_)) => failed(plan, "DISTINCT ON"),
        LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_) => {
            vec![Ok(BTreeSet::new()); plan.schema().fields().len()]
        }
        other => {
            // LogicalPlan has no node-name accessor; its display text starts with the name.
            let text = other.display().to_string();
            let node = text.split(':').next().unwrap_or("plan");
            failed(plan, format!("{node} node"))
        }
    }
}

fn cref(table: &str, column: &str) -> ColumnRef {
    ColumnRef {
        table: table.to_string(),
        column: column.to_string(),
    }
}

fn merge(parts: impl Iterator<Item = Lineage>) -> Lineage {
    let mut out = BTreeSet::new();
    for part in parts {
        out.extend(part?);
    }
    Ok(out)
}

/// The lineage of each expression: the input columns it references, resolved
/// against `input`'s schema.
fn exprs(list: &[Expr], input: &LogicalPlan, below: &[Lineage]) -> Vec<Lineage> {
    list.iter().map(|e| expr(e, input, below)).collect()
}

fn expr(e: &Expr, input: &LogicalPlan, below: &[Lineage]) -> Lineage {
    let has_subquery = e
        .exists(|x| {
            Ok(matches!(
                x,
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
            ))
        })
        .map_err(|err| err.to_string())?;
    if has_subquery {
        return Err("subquery in expression".to_string());
    }
    merge(e.column_refs().into_iter().map(|c| {
        let at = input
            .schema()
            .index_of_column(c)
            .map_err(|_| format!("cannot resolve column '{}'", c.name))?;
        below[at].clone()
    }))
}
