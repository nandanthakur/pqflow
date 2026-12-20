//! Column lineage (M31): which source or model columns each output column of a
//! model's logical plan reads, one hop. A source or model is a boundary: the walk
//! names it and does not go past it.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::JoinType;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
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

/// The lineage of each output column of `plan`, by column name.
pub fn trace(plan: &LogicalPlan, known: &Boundaries) -> Vec<(String, Lineage)> {
    let names = plan.schema().fields().iter().map(|f| f.name().clone());
    names.zip(walk(plan, known)).collect()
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
            let left = walk(&j.left, known);
            let right = walk(&j.right, known);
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
        .unwrap_or(true);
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
