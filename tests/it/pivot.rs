//! `PIVOT` and `UNPIVOT`.

use crate::common::TempProject;
use datafusion::arrow::util::display::array_value_to_string;
use pqflow::internals::runner::{self, RunOptions};
use pqflow::internals::{load_project, query, Work};

fn project(sql: &str) -> TempProject {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        "output_dir = \"out\"\n[sources]\nbudget = \"budget.csv\"\nwide = \"wide.csv\"\n",
    );
    p.write(
        "budget.csv",
        "account,month,amount,pieces\nrent,jan,10,1\nrent,feb,20,1\nrent,feb,5,2\ntea,jan,3,9\n",
    );
    p.write(
        "wide.csv",
        "account,jan,feb,note\nrent,10,20.5,x\ntea,3,,y\n",
    );
    p.write("models/m.sql", sql);
    p
}

/// The names of the columns of `m`, and its rows.
async fn table(sql: &str) -> anyhow::Result<Vec<String>> {
    let p = project(sql);
    let loaded = load_project(p.path())?;
    let work = Work::on(&loaded);
    runner::run_with(&work, &RunOptions::default()).await?;
    let found = query::query(&work, "SELECT * FROM m ORDER BY 1, 2").await?;
    let names = found.schema().fields().iter().map(|f| f.name().as_str());
    let mut lines = vec![names.collect::<Vec<_>>().join("|")];
    for batch in found.collect().await? {
        for row in 0..batch.num_rows() {
            let cells = batch
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, row).unwrap());
            lines.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    Ok(lines)
}

#[tokio::test]
async fn rows_become_columns() {
    for (sql, expected) in [
        (
            "SELECT * FROM (SELECT account, month, amount FROM budget) \
             PIVOT (SUM(amount) FOR month IN ('jan', 'feb'))",
            ["account|jan|feb", "rent|10|25", "tea|3|"],
        ),
        // `pieces` is in no aggregate, so each value of it is a group.
        (
            "SELECT p.account, p.pieces, p.january FROM budget \
             PIVOT (SUM(amount) FOR month IN ('jan' AS january)) AS p WHERE p.january > 1",
            ["account|pieces|january", "rent|1|10", "tea|9|3"],
        ),
        (
            "WITH b AS (SELECT * FROM budget) SELECT * FROM b \
             PIVOT (SUM(amount) AS total, COUNT(pieces) FILTER (WHERE pieces > 1) AS n \
             FOR month IN ('jan', 'feb'))",
            [
                "account|jan_total|jan_n|feb_total|feb_n",
                "rent|10|0|25|1",
                "tea|3|1||0",
            ],
        ),
        (
            "SELECT * FROM (SELECT account, month, amount FROM budget) \
             PIVOT (SUM(amount) FOR month IN ('feb') DEFAULT ON NULL (0))",
            ["account|feb", "rent|25", "tea|0"],
        ),
    ] {
        assert_eq!(table(sql).await.unwrap(), expected, "{sql}");
    }
}

#[tokio::test]
async fn columns_become_rows() {
    let sql = "SELECT * FROM wide UNPIVOT (amount FOR month IN (jan, feb))";
    let expected = [
        "account|note|month|amount",
        "rent|x|feb|20.5",
        "rent|x|jan|10.0",
        "tea|y|jan|3.0",
    ];
    let mut rows = table(sql).await.unwrap();
    rows.sort();
    assert_eq!(rows, expected);
    let all = sql.replace("UNPIVOT", "UNPIVOT INCLUDE NULLS");
    assert_eq!(table(&all).await.unwrap().len(), 5);
}

#[tokio::test]
async fn what_cannot_be_planned_says_why() {
    for (pivot, wanted) in [
        (
            "PIVOT (SUM(amount) FOR month IN (ANY))",
            "PIVOT needs its values",
        ),
        (
            "PIVOT (SUM(amount) FOR month IN (SELECT month FROM budget))",
            "PIVOT needs its values",
        ),
        (
            "PIVOT (SUM(amount) FOR (month, pieces) IN ('jan'))",
            "one column after FOR",
        ),
        (
            "PIVOT (SUM(amount) FOR month IN (lower('A')))",
            "PIVOT needs a name for lower('A')",
        ),
        ("PIVOT (SUM(amount) FOR week IN ('jan'))", "week"),
        ("UNPIVOT (amount FOR x IN (week))", "week"),
    ] {
        let e = table(&format!("SELECT * FROM budget {pivot}"))
            .await
            .unwrap_err();
        let e = format!("{e:#}");
        assert!(e.contains(wanted), "{pivot}: {e}");
        assert!(e.contains("model 'm'"), "{pivot}: {e}");
    }
}
