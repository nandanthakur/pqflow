//! One model over sources of different kinds. The join of two servers needs both of them at once, so
//! it is a suite of its own: `dev/run mixed`.
#![cfg(any(feature = "sqlite", all(feature = "postgres", feature = "mysql")))]

use crate::common::TempProject;
use std::process::Command;

/// Runs `command` and returns what it printed; it has to succeed.
fn output(command: &mut Command) -> String {
    let o = command.output().unwrap();
    let printed = String::from_utf8_lossy(&o.stdout).into_owned();
    let errors = String::from_utf8_lossy(&o.stderr);
    assert!(o.status.success(), "{command:?}: {printed}{errors}");
    printed
}

fn pqflow(p: &TempProject) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pqflow"));
    command.arg("-p").arg(p.path());
    command
}

#[cfg(feature = "sqlite")]
fn sqlite(p: &TempProject, file: &str, sql: &str) -> String {
    output(Command::new("sqlite3").arg(p.path().join(file)).arg(sql))
}

/// Two databases have a table of the same name, and the result goes to a third.
#[cfg(feature = "sqlite")]
#[test]
fn a_model_joins_two_databases_a_csv_and_a_json_file() {
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        r#"output_dir = "out"
[sources]
shop_orders = { type = "sqlite", connection = "shop.db", table = "orders" }
billing_orders = { type = "sqlite", connection = "billing.db", table = "orders" }
customers = "customers.csv"
products = "products.json"
[models.revenue]
publish = { type = "sqlite", connection = "bi.db", table = "revenue" }
[tests.joined]
id = ["not_null", "unique"]
"#,
    );
    sqlite(
        &p,
        "shop.db",
        "CREATE TABLE orders (id INTEGER, customer_id INTEGER, product TEXT, amount REAL);
         INSERT INTO orders VALUES (1, 10, 'p1', 100), (2, 11, 'p2', 50), (3, 10, 'p2', 25), (4, 12, 'p1', 10);",
    );
    // Order 3 has no bill.
    sqlite(
        &p,
        "billing.db",
        "CREATE TABLE orders (id INTEGER, paid REAL);
         INSERT INTO orders VALUES (1, 100), (2, 20), (4, 10);",
    );
    p.write(
        "customers.csv",
        "customer_id,country\n10,SE\n11,NO\n12,SE\n",
    );
    p.write(
        "products.json",
        "{\"product\":\"p1\",\"category\":\"tools\"}\n{\"product\":\"p2\",\"category\":\"toys\"}\n",
    );
    p.write(
        "models/joined.sql",
        "SELECT s.id, c.country, p.category, s.amount, COALESCE(b.paid, 0) AS paid
         FROM shop_orders s
         LEFT JOIN billing_orders b ON b.id = s.id
         JOIN customers c ON c.customer_id = s.customer_id
         JOIN products p ON p.product = s.product",
    );
    p.write(
        "models/revenue.sql",
        "SELECT country, category, SUM(amount) AS billed, SUM(paid) AS paid
         FROM joined GROUP BY country, category",
    );

    output(pqflow(&p).args(["run", "--test"]));

    let published = sqlite(
        &p,
        "bi.db",
        "SELECT country, category, billed, paid FROM revenue ORDER BY country, category",
    );
    assert_eq!(
        published.lines().collect::<Vec<_>>(),
        [
            "NO|toys|50.0|20.0",
            "SE|tools|110.0|110.0",
            "SE|toys|25.0|0.0"
        ]
    );
}

/// Both servers have the same rows in `orders`, so each is joined to the next one of the other: a
/// column that came from the wrong server would show.
#[cfg(all(feature = "postgres", feature = "mysql"))]
#[test]
#[ignore = "needs both servers: dev/run mixed"]
fn a_model_joins_postgres_and_mysql() {
    let url = |name: &str| std::env::var(name).expect("set by scripts/db-test.sh");
    let p = TempProject::new();
    p.write(
        "pqflow.toml",
        r#"output_dir = "out"
[sources]
shop = { type = "postgres", connection = "${SHOP_DB}", table = "orders" }
billing = { type = "mysql", connection = "${BILLING_DB}", table = "orders" }
"#,
    );
    p.write(
        "models/m.sql",
        "SELECT s.id, s.country, b.id AS billing_id, b.amount
         FROM shop s JOIN billing b ON b.id = s.id + 1",
    );
    let connected = |args: &[&str]| {
        output(
            pqflow(&p)
                .env("SHOP_DB", url("PQFLOW_POSTGRES_TEST_URL"))
                .env("BILLING_DB", url("PQFLOW_MYSQL_TEST_URL"))
                .args(args),
        )
    };

    connected(&["run"]);

    let table = connected(&["query", "SELECT * FROM m ORDER BY id"]);
    let rows: Vec<String> = table
        .lines()
        .filter(|line| line.starts_with('|'))
        .skip(1)
        .map(|line| line.split_whitespace().collect())
        .collect();
    assert_eq!(
        rows,
        ["|1|DE|2|3.25|", "|2|de|3|7.00|", "|3||4|12345678.90|"]
    );
}
