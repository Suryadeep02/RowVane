mod common;
use rowvane_core::sql::bind;

#[test]
fn permits_the_finite_stage_a_language() {
    let c = common::catalog();
    for sql in [
        "SELECT id, amount FROM orders",
        "SELECT o.id AS order_id FROM orders AS o WHERE o.amount >= -10",
        "SELECT COUNT(*) AS n, COUNT(amount) AS priced, SUM(amount) AS total FROM orders",
        "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id",
        "SELECT COUNT(*) AS n FROM orders GROUP BY customer_id",
        "SELECT c.segment, SUM(o.amount) AS total FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.segment",
        "SELECT id FROM orders WHERE NOT (amount = NULL OR amount < 0) AND active = TRUE",
        "SELECT id FROM orders WHERE amount IS NULL OR amount IS NOT NULL",
        "/* ordinary comment */ SELECT id FROM orders; -- still one statement\n",
    ] {
        assert!(bind(sql, &c).is_ok(), "rejected {sql}: {:?}", bind(sql, &c));
    }
}

#[test]
fn recursively_rejects_every_unselected_production_without_catalog_changes() {
    let c = common::catalog();
    let before = c.clone();
    for sql in [
        "SELECT * FROM orders",
        "SELECT o.* FROM orders o",
        "SELECT DISTINCT id FROM orders",
        "SELECT id FROM orders ORDER BY id",
        "SELECT id FROM orders LIMIT 1",
        "SELECT id FROM orders OFFSET 1",
        "SELECT id FROM orders FETCH FIRST 1 ROW ONLY",
        "SELECT TOP 1 id FROM orders",
        "SELECT id INTO copied FROM orders",
        "WITH x AS (SELECT id FROM orders) SELECT id FROM x",
        "SELECT id FROM orders UNION SELECT id FROM orders",
        "SELECT id FROM (SELECT id FROM orders) x",
        "SELECT id+1 FROM orders",
        "SELECT ABS(amount) FROM orders",
        "SELECT CAST(id AS TEXT) FROM orders",
        "SELECT id FROM orders WHERE amount = (SELECT id FROM orders)",
        "SELECT id FROM orders WHERE amount = COALESCE(amount,0)",
        "SELECT id FROM orders WHERE id IN (1,2)",
        "SELECT id FROM orders WHERE id BETWEEN 1 AND 2",
        "SELECT id FROM orders WHERE active IS TRUE",
        "SELECT COUNT(DISTINCT amount) AS n FROM orders",
        "SELECT SUM(amount+1) AS total FROM orders",
        "SELECT COUNT(1) AS n FROM orders",
        "SELECT COUNT(*) FILTER (WHERE active = TRUE) AS n FROM orders",
        "SELECT COUNT(*) OVER () AS n FROM orders",
        "SELECT COUNT(*) AS n FROM orders HAVING COUNT(*)>0",
        "SELECT id FROM orders GROUP BY id",
        "SELECT id FROM orders o, customers c",
        "SELECT o.id FROM orders o LEFT JOIN customers c ON o.customer_id=c.id",
        "SELECT o.id FROM orders o CROSS JOIN customers c",
        "SELECT o.id FROM orders o JOIN orders p ON o.id=p.id",
        "SELECT o.id FROM orders o JOIN customers c USING(id)",
        "SELECT o.id FROM orders o JOIN customers c ON o.customer_id<c.id",
        "SELECT o.id FROM orders o JOIN customers c ON o.id=o.customer_id",
        "SELECT o.id FROM orders o JOIN customers c ON o.customer_id=c.id JOIN orders p ON p.id=c.id",
        "SELECT id FROM orders; DELETE FROM orders",
        "DELETE FROM orders",
        "COPY orders TO '/tmp/x'",
        "SELECT id FROM orders WHERE id = ?",
        "SELECT id FROM orders TABLESAMPLE BERNOULLI (10)",
        "SELECT id FROM orders o(renamed)",
        "SELECT id FROM orders FOR UPDATE",
        "SELECT SUM(amount ORDER BY id) AS total FROM orders",
        "SELECT id FROM orders WHERE NOT (id=1 OR ABS(amount)>2)",
    ] {
        assert!(bind(sql, &c).is_err(), "accepted {sql}");
        assert_eq!(c, before);
    }
}

#[test]
fn rejects_sql_length_and_deep_or_excessive_expression_work() {
    let c = common::catalog();
    assert!(
        bind(
            &format!("SELECT id FROM orders -- {}", "x".repeat(32_768)),
            &c
        )
        .is_err()
    );
    assert!(
        bind(
            &format!(
                "SELECT id FROM orders WHERE {}id=1{}",
                "(".repeat(100),
                ")".repeat(100)
            ),
            &c
        )
        .is_err()
    );
    let columns = (0..2_001)
        .map(|i| format!("id AS x{i}"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(
        bind(&format!("SELECT {columns} FROM orders"), &c)
            .unwrap_err()
            .code,
        "LIMIT_EXCEEDED"
    );
}
