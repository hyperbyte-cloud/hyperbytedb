//! Query response compatibility tests.
//!
//! Verifies that SELECT queries return results matching the InfluxDB v1 JSON
//! response format: `{ "results": [{ "statement_id": 0, "series": [...] }] }`.
//!
//! Most SELECT tests require chDB and are marked `#[serial(chdb)]` (chDB exposes
//! one process-global server, so concurrent sessions must be serialized).

use hyperbytedb::adapters::http::router::QueryService;
use serial_test::serial;

use super::TestContext;

// ---------------------------------------------------------------------------
// Response shape
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn response_has_correct_top_level_shape() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx.query("testdb", "SELECT * FROM cpu").await.unwrap();

    assert_eq!(
        resp.results.len(),
        1,
        "Single statement should produce one result"
    );
    assert_eq!(resp.results[0].statement_id, 0);
    assert!(resp.results[0].error.is_none());
    assert!(resp.results[0].series.is_some());
}

#[tokio::test]
#[serial(chdb)]
async fn series_result_has_name_columns_values() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu,host=srv1 value=42.0 1000000000")
        .await
        .unwrap();

    let resp = ctx.query("testdb", "SELECT * FROM cpu").await.unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];

    assert_eq!(series.name, "cpu", "Series name should match measurement");
    assert!(
        series.columns.contains(&"time".to_string()),
        "Columns should include 'time'"
    );
    assert!(
        series.columns.contains(&"value".to_string()),
        "Columns should include field 'value'"
    );
    assert!(!series.values.is_empty(), "Values should not be empty");
    assert_eq!(
        series.values[0].len(),
        series.columns.len(),
        "Each row should have same length as columns"
    );
}

// ---------------------------------------------------------------------------
// SELECT basics
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn select_star_from_measurement() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=srv1 value=42.0 1000000000\ncpu,host=srv1 value=43.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx.query("testdb", "SELECT * FROM cpu").await.unwrap();
    assert!(!resp.results.is_empty());
    let stmt = &resp.results[0];
    assert!(stmt.error.is_none());
    let series = stmt.series.as_ref().unwrap();
    assert!(!series.is_empty());
    assert!(series[0].columns.contains(&"time".to_string()));
    assert!(series[0].columns.contains(&"value".to_string()));
    assert_eq!(series[0].values.len(), 2);
}

#[tokio::test]
#[serial(chdb)]
async fn select_specific_fields() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=42.0,count=10i 1000000000\ncpu value=43.0,count=11i 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx.query("testdb", "SELECT value FROM cpu").await.unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    assert!(
        series.columns.contains(&"time".to_string()),
        "SELECT should always include time"
    );
    assert!(
        series.columns.contains(&"value".to_string()),
        "Selected field should be in columns"
    );
    assert!(
        !series.columns.contains(&"count".to_string()),
        "Non-selected field should not appear"
    );
}

// ---------------------------------------------------------------------------
// Aggregate functions
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn aggregate_mean() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=10.0 1000000000\ncpu value=20.0 2000000000\ncpu value=30.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT mean(value) FROM cpu")
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    assert!(!series.values.is_empty());
    let mean_val = series.values[0]
        .iter()
        .find_map(|v| v.as_f64())
        .expect("mean should return a float");
    assert!(
        (mean_val - 20.0).abs() < 0.01,
        "mean(10, 20, 30) should be 20.0, got {}",
        mean_val
    );
}

#[tokio::test]
#[serial(chdb)]
async fn aggregate_count() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT count(value) FROM cpu")
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let count_val = series.values[0]
        .iter()
        .find_map(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .expect("count should return a number");
    assert_eq!(count_val, 2, "count of 2 points should be 2");
}

#[tokio::test]
#[serial(chdb)]
async fn aggregate_sum_min_max() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT sum(value), min(value), max(value) FROM cpu",
        )
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    assert!(!series.values.is_empty());

    let row = &series.values[0];
    let floats: Vec<f64> = row.iter().filter_map(|v| v.as_f64()).collect();
    assert!(
        floats.len() >= 3,
        "Expected at least 3 numeric values: {:?}",
        row
    );
    assert!(floats.contains(&6.0), "sum(1,2,3) should be 6.0");
    assert!(floats.contains(&1.0), "min(1,2,3) should be 1.0");
    assert!(floats.contains(&3.0), "max(1,2,3) should be 3.0");
}

#[tokio::test]
#[serial(chdb)]
async fn aggregate_first_last() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT first(value), last(value) FROM cpu")
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let row = &series.values[0];
    let floats: Vec<f64> = row.iter().filter_map(|v| v.as_f64()).collect();
    assert!(floats.contains(&1.0), "first(value) should be 1.0");
    assert!(floats.contains(&3.0), "last(value) should be 3.0");
}

#[tokio::test]
#[serial(chdb)]
async fn aggregate_median() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT median(value) FROM cpu")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let median = series.values[0]
        .iter()
        .find_map(|v| v.as_f64())
        .expect("median should return a float");
    assert!(
        (median - 2.0).abs() < 0.01,
        "median(1, 2, 3) should be 2.0, got {}",
        median
    );
}

#[tokio::test]
#[serial(chdb)]
async fn aggregate_spread() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=10.0 1000000000\ncpu value=30.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT spread(value) FROM cpu")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let spread = series.values[0]
        .iter()
        .find_map(|v| v.as_f64())
        .expect("spread should return a float");
    assert!(
        (spread - 20.0).abs() < 0.01,
        "spread(10, 30) = max-min = 20.0, got {}",
        spread
    );
}

// ---------------------------------------------------------------------------
// GROUP BY
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn group_by_time() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT mean(value) FROM cpu GROUP BY time(1s)")
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap();
    assert!(!series.is_empty());
    assert!(
        series[0].columns.contains(&"time".to_string()),
        "GROUP BY time should include time column"
    );
    assert!(
        series[0].values.len() >= 3,
        "Each second bucket should produce a row"
    );
}

#[tokio::test]
#[serial(chdb)]
async fn group_by_time_and_tag() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=a value=1.0 1000000000\ncpu,host=b value=2.0 1000000000\ncpu,host=a value=3.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu GROUP BY time(1s), host",
        )
        .await
        .unwrap();
    let series_list = resp.results[0].series.as_ref().unwrap();
    assert!(
        series_list.len() >= 2,
        "GROUP BY tag should split into separate series per tag value, got {} series",
        series_list.len()
    );

    let tags_present: Vec<_> = series_list
        .iter()
        .filter_map(|s| s.tags.as_ref().and_then(|t| t.get("host")))
        .collect();
    assert!(
        tags_present.iter().any(|v| v.as_str() == "a"),
        "Should have series for host=a"
    );
    assert!(
        tags_present.iter().any(|v| v.as_str() == "b"),
        "Should have series for host=b"
    );
}

#[tokio::test]
#[serial(chdb)]
async fn group_by_tag_only() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=a value=10.0 1000000000\ncpu,host=a value=20.0 2000000000\ncpu,host=b value=30.0 1000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT mean(value) FROM cpu GROUP BY host")
        .await
        .unwrap();
    let series_list = resp.results[0].series.as_ref().unwrap();
    assert!(
        series_list.len() >= 2,
        "GROUP BY tag alone should still split series"
    );
}

// ---------------------------------------------------------------------------
// FILL modes
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn fill_null() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu GROUP BY time(1s) FILL(null)",
        )
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
}

#[tokio::test]
#[serial(chdb)]
async fn fill_none() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu GROUP BY time(1s) FILL(none)",
        )
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
}

#[tokio::test]
#[serial(chdb)]
async fn fill_zero() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu GROUP BY time(1s) FILL(0)",
        )
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
}

#[tokio::test]
#[serial(chdb)]
async fn fill_previous() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu GROUP BY time(1s) FILL(previous)",
        )
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
}

#[tokio::test]
#[serial(chdb)]
async fn fill_linear() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=10.0 1000000000\ncpu value=30.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value) FROM cpu WHERE time >= 1000000000 AND time <= 3000000000 GROUP BY time(1s) FILL(linear)",
        )
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "FILL(linear) should be supported: {:?}",
        resp.results[0].error
    );
}

// ---------------------------------------------------------------------------
// WHERE clauses
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn where_time_range() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT * FROM cpu WHERE time >= 1000000000 AND time < 3000000000",
        )
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert!(!series.is_empty());
    assert!(
        series[0].values.len() <= 2,
        "WHERE time filter should restrict results"
    );
}

/// InfluxQL takes time as RFC3339 or `YYYY-MM-DD HH:MM:SS` strings. Passed
/// through as bare strings, chDB refused to compare them with the time column
/// and the whole query failed.
#[tokio::test]
#[serial(chdb)]
async fn where_time_accepts_date_time_strings() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    for q in [
        "SELECT count(value) FROM cpu WHERE time >= '1970-01-01T00:00:02Z'",
        "SELECT count(value) FROM cpu WHERE time >= '1970-01-01 00:00:02'",
        "SELECT count(value) FROM cpu WHERE '1970-01-01T00:00:02Z' <= time",
    ] {
        let resp = ctx.query("testdb", q).await.unwrap();
        assert!(
            resp.results[0].error.is_none(),
            "{q}: {:?}",
            resp.results[0].error
        );
        let series = resp.results[0].series.as_ref().unwrap();
        assert_eq!(series[0].values[0][1], serde_json::json!(2), "{q}");
    }
}

#[tokio::test]
#[serial(chdb)]
async fn where_tag_condition() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=a value=1.0 1000000000\ncpu,host=b value=2.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT * FROM cpu WHERE host = 'a'")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert_eq!(
        series[0].values.len(),
        1,
        "WHERE host='a' should return only 1 row"
    );
}

#[tokio::test]
#[serial(chdb)]
async fn where_tag_regex() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=server01 value=1.0 1000000000\ncpu,host=server02 value=2.0 2000000000\ncpu,host=client01 value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT * FROM cpu WHERE host =~ /^server/")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert_eq!(
        series[0].values.len(),
        2,
        "Regex filter should match only server01/server02"
    );
}

// ---------------------------------------------------------------------------
// Regex measurement matching
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn regex_measurement_matching() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu_a value=1.0 1000000000\ncpu_b value=2.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx.query("testdb", "SELECT * FROM /^cpu_/").await.unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    let names: Vec<&str> = series.iter().map(|s| s.name.as_str()).collect();
    assert!(
        names.contains(&"cpu_a") || names.contains(&"cpu_b"),
        "Regex measurement should match cpu_a and/or cpu_b, got: {:?}",
        names
    );
}

// ---------------------------------------------------------------------------
// Arithmetic expressions
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn arithmetic_expression() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu x=10.0 1000000000\ncpu x=20.0 2000000000")
        .await
        .unwrap();

    let resp = ctx
        .query("testdb", "SELECT mean(\"x\") * -1 + 100 FROM cpu")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let val = series.values[0]
        .iter()
        .find_map(|v| v.as_f64())
        .expect("arithmetic expression should return a float");
    assert!(
        (val - 85.0).abs() < 0.01,
        "mean(10, 20) * -1 + 100 = -15 + 100 = 85.0, got {}",
        val
    );
}

// ---------------------------------------------------------------------------
// Nested aggregates / transforms
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn nested_aggregate_non_negative_derivative() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu x=100 1000000000\ncpu x=200 2000000000\ncpu x=350 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT non_negative_derivative(mean(\"x\"), 1s) FROM cpu GROUP BY time(1s)",
        )
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "non_negative_derivative(mean(...)) should work: {:?}",
        resp.results[0].error
    );
}

// ---------------------------------------------------------------------------
// LIMIT / OFFSET
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn limit_offset() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT * FROM cpu LIMIT 2 OFFSET 1")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert!(
        series[0].values.len() <= 2,
        "LIMIT 2 should return at most 2 rows"
    );
}

#[tokio::test]
#[serial(chdb)]
async fn limit_only() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000\ncpu value=4.0 4000000000\ncpu value=5.0 5000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT * FROM cpu LIMIT 3")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert_eq!(
        series[0].values.len(),
        3,
        "LIMIT 3 should return exactly 3 rows"
    );
}

// ---------------------------------------------------------------------------
// ORDER BY
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn order_by_time_desc() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query("testdb", "SELECT * FROM cpu ORDER BY time DESC")
        .await
        .unwrap();
    assert!(resp.results[0].error.is_none());
    let series = resp.results[0].series.as_ref().unwrap();
    assert_eq!(series[0].values.len(), 2);
}

// ---------------------------------------------------------------------------
// Subquery
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn subquery() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000",
    )
    .await
    .unwrap();

    // Concrete field (not `mean(*)`): the wildcard-aggregate form is a separate
    // unimplemented feature. Before subqueries parsed, this test passed
    // vacuously — the mangled `FROM (...)` collapsed to an empty result with no
    // error — so it never actually exercised the subquery path. It does now.
    let resp = ctx
        .query("testdb", "SELECT mean(value) FROM (SELECT * FROM cpu)")
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "Subquery should be supported: {:?}",
        resp.results[0].error
    );
    let series = resp.results[0]
        .series
        .as_ref()
        .expect("subquery must return a series");
    assert_eq!(series[0].values.len(), 1, "mean over 2 points → 1 row");
}

// ---------------------------------------------------------------------------
// Epoch time format
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn epoch_s_returns_unix_seconds() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query_service
        .execute_query("testdb", "SELECT * FROM cpu", Some("s"), None, None)
        .await
        .unwrap();

    let series = resp.results[0].series.as_ref().unwrap();
    let time_idx = series[0].columns.iter().position(|c| c == "time").unwrap();
    let time_val = &series[0].values[0][time_idx];
    assert!(
        time_val.is_number(),
        "epoch=s should return numeric timestamp, got: {}",
        time_val
    );
    let ts = time_val
        .as_i64()
        .or_else(|| time_val.as_f64().map(|f| f as i64))
        .unwrap();
    assert_eq!(ts, 1, "1000000000ns = 1s");
}

#[tokio::test]
#[serial(chdb)]
async fn epoch_ms_returns_unix_millis() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query_service
        .execute_query("testdb", "SELECT * FROM cpu", Some("ms"), None, None)
        .await
        .unwrap();

    let series = resp.results[0].series.as_ref().unwrap();
    let time_idx = series[0].columns.iter().position(|c| c == "time").unwrap();
    let time_val = &series[0].values[0][time_idx];
    let ts = time_val
        .as_i64()
        .or_else(|| time_val.as_f64().map(|f| f as i64))
        .unwrap();
    assert_eq!(ts, 1000, "1000000000ns = 1000ms");
}

#[tokio::test]
#[serial(chdb)]
async fn epoch_ns_returns_unix_nanos() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query_service
        .execute_query("testdb", "SELECT * FROM cpu", Some("ns"), None, None)
        .await
        .unwrap();

    let series = resp.results[0].series.as_ref().unwrap();
    let time_idx = series[0].columns.iter().position(|c| c == "time").unwrap();
    let time_val = &series[0].values[0][time_idx];
    let ts = time_val
        .as_i64()
        .or_else(|| time_val.as_f64().map(|f| f as i64))
        .unwrap();
    assert_eq!(ts, 1000000000, "epoch=ns should return nanoseconds");
}

#[tokio::test]
#[serial(chdb)]
async fn no_epoch_returns_rfc3339() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu value=1.0 1000000000")
        .await
        .unwrap();

    let resp = ctx
        .query_service
        .execute_query("testdb", "SELECT * FROM cpu", None, None, None)
        .await
        .unwrap();

    let series = resp.results[0].series.as_ref().unwrap();
    let time_idx = series[0].columns.iter().position(|c| c == "time").unwrap();
    let time_val = &series[0].values[0][time_idx];
    assert!(
        time_val.is_string(),
        "No epoch param should return RFC3339 string, got: {}",
        time_val
    );
    let ts_str = time_val.as_str().unwrap();
    assert!(
        ts_str.contains("1970-01-01") || ts_str.contains("T"),
        "Should be RFC3339 format: {}",
        ts_str
    );
}

// ---------------------------------------------------------------------------
// Multiple aggregates with default aliases
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial(chdb)]
async fn multiple_aggregates_have_distinct_columns() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu value=1.0 1000000000\ncpu value=2.0 2000000000\ncpu value=3.0 3000000000",
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT mean(value), max(value), min(value) FROM cpu",
        )
        .await
        .unwrap();
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let non_time_cols: Vec<&str> = series
        .columns
        .iter()
        .filter(|c| c.as_str() != "time")
        .map(|c| c.as_str())
        .collect();
    assert_eq!(
        non_time_cols.len(),
        3,
        "Three aggregates should produce three columns (excluding time): {:?}",
        series.columns
    );
    let unique: std::collections::HashSet<&&str> = non_time_cols.iter().collect();
    assert_eq!(
        unique.len(),
        non_time_cols.len(),
        "Column names should be unique (no alias collisions): {:?}",
        series.columns
    );
}

#[tokio::test]
#[serial(chdb)]
async fn fill_null_with_group_by_tag_does_not_split_into_phantom_series() {
    // Grafana-style query: regex host filter + aliased means + GROUP BY time, tag
    // + fill(null) over a wide range. WITH FILL must fill the *per-tag* series, not
    // emit gap rows with an empty tag value (which produced a phantom all-NULL
    // series and surfaced as "no data" in Grafana).
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();

    // WHERE range: time >= 1781683756774ms AND time <= 1781687356774ms (1h window).
    // Write sparse points (with gaps) so WITH FILL must synthesise gap buckets.
    let min_ms = 1_781_683_756_774i64;
    let mut lp = String::new();
    for i in 0..5 {
        let ts_ns = (min_ms + 100_000 * i) * 1_000_000; // 100s apart
        lp.push_str(&format!(
            "system,host=telegraf-7c974c458c-44fqq load1={}.0,load5={}.0,load15={}.0 {}\n",
            i + 1,
            i + 2,
            i + 3,
            ts_ns
        ));
    }
    ctx.write_and_flush("testdb", &lp).await.unwrap();

    let q = r#"SELECT mean("load1") AS "Load (short)", mean("load5") AS "Load (medium)", mean("load15") AS "Load (long)" FROM "system" WHERE "host" =~ /^(telegraf-7c974c458c-44fqq)$/ AND time >= 1781683756774ms and time <= 1781687356774ms GROUP BY time(10s), "host" fill(null) ORDER BY time ASC"#;
    let resp = ctx.query("testdb", q).await.unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "{:?}",
        resp.results[0].error
    );

    let series = resp.results[0]
        .series
        .as_ref()
        .expect("expected series back, got none");
    // Exactly one series — the real host — not a real series plus a phantom
    // empty-tag fill series.
    assert_eq!(
        series.len(),
        1,
        "expected exactly one series (no phantom empty-tag series), got {}: {:?}",
        series.len(),
        series.iter().map(|s| &s.tags).collect::<Vec<_>>()
    );
    let s = &series[0];
    assert_eq!(
        s.tags
            .as_ref()
            .and_then(|t| t.get("host"))
            .map(String::as_str),
        Some("telegraf-7c974c458c-44fqq"),
        "the single series must carry the real host tag, got tags: {:?}",
        s.tags
    );
    // Wide range filled: many buckets, but only the 5 written points are non-null.
    assert!(
        s.values.len() > 100,
        "fill(null) should produce a filled bucket grid, got {} rows",
        s.values.len()
    );
    let non_null = s
        .values
        .iter()
        .filter(|row| row.iter().skip(1).any(|v| !v.is_null()))
        .count();
    assert_eq!(non_null, 5, "exactly the 5 written points carry data");
}

#[tokio::test]
#[serial(chdb)]
async fn partial_line_writes_coalesce_before_query() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    // Simulate Telegraf / columnar partial lines: same series-instant, disjoint fields.
    let ts = 1_780_922_276_152_000_000i64;
    ctx.write_and_flush(
        "testdb",
        &format!(
            "cpu,cpu=cpu-total,host=d2ddee27a9f4 usage_idle=95.0 {ts}\n\
             cpu,cpu=cpu-total,host=d2ddee27a9f4 usage_user=4.0 {ts}\n\
             cpu,cpu=cpu-total,host=d2ddee27a9f4 usage_system=1.0 {ts}"
        ),
    )
    .await
    .unwrap();

    let resp = ctx
        .query(
            "testdb",
            &format!(
                "SELECT mean(\"usage_idle\") AS \"Usage Idle\", mean(\"usage_user\") AS \"Usage User\", mean(\"usage_system\") AS \"Usage System\" \
                 FROM cpu WHERE \"host\" =~ /^(d2ddee27a9f4)$/ AND \"cpu\" = 'cpu-total' \
                 AND time >= {ts} AND time <= {ts} GROUP BY time(2s), \"host\" fill(null)"
            ),
        )
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "{:?}",
        resp.results[0].error
    );
    let series = &resp.results[0].series.as_ref().unwrap()[0];
    let row = &series.values[0];
    let cols: Vec<&str> = series.columns.iter().map(|s| s.as_str()).collect();
    let idle = row[cols.iter().position(|c| *c == "Usage Idle").unwrap()]
        .as_f64()
        .unwrap();
    let user = row[cols.iter().position(|c| *c == "Usage User").unwrap()]
        .as_f64()
        .unwrap();
    let system = row[cols.iter().position(|c| *c == "Usage System").unwrap()]
        .as_f64()
        .unwrap();
    assert!(
        (idle - 95.0).abs() < 0.01,
        "usage_idle should survive partial-line coalesce, got {idle}"
    );
    assert!(
        (user - 4.0).abs() < 0.01,
        "usage_user should survive partial-line coalesce, got {user}"
    );
    assert!(
        (system - 1.0).abs() < 0.01,
        "usage_system should survive partial-line coalesce, got {system}"
    );
}

// ---------------------------------------------------------------------------
// InfluxQL column shape: names and the time column
// ---------------------------------------------------------------------------

/// Columns as InfluxDB names them, with the time InfluxDB reports:
/// - a call is named after its function, repeats get `_1`, `_2`, an alias wins;
/// - an aggregate without GROUP BY time() is stamped with epoch 0, whatever
///   the WHERE range;
/// - a lone FIRST/LAST/MAX/MIN reports its selected point's time.
#[tokio::test]
#[serial(chdb)]
async fn columns_and_time_follow_influxql() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush(
        "testdb",
        "cpu,host=a v=1,w=10 10000000000\n\
         cpu,host=a v=5,w=20 20000000000\n\
         cpu,host=a v=3,w=30 30000000000",
    )
    .await
    .unwrap();

    let shape = |q: &'static str| {
        let ctx = &ctx;
        async move {
            let resp = ctx.query("testdb", q).await.unwrap();
            assert!(
                resp.results[0].error.is_none(),
                "{q}: {:?}",
                resp.results[0].error
            );
            let s = resp.results[0].series.as_ref().unwrap()[0].clone();
            (s.columns, s.values[0].clone())
        }
    };
    use serde_json::json;

    let (cols, row) = shape("SELECT count(v) FROM cpu").await;
    assert_eq!(cols, ["time", "count"]);
    assert_eq!(row, [json!("1970-01-01T00:00:00Z"), json!(3)]);

    // With a time range the stamp is its lower bound, as in InfluxDB.
    let (cols, row) = shape("SELECT count(v) FROM cpu WHERE time >= 15s").await;
    assert_eq!(cols, ["time", "count"]);
    assert_eq!(row, [json!("1970-01-01T00:00:15Z"), json!(2)]);

    let (cols, row) = shape("SELECT mean(v), mean(w), sum(v) AS total FROM cpu").await;
    assert_eq!(cols, ["time", "mean", "mean_1", "total"]);
    assert_eq!(row[1], json!(3));
    assert_eq!(row[2], json!(20));

    let (cols, row) = shape("SELECT max(v) FROM cpu").await;
    assert_eq!(cols, ["time", "max"]);
    assert_eq!(row, [json!("1970-01-01T00:00:20Z"), json!(5)]);

    let (_, row) = shape("SELECT min(v) FROM cpu").await;
    assert_eq!(row, [json!("1970-01-01T00:00:10Z"), json!(1)]);

    let (_, row) = shape("SELECT last(v) FROM cpu").await;
    assert_eq!(row, [json!("1970-01-01T00:00:30Z"), json!(3)]);

    let (_, row) = shape("SELECT first(v) FROM cpu").await;
    assert_eq!(row, [json!("1970-01-01T00:00:10Z"), json!(1)]);

    // Two selectors: no single point, so epoch 0.
    let (cols, row) = shape("SELECT max(v), min(v) FROM cpu").await;
    assert_eq!(cols, ["time", "max", "min"]);
    assert_eq!(row[0], json!("1970-01-01T00:00:00Z"));

    let (cols, _) = shape("SELECT v + w FROM cpu").await;
    assert_eq!(cols, ["time", "v_w"]);
}

// ---------------------------------------------------------------------------
// Subqueries over aggregates; TOP, BOTTOM and SAMPLE
// ---------------------------------------------------------------------------

/// 60 s of points for hosts a and b: `usage` = base + (7s mod 23) + 0.5,
/// base 0 for a and 100 for b, so b's maximum, 122.5, is at s = 13, 36 and
/// 59, and each host's minimum at s = 0, 23 and 46. Starts at
/// 2001-09-09T01:46:40Z (10^9 s).
async fn two_hosts() -> TestContext {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let mut lines = Vec::new();
    for (host, base) in [("a", 0), ("b", 100)] {
        for s in 0..60i64 {
            lines.push(format!(
                "cpu,host={host} usage={}.5,n={s}i {}",
                base + (s * 7) % 23,
                (1_000_000_000 + s) * 1_000_000_000
            ));
        }
    }
    ctx.write_and_flush("testdb", &lines.join("\n"))
        .await
        .unwrap();
    ctx
}

const RANGE: &str = "time >= 1000000000s AND time < 1000000060s";

/// The statement's series, failing on any error.
async fn series_of(
    ctx: &TestContext,
    q: &str,
) -> Vec<hyperbytedb::domain::query_result::SeriesResult> {
    let resp = ctx
        .query("testdb", q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    assert!(
        resp.results[0].error.is_none(),
        "{q}: {:?}",
        resp.results[0].error
    );
    resp.results[0].series.clone().unwrap_or_default()
}

/// The error a statement fails with, as a client sees it.
async fn error_of(ctx: &TestContext, q: &str) -> String {
    match ctx.query("testdb", q).await {
        Err(e) => e.to_string(),
        Ok(resp) => resp.results[0]
            .error
            .clone()
            .unwrap_or_else(|| panic!("{q} should fail")),
    }
}

fn rows(s: &hyperbytedb::domain::query_result::SeriesResult) -> Vec<Vec<serde_json::Value>> {
    s.values.clone()
}

/// (time, value) for a series whose first two columns are those; JSON `112`
/// and `112.0` compare unequal as values.
fn points(s: &hyperbytedb::domain::query_result::SeriesResult) -> Vec<(String, f64)> {
    s.values
        .iter()
        .map(|r| (r[0].as_str().unwrap().to_string(), r[1].as_f64().unwrap()))
        .collect()
}

/// A subquery over a GROUP BY time() aggregate: renaming its bucket to
/// `time` inside its own SQL made ClickHouse read `time` in its GROUP BY as
/// the bucket, and every such query failed with NOT_AN_AGGREGATE.
#[tokio::test]
#[serial(chdb)]
async fn subquery_over_time_buckets() {
    let ctx = two_hosts().await;
    let q = format!(
        "SELECT max(m) FROM (SELECT mean(usage) AS m FROM cpu WHERE {RANGE} GROUP BY time(10s), host) WHERE {RANGE} GROUP BY time(30s)"
    );
    let series = series_of(&ctx, &q).await;
    assert_eq!(series[0].columns, ["time", "max"]);
    // Host b's 10 s means are 111.3, 112.3 | 111, 112, 110.7 | 111.7; the
    // 30 s buckets start at :30, :00 and :30.
    assert_eq!(
        points(&series[0]),
        [
            ("2001-09-09T01:46:30Z".to_string(), 112.3),
            ("2001-09-09T01:47:00Z".to_string(), 112.0),
            ("2001-09-09T01:47:30Z".to_string(), 111.7),
        ]
    );
}

/// A subquery over an aggregate without buckets had no `time` column at all.
/// Its points take the query's lower time bound, as in InfluxDB.
#[tokio::test]
#[serial(chdb)]
async fn subquery_over_an_aggregate_without_buckets() {
    let ctx = two_hosts().await;
    let q = format!(
        "SELECT max(m) FROM (SELECT mean(usage) AS m FROM cpu WHERE {RANGE} GROUP BY host) WHERE {RANGE}"
    );
    let series = series_of(&ctx, &q).await;
    assert_eq!(
        rows(&series[0]),
        vec![vec![
            serde_json::json!("2001-09-09T01:46:40Z"),
            serde_json::json!(111.5)
        ]]
    );
}

#[tokio::test]
#[serial(chdb)]
async fn a_raw_field_cannot_be_grouped_by_time() {
    let ctx = two_hosts().await;
    for q in [
        format!("SELECT usage FROM cpu WHERE {RANGE} GROUP BY time(20s)"),
        format!("SELECT * FROM cpu WHERE {RANGE} GROUP BY time(20s)"),
    ] {
        let err = error_of(&ctx, &q).await;
        assert!(
            err.contains("GROUP BY requires at least one aggregate function"),
            "{q}: {err}"
        );
    }
}

/// TOP keeps the largest points at their own times, earliest first on ties,
/// in time order.
#[tokio::test]
#[serial(chdb)]
async fn top_returns_the_largest_points() {
    let ctx = two_hosts().await;
    let series = series_of(
        &ctx,
        &format!("SELECT top(usage, 2) FROM cpu WHERE {RANGE}"),
    )
    .await;
    assert_eq!(series[0].columns, ["time", "top"]);
    assert_eq!(
        rows(&series[0]),
        vec![
            vec![
                serde_json::json!("2001-09-09T01:46:53Z"),
                serde_json::json!(122.5)
            ],
            vec![
                serde_json::json!("2001-09-09T01:47:16Z"),
                serde_json::json!(122.5)
            ],
        ]
    );

    // With a tag argument, one point per host; with another field beside
    // it, that field from the same point.
    let series = series_of(
        &ctx,
        &format!("SELECT top(usage, host, 2), n FROM cpu WHERE {RANGE}"),
    )
    .await;
    assert_eq!(series[0].columns, ["time", "top", "n", "host"]);
    let got: Vec<(f64, i64, String)> = series[0]
        .values
        .iter()
        .map(|r| {
            (
                r[1].as_f64().unwrap(),
                r[2].as_i64().unwrap(),
                r[3].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(got, [(122.5, 13, "b".into()), (22.5, 13, "a".into())]);
}

/// Per GROUP BY time() bucket and per series.
#[tokio::test]
#[serial(chdb)]
async fn bottom_and_sample_per_bucket() {
    let ctx = two_hosts().await;
    let series = series_of(
        &ctx,
        &format!("SELECT bottom(usage, 1) FROM cpu WHERE {RANGE} GROUP BY time(20s), host"),
    )
    .await;
    assert_eq!(series.len(), 2);
    for (s, min) in series.iter().zip([0.5, 100.5]) {
        let times: Vec<&str> = s.values.iter().map(|r| r[0].as_str().unwrap()).collect();
        assert_eq!(
            times,
            [
                "2001-09-09T01:46:40Z",
                "2001-09-09T01:47:03Z",
                "2001-09-09T01:47:26Z"
            ],
            "{s:?}"
        );
        assert!(s.values.iter().all(|r| r[1].as_f64() == Some(min)), "{s:?}");
    }

    // 30 s buckets from :30: 20 + 30 + 10 points, two picked from each.
    let series = series_of(
        &ctx,
        &format!("SELECT sample(usage, 2) FROM cpu WHERE {RANGE} GROUP BY time(30s)"),
    )
    .await;
    assert_eq!(series[0].columns, ["time", "sample"]);
    assert_eq!(series[0].values.len(), 6);
}

#[tokio::test]
#[serial(chdb)]
async fn top_cannot_be_combined_with_other_functions() {
    let ctx = two_hosts().await;
    let err = error_of(
        &ctx,
        &format!("SELECT top(usage, 2), mean(usage) FROM cpu WHERE {RANGE}"),
    )
    .await;
    assert!(
        err.contains("selector function top() cannot be combined"),
        "{err}"
    );
    let err = error_of(
        &ctx,
        &format!("SELECT top(usage, 0) FROM cpu WHERE {RANGE}"),
    )
    .await;
    assert!(err.contains("must be at least 1"), "{err}");
}

/// TOP over a subquery, and an aggregate over a TOP subquery.
#[tokio::test]
#[serial(chdb)]
async fn top_and_subqueries() {
    let ctx = two_hosts().await;
    let series = series_of(
        &ctx,
        &format!(
            "SELECT top(m, 1) FROM (SELECT mean(usage) AS m FROM cpu WHERE {RANGE} GROUP BY time(10s)) WHERE {RANGE}"
        ),
    )
    .await;
    assert_eq!(series[0].columns, ["time", "top"], "no ranking columns");
    assert_eq!(
        rows(&series[0]),
        vec![vec![
            serde_json::json!("2001-09-09T01:46:50Z"),
            serde_json::json!(62.3)
        ]]
    );
    let series = series_of(
        &ctx,
        &format!(
            "SELECT mean(top) FROM (SELECT top(usage, 3) FROM cpu WHERE {RANGE}) WHERE {RANGE}"
        ),
    )
    .await;
    assert_eq!(series[0].values[0][1], serde_json::json!(122.5));
}

/// A WHERE clause of 4000 `OR` terms nested one level per term and overflowed
/// the stack while parsing; chDB's signal handler took the fault and shut the
/// query engine down for good. It must run, and later queries with it.
#[tokio::test]
#[serial(chdb)]
async fn where_clause_with_thousands_of_or_terms() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    ctx.write_and_flush("testdb", "cpu,host=a usage=5.0 1000000000")
        .await
        .unwrap();
    let q = format!(
        "SELECT usage FROM cpu WHERE usage > 100{} OR usage > 1",
        " OR usage > 100".repeat(4000)
    );
    let resp = ctx.query("testdb", &q).await.unwrap();
    let stmt = &resp.results[0];
    assert!(stmt.error.is_none(), "{:?}", stmt.error);
    assert_eq!(stmt.series.as_ref().unwrap()[0].values.len(), 1);

    let resp = ctx.query("testdb", "SELECT usage FROM cpu").await.unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "{:?}",
        resp.results[0].error
    );
    assert!(!hyperbytedb::adapters::chdb::engine_failed());
}

/// A tag value with a control character must match in WHERE once the
/// ClickHouse string escapers are one: the native writer escaped `\t` while
/// the query translator wrote it raw.
#[tokio::test]
#[serial(chdb)]
async fn tag_value_with_a_tab_round_trips() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    // Line protocol refuses a tab in a tag value; msgpack carries it.
    #[derive(serde::Serialize)]
    struct Point {
        measurement: &'static str,
        tags: std::collections::BTreeMap<&'static str, &'static str>,
        fields: std::collections::BTreeMap<&'static str, hyperbytedb::domain::point::FieldValue>,
        timestamp: Option<i64>,
    }
    let body = rmp_serde::to_vec_named(&vec![Point {
        measurement: "cpu",
        tags: [("host", "a\tb")].into(),
        fields: [("v", hyperbytedb::domain::point::FieldValue::Float(1.0))].into(),
        timestamp: Some(1_000_000_000),
    }])
    .unwrap();
    use hyperbytedb::ports::ingestion::{IngestionPort, WritePayloadFormat};
    ctx.ingestion
        .ingest("testdb", None, None, &body, WritePayloadFormat::Msgpack)
        .await
        .unwrap();
    ctx.flush_service.flush().await.unwrap();
    let resp = ctx
        .query("testdb", "SELECT v FROM cpu WHERE host = 'a\tb'")
        .await
        .unwrap();
    let stmt = &resp.results[0];
    assert!(stmt.error.is_none(), "{:?}", stmt.error);
    assert_eq!(stmt.series.as_ref().map_or(0, |s| s[0].values.len()), 1);
}

/// A point written again in a later flush is counted once, and fields from
/// separate writes of one point combine, on the path that reads rows outside
/// overlapping parts without deduplicating (a query over every series and
/// more than an hour). Each flush makes a part; the two parts overlap at the
/// point's time, so it is deduplicated there.
#[tokio::test]
#[serial(chdb)]
async fn overwritten_points_count_once_across_parts() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let hour = 3_600_000_000_000i64;
    let t0 = 1_780_000_000_000_000_000i64;
    // A long run of untouched points in their own part.
    let mut body = String::new();
    for i in 0..10 {
        body.push_str(&format!("m,host=a v=1,w=10 {}\n", t0 + i * hour));
    }
    ctx.write_and_flush("testdb", &body).await.unwrap();
    // The last point again, with a new v, then a field it lacked.
    let last = t0 + 9 * hour;
    ctx.write_and_flush("testdb", &format!("m,host=a v=5 {last}"))
        .await
        .unwrap();
    ctx.write_and_flush(
        "testdb",
        &format!("m,host=b x=7 {last}\nm,host=b y=8 {last}"),
    )
    .await
    .unwrap();
    ctx.write_and_flush("testdb", &format!("m,host=b z=9 {last}"))
        .await
        .unwrap();

    let resp = ctx
        .query(
            "testdb",
            "SELECT count(v), sum(v), count(w), count(x), count(y), count(z) FROM m",
        )
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "{:?}",
        resp.results[0].error
    );
    let row = &resp.results[0].series.as_ref().unwrap()[0].values[0];
    let n = |i: usize| row[i].as_f64().unwrap();
    assert_eq!(n(1), 10.0, "count(v): {row:?}");
    assert_eq!(n(2), 9.0 + 5.0, "sum(v): {row:?}");
    assert_eq!(n(3), 10.0, "count(w): {row:?}");
    assert_eq!((n(4), n(5), n(6)), (1.0, 1.0, 1.0), "x, y, z: {row:?}");
}

fn count_of(json: &str) -> u64 {
    let v: serde_json::Value = serde_json::from_str(json.lines().next().unwrap_or("{}")).unwrap();
    match &v["n"] {
        serde_json::Value::String(s) => s.parse().unwrap(),
        other => other.as_u64().unwrap_or(0),
    }
}

/// Two writes of one point with different fields: the second write merges
/// the stored fields in, so the one row a merge keeps has both. Before, a
/// merge kept the second write's row and the first write's field was lost.
#[tokio::test]
#[serial(chdb)]
async fn a_merge_keeps_every_field_of_a_point_written_in_parts() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    ctx.write_and_flush("testdb", &format!("m,host=a x=1 {t}"))
        .await
        .unwrap();
    ctx.write_and_flush("testdb", &format!("m,host=a y=2 {t}"))
        .await
        .unwrap();
    ctx.query_port
        .execute_sql("OPTIMIZE TABLE `testdb_autogen_m` FINAL")
        .await
        .unwrap();
    let rows = ctx
        .query_port
        .execute_sql("SELECT count() AS n FROM `testdb_autogen_m`")
        .await
        .unwrap();
    assert_eq!(count_of(&rows), 1, "merged to one row: {rows}");
    let resp = ctx.query("testdb", "SELECT x, y FROM m").await.unwrap();
    let row = &resp.results[0].series.as_ref().unwrap()[0].values[0];
    assert_eq!(
        (row[1].as_f64(), row[2].as_f64()),
        (Some(1.0), Some(2.0)),
        "{row:?}"
    );
}

/// Writes of one point that reach a replica out of order: `b=5` (seq +3)
/// before `a=2` (seq +2), both after `a=1`. Each field keeps the value of
/// its newest write, before a merge and after one, as on a replica that got
/// them in order. Stamping merged fields with the row's `ingest_seq` kept
/// `a=1` here.
#[tokio::test]
#[serial(chdb)]
async fn writes_arriving_out_of_order_keep_each_fields_newest_value() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    // Registers both fields; another time.
    ctx.write_and_flush("testdb", &format!("m,host=a a=0,b=0 {}", t - 1))
        .await
        .unwrap();
    let base = 1_000_000_000u64;
    let point = |fields: &[(&str, f64)]| hyperbytedb::domain::point::Point {
        measurement: "m".into(),
        tags: [("host".to_string(), "a".to_string())].into(),
        fields: fields
            .iter()
            .map(|(k, v)| {
                (
                    k.to_string(),
                    hyperbytedb::domain::point::FieldValue::Float(*v),
                )
            })
            .collect(),
        timestamp: t,
        series_id_cache: Default::default(),
    };
    for (seq, fields) in [
        (base + 1, vec![("a", 1.0)]),
        (base + 3, vec![("b", 5.0)]),
        (base + 2, vec![("a", 2.0)]),
    ] {
        ctx.points_sink
            .write_points("testdb", "autogen", "m", &[1], seq, &[point(&fields)])
            .await
            .unwrap();
    }
    let read = || async {
        let resp = ctx
            .query("testdb", &format!("SELECT a, b FROM m WHERE time = {t}"))
            .await
            .unwrap();
        assert!(
            resp.results[0].error.is_none(),
            "{:?}",
            resp.results[0].error
        );
        let row = resp.results[0].series.as_ref().unwrap()[0].values[0].clone();
        (row[1].as_f64(), row[2].as_f64())
    };
    assert_eq!(read().await, (Some(2.0), Some(5.0)), "before a merge");
    ctx.query_port
        .execute_sql("OPTIMIZE TABLE `testdb_autogen_m` FINAL")
        .await
        .unwrap();
    assert_eq!(read().await, (Some(2.0), Some(5.0)), "after a merge");
    // The versions column is not a field.
    let resp = ctx.query("testdb", "SHOW FIELD KEYS FROM m").await.unwrap();
    let keys: Vec<String> = resp.results[0].series.as_ref().unwrap()[0]
        .values
        .iter()
        .map(|v| v[0].as_str().unwrap().to_string())
        .collect();
    assert_eq!(keys, ["a", "b"]);
}

/// A fact table made before the field versions column gets it at startup,
/// keeps its rows, and takes inserts that carry it.
#[tokio::test]
#[serial(chdb)]
async fn fact_tables_made_before_field_versions_get_the_column() {
    use hyperbytedb::adapters::chdb::catalog::add_field_seqs_columns;
    let dir = tempfile::tempdir().unwrap();
    let session = hyperbytedb::adapters::chdb::session::SharedSession::new_eager(
        dir.path().to_str().unwrap(),
        1,
    )
    .unwrap();
    let query = hyperbytedb::adapters::chdb::query_adapter::ChdbQueryAdapter::from_shared(
        session.clone(),
        0,
    );
    use hyperbytedb::ports::query::QueryPort;
    query
        .execute_sql(
            "CREATE TABLE `old_fact` (`time` DateTime64(9, 'UTC'), `origin_node_id` UInt64, \
             `ingest_seq` UInt64, `series_id` UInt64, `v` Nullable(Float64)) \
             ENGINE = ReplacingMergeTree(`ingest_seq`) ORDER BY (`series_id`, `time`)",
        )
        .await
        .unwrap();
    query
        .execute_sql("INSERT INTO `old_fact` VALUES (now64(9), 1, 1, 7, 1.5)")
        .await
        .unwrap();
    // A view with the same columns is not a fact table: altering it fails.
    query
        .execute_sql("CREATE VIEW `fact_view` AS SELECT * FROM `old_fact`")
        .await
        .unwrap();
    assert_eq!(add_field_seqs_columns(&session).await.unwrap(), 1);
    assert_eq!(add_field_seqs_columns(&session).await.unwrap(), 0, "once");
    // A table an earlier build gave `LowCardinality(String)` keys is converted.
    query
        .execute_sql(
            "CREATE TABLE `older_fact` (`time` DateTime64(9, 'UTC'), `origin_node_id` UInt64, \
             `ingest_seq` UInt64, `series_id` UInt64, `__hb_fseq` Map(LowCardinality(String), UInt64)) \
             ENGINE = ReplacingMergeTree(`ingest_seq`) ORDER BY (`series_id`, `time`)",
        )
        .await
        .unwrap();
    // A view over it shows the old type too, and is left alone.
    query
        .execute_sql("CREATE VIEW `older_view` AS SELECT * FROM `older_fact`")
        .await
        .unwrap();
    assert_eq!(add_field_seqs_columns(&session).await.unwrap(), 1);
    let types = query
        .execute_sql(
            "SELECT type FROM system.columns WHERE table = 'older_fact' AND name = '__hb_fseq' FORMAT JSONEachRow",
        )
        .await
        .unwrap();
    assert!(types.contains("Map(String, UInt64)"), "{types}");
    assert_eq!(
        add_field_seqs_columns(&session).await.unwrap(),
        0,
        "converted once"
    );
    query
        .execute_sql(
            "INSERT INTO `old_fact` (`time`, `origin_node_id`, `ingest_seq`, `series_id`, `v`, `__hb_fseq`) \
             VALUES (now64(9), 1, 2, 8, 2.5, map('v', 1))",
        )
        .await
        .unwrap();
    let out = query
        .execute_sql(
            "SELECT count() AS n, sum(length(`__hb_fseq`)) AS l FROM `old_fact` FORMAT JSONEachRow",
        )
        .await
        .unwrap();
    assert!(
        out.contains("\"n\":\"2\"") || out.contains("\"n\":2"),
        "{out}"
    );
    assert!(
        out.contains("\"l\":\"1\"") || out.contains("\"l\":1"),
        "{out}"
    );
}

/// Only a key already stored is an overwrite: a point older than the
/// series' newest but never written is not logged, and reads stay raw.
#[tokio::test]
#[serial(chdb)]
async fn only_points_already_stored_are_logged_as_overwrites() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    let logged = || async {
        count_of(
            &ctx.query_port
                .execute_sql("SELECT count() AS n FROM `testdb_autogen_m__hb_overwrites`")
                .await
                .unwrap(),
        )
    };
    ctx.write_and_flush("testdb", &format!("m,host=a v=1 {}", t + 2))
        .await
        .unwrap();
    // Out of order, but a new point.
    ctx.write_and_flush("testdb", &format!("m,host=a v=2 {}", t + 1))
        .await
        .unwrap();
    assert_eq!(logged().await, 0);
    // The same point again.
    ctx.write_and_flush("testdb", &format!("m,host=a v=3 {}", t + 1))
        .await
        .unwrap();
    assert_eq!(logged().await, 1);
    let resp = ctx
        .query("testdb", "SELECT count(v), sum(v) FROM m")
        .await
        .unwrap();
    let row = &resp.results[0].series.as_ref().unwrap()[0].values[0];
    assert_eq!(
        (row[1].as_f64(), row[2].as_f64()),
        (Some(2.0), Some(4.0)),
        "{row:?}"
    );
}

/// `f(*)` is one column per field, named `f_<field>`; numeric functions
/// skip string fields, `count` takes them.
#[tokio::test]
#[serial(chdb)]
async fn wildcard_aggregates_give_a_column_per_field() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    ctx.write_and_flush(
        "testdb",
        &format!(
            "m,host=a x=1.5,n=2i,s=\"u\" {t}\nm,host=a x=2.5,n=4i,s=\"v\" {}",
            t + 1
        ),
    )
    .await
    .unwrap();
    let columns_and_row = |q: &'static str| {
        let ctx = &ctx;
        async move {
            let resp = ctx.query("testdb", q).await.unwrap();
            let series = &resp.results[0]
                .series
                .as_ref()
                .unwrap_or_else(|| panic!("{resp:?}"))[0];
            (series.columns.clone(), series.values[0].clone())
        }
    };
    let (cols, row) = columns_and_row("SELECT mean(*) FROM m").await;
    assert_eq!(cols, vec!["time", "mean_n", "mean_x"], "{row:?}");
    assert_eq!((row[1].as_f64(), row[2].as_f64()), (Some(3.0), Some(2.0)));
    let (cols, row) = columns_and_row("SELECT count(*) FROM m").await;
    assert_eq!(
        cols,
        vec!["time", "count_n", "count_s", "count_x"],
        "{row:?}"
    );
    assert!(row[1..].iter().all(|v| v.as_f64() == Some(2.0)), "{row:?}");
    let (cols, row) = columns_and_row("SELECT last(/^(n|s)$/) AS l FROM m").await;
    assert_eq!(cols, vec!["time", "l_n", "l_s"], "{row:?}");
    assert_eq!(row[2].as_str(), Some("v"), "{row:?}");
    // Over a subquery: its output columns.
    let (cols, row) = columns_and_row("SELECT max(*) FROM (SELECT n, x FROM m)").await;
    assert_eq!(cols, vec!["time", "max_n", "max_x"], "{row:?}");
    assert_eq!((row[1].as_f64(), row[2].as_f64()), (Some(4.0), Some(2.5)));
}

/// The last point of every series comes from the kept newest rows, and is at
/// every step what the fact table gives (a time condition makes the same
/// query read that).
#[tokio::test]
#[serial(chdb)]
async fn kept_newest_rows_always_match_the_fact_table() {
    let mut ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    let s = 1_000_000_000i64;
    async fn check(ctx: &TestContext, step: &str, kept: bool) {
        for tag in ["", "host = 'a'"] {
            let last = |time: &str| {
                let terms: Vec<&str> = [tag, time].into_iter().filter(|c| !c.is_empty()).collect();
                let cond = if terms.is_empty() {
                    String::new()
                } else {
                    format!("WHERE {}", terms.join(" AND "))
                };
                format!("SELECT * FROM m {cond} GROUP BY host ORDER BY time DESC LIMIT 1")
            };
            let got = ctx.query("testdb", &last("")).await.unwrap();
            let want = ctx.query("testdb", &last("time > 0")).await.unwrap();
            // Series come in no particular order.
            let sorted = |r: &hyperbytedb::domain::query_result::QueryResponse| {
                let mut out: Vec<String> = r.results[0]
                    .series
                    .iter()
                    .flatten()
                    .map(|one| serde_json::to_string(one).unwrap())
                    .collect();
                out.sort();
                out
            };
            assert_eq!(sorted(&got), sorted(&want), "{step} {tag}");
        }
        let state = ctx.points_sink.fact_read_state("testdb", "autogen", "m");
        assert_eq!(state.latest_rows.is_some(), kept, "{step}: kept");
    }
    for (step, lines) in [
        ("first", format!("m,host=a x=1,y=1 {t}\nm,host=b x=5 {t}")),
        ("newer point", format!("m,host=a x=2 {}", t + 2 * s)),
        ("older point, late", format!("m,host=a x=9,y=9 {}", t + s)),
        (
            "another field of the newest point",
            format!("m,host=a y=3 {}", t + 2 * s),
        ),
        (
            "overwritten newest point",
            format!("m,host=a x=4 {}", t + 2 * s),
        ),
        ("new series", format!("m,host=c x=7 {}", t + 3 * s)),
        ("new field", format!("m,host=a z=8 {}", t + 4 * s)),
        (
            "several rows a series",
            (5..9)
                .map(|i| format!("m,host=b x={i} {}", t + i * s))
                .collect::<Vec<_>>()
                .join("\n"),
        ),
    ] {
        ctx.write_and_flush("testdb", &lines).await.unwrap();
        check(&ctx, step, true).await;
    }
    ctx.query_port
        .execute_sql("OPTIMIZE TABLE `testdb_autogen_m__hb_latest_rows` FINAL")
        .await
        .unwrap();
    check(&ctx, "merged", true).await;

    ctx.query(
        "testdb",
        &format!("DELETE FROM m WHERE time >= {}", t + 4 * s),
    )
    .await
    .unwrap();
    check(&ctx, "deleted newest points", true).await;

    // Retention deletes with SQL of its own, from these two tables.
    for table in ["testdb_autogen_m", "testdb_autogen_m__hb_latest"] {
        ctx.query_port
            .execute_sql(&format!(
                "ALTER TABLE `{table}` DELETE WHERE time < fromUnixTimestamp64Nano(toInt64({}), 'UTC') SETTINGS mutations_sync = 2",
                t + s
            ))
            .await
            .unwrap();
    }
    check(&ctx, "series b expired", true).await;

    ctx.restart_points_sink();
    check(&ctx, "restarted", true).await;
    ctx.write_and_flush("testdb", &format!("m,host=a x=11 {}", t + 20 * s))
        .await
        .unwrap();
    check(&ctx, "written after the restart", true).await;
}

/// With a view of the user's on the fact table, two writes of one point stay
/// two rows, and a table of one row a series would lose a field: last-point
/// queries read the fact table, from the first write after the view too.
#[tokio::test]
#[serial(chdb)]
async fn newest_rows_are_not_kept_under_a_user_view() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    let last = "SELECT * FROM m GROUP BY host ORDER BY time DESC LIMIT 1";
    ctx.write_and_flush("testdb", &format!("m,host=a x=1,y=1 {t}"))
        .await
        .unwrap();
    ctx.query("testdb", last).await.unwrap();
    let kept = || {
        let state = ctx.points_sink.fact_read_state("testdb", "autogen", "m");
        state.latest_rows.is_some()
    };
    assert!(kept());
    for sql in [
        "CREATE TABLE `seen` (`series_id` UInt64) ENGINE = MergeTree ORDER BY `series_id`",
        "CREATE MATERIALIZED VIEW `seen_mv` TO `seen` AS SELECT `series_id` FROM `testdb_autogen_m`",
    ] {
        ctx.query_port.execute_sql(sql).await.unwrap();
    }
    ctx.write_and_flush("testdb", &format!("m,host=a x=2 {t}"))
        .await
        .unwrap();
    assert!(!kept(), "forgotten by the overwrite");
    let resp = ctx.query("testdb", last).await.unwrap();
    assert!(!kept(), "not built again");
    let row = &resp.results[0].series.as_ref().unwrap()[0].values[0];
    assert_eq!(
        (row[1].as_f64(), row[2].as_f64()),
        (Some(2.0), Some(1.0)),
        "{row:?}"
    );
}

/// After a restart, reads use the overwrite log the last process left
/// before anything is written: they deduplicate only its ranges.
#[tokio::test]
#[serial(chdb)]
async fn reads_after_a_restart_use_the_stored_overwrite_log() {
    let mut ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t = 1_780_000_000_000_000_000i64;
    ctx.write_and_flush("testdb", &format!("m,host=a v=1 {t}"))
        .await
        .unwrap();
    ctx.write_and_flush("testdb", &format!("m,host=a v=2 {t}"))
        .await
        .unwrap();
    ctx.restart_points_sink();
    assert!(
        ctx.points_sink
            .fact_read_state("testdb", "autogen", "m")
            .overwrites
            .is_none(),
        "a new sink knows nothing yet"
    );
    let resp = ctx
        .query("testdb", "SELECT count(v), sum(v) FROM m")
        .await
        .unwrap();
    let row = &resp.results[0].series.as_ref().unwrap()[0].values[0];
    assert_eq!(
        (row[1].as_f64(), row[2].as_f64()),
        (Some(1.0), Some(2.0)),
        "{row:?}"
    );
    let state = ctx.points_sink.fact_read_state("testdb", "autogen", "m");
    let (_, logged) = state.overwrites.expect("the read loaded the log");
    assert!(logged.iter().any(|&(a, b)| a <= t && t < b), "{logged:?}");
    assert!(state.latest.is_some());
}

/// The last point of each series, read from the latest-row table: the
/// newest time, each field's value there (from whichever write set it),
/// and after a DELETE the point before.
#[tokio::test]
#[serial(chdb)]
async fn last_point_of_each_series_comes_from_the_latest_rows() {
    let ctx = TestContext::new().unwrap();
    ctx.metadata.create_database("testdb").await.unwrap();
    let t0 = 1_780_000_000_000_000_000i64;
    let t1 = t0 + 10_000_000_000;
    ctx.write_and_flush(
        "testdb",
        &format!("m,host=a x=1,y=1 {t0}\nm,host=a x=2 {t1}\nm,host=b x=5,y=6 {t0}"),
    )
    .await
    .unwrap();
    ctx.write_and_flush("testdb", &format!("m,host=a y=3 {t1}"))
        .await
        .unwrap();
    let rows = ctx
        .query_port
        .execute_sql("SELECT count() AS n FROM `testdb_autogen_m__hb_latest`")
        .await
        .unwrap();
    assert!(count_of(&rows) >= 2, "{rows}");
    assert!(
        ctx.points_sink
            .fact_read_state("testdb", "autogen", "m")
            .latest
            .is_some(),
        "queries may use the latest-row table"
    );

    let last = |q: &'static str| {
        let ctx = &ctx;
        async move {
            let resp = ctx.query("testdb", q).await.unwrap();
            assert!(
                resp.results[0].error.is_none(),
                "{:?}",
                resp.results[0].error
            );
            let mut out: Vec<(String, Vec<serde_json::Value>)> = resp.results[0]
                .series
                .as_ref()
                .unwrap()
                .iter()
                .map(|s| {
                    let host = s.tags.as_ref().unwrap()["host"].clone();
                    (host, s.values[0].clone())
                })
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        }
    };
    let q = "SELECT * FROM m GROUP BY host ORDER BY time DESC LIMIT 1";
    let got = last(q).await;
    let xy = |v: &Vec<serde_json::Value>| {
        let cols: Vec<Option<f64>> = v.iter().skip(1).map(serde_json::Value::as_f64).collect();
        cols
    };
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!(xy(&got[0].1), vec![Some(2.0), Some(3.0)], "{got:?}");
    assert_eq!(xy(&got[1].1), vec![Some(5.0), Some(6.0)], "{got:?}");
    // a's newest point is t1, ten seconds after b's.
    assert!(
        got[0].1[0].as_str() > got[1].1[0].as_str(),
        "a at t1, b at t0: {got:?}"
    );

    let resp = ctx
        .query("testdb", &format!("DELETE FROM m WHERE time >= {t1}"))
        .await
        .unwrap();
    assert!(
        resp.results[0].error.is_none(),
        "{:?}",
        resp.results[0].error
    );
    ctx.flush_service.flush().await.unwrap();
    let got = last(q).await;
    assert_eq!(xy(&got[0].1), vec![Some(1.0), Some(1.0)], "{got:?}");
}
