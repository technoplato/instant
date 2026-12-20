//! ┌─────────────────────────────────────────────────┐
//! │  ASSERTIONS                                      │
//! │  Assertion helpers for integration tests         │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   assert_query_contains(client, q, key, n)       │
//! │   assert_query_at_least(client, q, key, min)     │
//! │   assert_query_empty(client, q, key)             │
//! │   wait_for(client, q, pred, timeout) -> Result   │
//! │                                                  │
//! │   ┌─────────┐  query  ┌──────────┐  check       │
//! │   │  Test   │──────▶│ AdminAPI │──────▶ assert   │
//! │   └─────────┘        └──────────┘                │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Reduce boilerplate in integration tests    │
//! │       that query the admin API and check results. │
//! │  ALTERNATIVES: Raw assert! + manual query calls  │
//! │  TESTED BY: used across all integration tests    │
//! │  EDGE CASES: timeout in wait_for; empty result   │
//! │              arrays; query returning non-array    │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-test/src/assertions.rs          │
//! └─────────────────────────────────────────────────┘
//!
//! Assertion helpers for InstantDB integration tests.
//!
//! Provides convenience functions like [`assert_query_contains`] and
//! [`assert_eventually`] that query the admin API and check results,
//! reducing boilerplate in test cases.

use instant_admin::AdminClient;
use serde_json::Value;
use std::time::Duration;

/// Assert that a query returns data containing a key with a specific count of items.
pub async fn assert_query_contains(
    client: &AdminClient,
    query: &Value,
    key: &str,
    expected_count: usize,
) {
    let result = client.query(query).await.expect("query failed");
    let items = result
        .get(key)
        .and_then(|v| v.as_array())
        .expect(&format!("expected '{}' to be an array in result", key));
    assert_eq!(
        items.len(),
        expected_count,
        "expected {} items in '{}', got {}. Result: {}",
        expected_count,
        key,
        items.len(),
        serde_json::to_string_pretty(&result).unwrap_or_default()
    );
}

/// Assert that a query returns data containing a key with at least N items.
pub async fn assert_query_at_least(
    client: &AdminClient,
    query: &Value,
    key: &str,
    min_count: usize,
) {
    let result = client.query(query).await.expect("query failed");
    let items = result
        .get(key)
        .and_then(|v| v.as_array())
        .expect(&format!("expected '{}' to be an array in result", key));
    assert!(
        items.len() >= min_count,
        "expected at least {} items in '{}', got {}",
        min_count,
        key,
        items.len()
    );
}

/// Wait for a query to match a predicate, with timeout.
pub async fn wait_for<F>(
    client: &AdminClient,
    query: &Value,
    predicate: F,
    timeout: Duration,
) -> Result<Value, String>
where
    F: Fn(&Value) -> bool,
{
    let start = std::time::Instant::now();
    let poll_interval = Duration::from_millis(200);

    loop {
        if start.elapsed() > timeout {
            return Err(format!(
                "Timed out after {:?} waiting for query predicate",
                timeout
            ));
        }

        match client.query(query).await {
            Ok(result) => {
                if predicate(&result) {
                    return Ok(result);
                }
            }
            Err(e) => {
                if start.elapsed() > timeout {
                    return Err(format!("Query failed after timeout: {}", e));
                }
            }
        }

        tokio::time::sleep(poll_interval).await;
    }
}

/// Assert that a query returns an empty array for the given key.
pub async fn assert_query_empty(client: &AdminClient, query: &Value, key: &str) {
    assert_query_contains(client, query, key, 0).await;
}
