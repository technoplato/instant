//! Real-time subscriptions via WebSocket.
//!
//! Demonstrates connecting to InstantDB over WebSocket, subscribing to
//! live query streams, and receiving updates as data changes.
//!
//! Equivalent to upstream InstantDB `db.subscribeQuery()` / `useQuery()` patterns.

use futures_util::StreamExt;
use instant_admin::ephemeral::create_ephemeral_app;
use instant_admin::AdminClient;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::json;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== realtime-subscriptions: Live query streams ===\n");

    // ── 1. Create an ephemeral app ──────────────────────────────────
    println!("1. Creating ephemeral app...");
    let app = create_ephemeral_app("realtime-example").await?;
    let admin = AdminClient::new(&app.id, &app.admin_token);
    println!("   App ID: {}\n", app.id);

    // Seed initial data
    println!("2. Seeding initial data...");
    admin
        .transact(&json!([
            ["update", "messages", &uuid(), {"text": "Hello from seed!", "ts": 1}],
        ]))
        .await?;
    println!("   1 message seeded.\n");

    // ── 2. Connect WebSocket client ─────────────────────────────────
    println!("3. Connecting WebSocket client...");
    let config = ConnectionConfig::admin(&app.id, &app.admin_token);
    let client = InstantAsync::new(config).await?;
    println!("   Connected! Session: {:?}\n", client.session_id().await);

    // ── 3. One-shot query ───────────────────────────────────────────
    println!("4. One-shot query via WebSocket...");
    let data = client.query(&json!({"messages": {}})).await?;
    let msgs = data["messages"].as_array().map(|a| a.len()).unwrap_or(0);
    println!("   Found {} message(s) via WebSocket.\n", msgs);

    // ── 4. Subscribe to live updates ────────────────────────────────
    println!("5. Subscribing to live message updates...");
    println!("   (Will insert 3 messages and print each stream update)\n");

    let mut stream = client.subscribe(&json!({"messages": {}})).await;

    // Spawn a task that inserts messages with delays
    let admin_clone = admin.clone();
    let inserter = tokio::spawn(async move {
        for i in 1..=3 {
            tokio::time::sleep(tokio::time::Duration::from_millis(800)).await;
            let id = uuid::Uuid::new_v4().to_string();
            admin_clone
                .transact(&json!([
                    ["update", "messages", &id, {"text": format!("Message #{i}"), "ts": i + 1}]
                ]))
                .await
                .unwrap();
            println!("   [writer] Inserted message #{i}");
        }
    });

    // Read stream updates
    let mut update_count = 0;
    while let Some(item) = stream.next().await {
        let data = item?;
        let msgs = data["messages"].as_array().map(|a| a.len()).unwrap_or(0);
        update_count += 1;
        println!("   [stream] Update #{update_count}: {msgs} total message(s)");

        // Stop after we've seen all inserts
        if msgs >= 4 {
            break;
        }
    }

    inserter.await?;
    println!();

    // ── 5. Multiple concurrent subscriptions ────────────────────────
    println!("6. Running two concurrent subscriptions...");

    // Create a second collection
    admin
        .transact(&json!([
            ["update", "counters", "c1", {"value": 0, "label": "Main"}],
        ]))
        .await?;

    let mut msg_stream = client.subscribe(&json!({"messages": {}})).await;
    let mut counter_stream = client.subscribe(&json!({"counters": {}})).await;

    // Insert into both collections
    admin
        .transact(&json!([
            ["update", "messages", &uuid(), {"text": "Concurrent test", "ts": 100}],
            ["update", "counters", "c1", {"value": 42, "label": "Main"}],
        ]))
        .await?;

    // Read one update from each
    if let Some(item) = msg_stream.next().await {
        let data = item?;
        let n = data["messages"].as_array().map(|a| a.len()).unwrap_or(0);
        println!("   [messages stream] {n} messages");
    }
    if let Some(item) = counter_stream.next().await {
        let data = item?;
        let val = data["counters"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(|c| c["value"].as_i64())
            .unwrap_or(0);
        println!("   [counters stream] counter value = {val}");
    }

    println!();

    // ── 6. Transact via WebSocket ───────────────────────────────────
    println!("7. Transacting via WebSocket client...");
    let tx_id = client
        .transact(&json!([
            ["update", "messages", &uuid(), {"text": "Sent via WebSocket!", "ts": 200}],
        ]))
        .await?;
    println!("   Transaction ID: {:?}\n", tx_id);

    // ── Cleanup ─────────────────────────────────────────────────────
    client.close().await;
    println!("=== Done! Client disconnected. App expires in 14 days. ===");
    Ok(())
}
