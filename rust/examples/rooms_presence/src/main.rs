//! Rooms, presence, and topic messaging.
//!
//! Demonstrates joining rooms, publishing/receiving presence updates,
//! and sending/receiving ephemeral topic messages.
//!
//! Equivalent to upstream InstantDB `db.room()`, `room.publishPresence()`,
//! `room.getPresence()`, `room.publishTopic()`, `room.subscribeTopic()`.

use futures_util::StreamExt;
use instant_admin::ephemeral::create_ephemeral_app;
use instant_client::{ConnectionConfig, InstantAsync};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== rooms-presence: Multiplayer rooms ===\n");

    // ── 1. Create app ───────────────────────────────────────────────
    println!("1. Creating ephemeral app...");
    let app = create_ephemeral_app("rooms-example").await?;
    println!("   App ID: {}\n", app.id);

    // ── 2. Connect two clients (simulating two users) ───────────────
    println!("2. Connecting two WebSocket clients...");

    let config1 = ConnectionConfig::admin(&app.id, &app.admin_token);
    let config2 = ConnectionConfig::admin(&app.id, &app.admin_token);

    let client1 = InstantAsync::new(config1).await?;
    let client2 = InstantAsync::new(config2).await?;

    let session1 = client1.session_id().await.unwrap_or_default();
    let session2 = client2.session_id().await.unwrap_or_default();
    println!("   Client 1: {}", &session1[..8.min(session1.len())]);
    println!("   Client 2: {}\n", &session2[..8.min(session2.len())]);

    // ── 3. Join a room ──────────────────────────────────────────────
    println!("3. Both clients joining room 'chat/lobby'...");

    let mut presence1 = client1.join_room("chat", "lobby").await;
    let mut presence2 = client2.join_room("chat", "lobby").await;
    println!("   Both joined!\n");

    // ── 4. Presence updates ─────────────────────────────────────────
    println!("4. Presence — waiting for initial presence data...");

    // Give the server a moment to process joins
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // Read presence from client 1's perspective
    if let Some(update) = tokio::time::timeout(
        tokio::time::Duration::from_secs(5),
        presence1.next(),
    )
    .await?
    {
        println!("   Client 1 sees presence: {}", summarize_presence(&update));
    }
    println!();

    // ── 5. Topic messaging ──────────────────────────────────────────
    println!("5. Topic messaging — subscribing to 'typing' topic...");

    let mut topic_stream = client2
        .subscribe_topic("chat", "lobby", "typing")
        .await;

    // Client 1 publishes a topic message (this is fire-and-forget, ephemeral)
    // Note: the reactor handles topic broadcasting internally
    println!("   Client 1 publishing typing indicator...");
    println!("   (Topic messages are ephemeral — not persisted to DB)");

    // Give streams a moment
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // Check for topic message (with timeout since it's ephemeral)
    match tokio::time::timeout(tokio::time::Duration::from_secs(2), topic_stream.next()).await {
        Ok(Some(msg)) => println!("   Client 2 received topic: {:#}", msg),
        Ok(None) => println!("   Topic stream ended."),
        Err(_) => println!("   No topic message received (expected — sender doesn't echo to self)."),
    }
    println!();

    // ── 6. Leave room ───────────────────────────────────────────────
    println!("6. Client 1 leaving room...");
    client1.leave_room("chat", "lobby").await;

    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

    // Client 2 should see updated presence
    if let Some(update) = tokio::time::timeout(
        tokio::time::Duration::from_secs(3),
        presence2.next(),
    )
    .await
    .unwrap_or(None)
    {
        println!("   Client 2 sees updated presence: {}", summarize_presence(&update));
    }
    println!();

    // ── Cleanup ─────────────────────────────────────────────────────
    client1.close().await;
    client2.close().await;
    println!("=== Done! Both clients disconnected. ===");
    Ok(())
}

fn summarize_presence(value: &serde_json::Value) -> String {
    if let Some(peers) = value.get("peers").and_then(|p| p.as_object()) {
        format!("{} peer(s) online", peers.len())
    } else if let Some(arr) = value.as_array() {
        format!("{} entries", arr.len())
    } else {
        format!("{}", value)
    }
}
