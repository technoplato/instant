//! Authentication flow with InstantDB.
//!
//! Demonstrates magic code auth, token creation, user management,
//! and impersonated queries for testing permissions.
//!
//! Equivalent to upstream InstantDB auth patterns:
//! `db.auth.sendMagicCode()`, `db.auth.signInWithMagicCode()`,
//! and admin-side `auth.createToken()`, `auth.getUser()`.

use instant_admin::ephemeral::create_ephemeral_app;
use instant_admin::{AdminClient, Impersonate};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== auth-flow: Authentication patterns ===\n");

    // ── 1. Create app ───────────────────────────────────────────────
    println!("1. Creating ephemeral app...");
    let app = create_ephemeral_app("auth-example").await?;
    let client = AdminClient::new(&app.id, &app.admin_token);
    println!("   App ID: {}\n", app.id);

    // ── 2. Magic code flow ──────────────────────────────────────────
    println!("2. Magic code authentication flow...");
    println!("   (Using create_magic_code — returns code directly, no email sent)\n");

    let email = "alice@example.com";

    // Step A: Generate a magic code
    let magic = client.create_magic_code(email).await?;
    println!("   Generated magic code for {}: {}", email, magic.code);

    // Step B: Verify the code
    let result = client.verify_magic_code(email, &magic.code).await?;
    println!("   Verified! User ID: {}", result.user.id);
    println!(
        "   Refresh token: {}...",
        result
            .user
            .refresh_token
            .as_deref()
            .unwrap_or("none")
            .chars()
            .take(20)
            .collect::<String>()
    );
    println!();

    // ── 3. Token creation (server-side) ─────────────────────────────
    println!("3. Server-side token creation...");

    // Create token for a second user
    let bob = client.create_token_by_email("bob@example.com").await?;
    println!("   Created token for bob@example.com");
    println!("   Bob's user ID: {}", bob.id);
    println!(
        "   Bob's token: {}...\n",
        bob.refresh_token
            .as_deref()
            .unwrap_or("none")
            .chars()
            .take(20)
            .collect::<String>()
    );

    // ── 4. User lookup ──────────────────────────────────────────────
    println!("4. Looking up users...");

    let alice = client.get_user_by_email("alice@example.com").await?;
    println!("   Found alice: {} ({})", alice.email, alice.id);

    let bob_by_id = client.get_user_by_id(&bob.id).await?;
    println!("   Found bob by ID: {} ({})\n", bob_by_id.email, bob_by_id.id);

    // ── 5. Impersonated queries ─────────────────────────────────────
    println!("5. Impersonated queries (for testing permissions)...");

    // Seed some data
    client
        .transact(&json!([
            ["update", "todos", "t1", {"text": "Alice's todo", "owner_email": "alice@example.com"}],
            ["update", "todos", "t2", {"text": "Bob's todo", "owner_email": "bob@example.com"}],
            ["update", "todos", "t3", {"text": "Public todo", "owner_email": "public"}],
        ]))
        .await?;

    // Admin query (sees everything)
    let admin_data = client.query(&json!({"todos": {}})).await?;
    let admin_count = admin_data["todos"].as_array().map(|a| a.len()).unwrap_or(0);
    println!("   Admin sees: {} todos", admin_count);

    // Query as Alice
    let alice_data = client
        .query_as(
            &json!({"todos": {}}),
            &Impersonate::Email("alice@example.com".into()),
        )
        .await?;
    let alice_count = alice_data["todos"].as_array().map(|a| a.len()).unwrap_or(0);
    println!("   As alice@example.com: {} todos", alice_count);
    println!("   (Without permission rules, all users see all data)");

    // Query as guest
    let guest_data = client
        .query_as(&json!({"todos": {}}), &Impersonate::Guest)
        .await?;
    let guest_count = guest_data["todos"].as_array().map(|a| a.len()).unwrap_or(0);
    println!("   As guest: {} todos\n", guest_count);

    // ── 6. Sign out ─────────────────────────────────────────────────
    println!("6. Signing out bob...");
    client.sign_out_by_email("bob@example.com").await?;
    println!("   Bob signed out (refresh token invalidated).\n");

    // ── 7. Delete user ──────────────────────────────────────────────
    println!("7. Deleting bob's account...");
    client.delete_user_by_email("bob@example.com").await?;
    println!("   Bob deleted.\n");

    // Verify alice still exists
    let alice_check = client.get_user_by_email("alice@example.com").await;
    println!(
        "   Alice still exists: {}",
        alice_check.is_ok()
    );
    println!();

    println!("=== Done! App expires in 14 days. ===");
    Ok(())
}
