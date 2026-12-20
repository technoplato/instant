//! Basic CRUD operations with InstantDB.
//!
//! Demonstrates create, read, update, delete, and link/unlink
//! using the admin HTTP client and raw JSON transaction steps.
//!
//! Equivalent to the upstream InstantDB "task-tracker" and "vite-vanilla" examples.

use instant_admin::ephemeral::create_ephemeral_app;
use instant_admin::AdminClient;
use serde_json::json;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== basic-crud: InstantDB CRUD from Rust ===\n");

    // ── 1. Create an ephemeral app ──────────────────────────────────
    println!("1. Creating ephemeral app...");
    let app = create_ephemeral_app("basic-crud-example").await?;
    let client = AdminClient::new(&app.id, &app.admin_token);
    println!("   App ID: {}\n", app.id);

    // ── 2. Create ───────────────────────────────────────────────────
    println!("2. CREATE — inserting todos...");
    let todo1_id = uuid();
    let todo2_id = uuid();
    let todo3_id = uuid();

    client
        .transact(&json!([
            ["update", "todos", &todo1_id, {"text": "Buy groceries", "done": false, "priority": 1}],
            ["update", "todos", &todo2_id, {"text": "Write Rust code", "done": false, "priority": 2}],
            ["update", "todos", &todo3_id, {"text": "Read a book", "done": true, "priority": 3}],
        ]))
        .await?;
    println!("   Inserted 3 todos.\n");

    // ── 3. Read ─────────────────────────────────────────────────────
    println!("3. READ — fetching all todos...");
    let data = client.query(&json!({"todos": {}})).await?;
    let todos = data["todos"].as_array().unwrap();
    for todo in todos {
        println!(
            "   [{}] {} (priority: {})",
            if todo["done"].as_bool().unwrap_or(false) { "x" } else { " " },
            todo["text"].as_str().unwrap_or("?"),
            todo["priority"],
        );
    }
    println!();

    // ── 4. Read with filters ────────────────────────────────────────
    println!("4. READ — only incomplete todos...");
    let data = client
        .query(&json!({
            "todos": {
                "$": {
                    "where": {"done": false},
                    "order": {"serverCreatedAt": "asc"},
                }
            }
        }))
        .await?;
    let incomplete = data["todos"].as_array().unwrap();
    println!("   Found {} incomplete todos.", incomplete.len());
    for todo in incomplete {
        println!("   - {}", todo["text"].as_str().unwrap_or("?"));
    }
    println!();

    // ── 5. Update ───────────────────────────────────────────────────
    println!("5. UPDATE — marking 'Buy groceries' as done...");
    client
        .transact(&json!([
            ["update", "todos", &todo1_id, {"done": true}],
        ]))
        .await?;

    let data = client.query(&json!({"todos": {}})).await?;
    let done_count = data["todos"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["done"].as_bool().unwrap_or(false))
        .count();
    println!("   Now {} of 3 todos are done.\n", done_count);

    // ── 6. Merge (partial update) ───────────────────────────────────
    println!("6. MERGE — adding a 'tag' field to todo 2...");
    client
        .transact(&json!([
            ["merge", "todos", &todo2_id, {"tag": "coding"}],
        ]))
        .await?;

    let data = client.query(&json!({"todos": {}})).await?;
    let todo2 = data["todos"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"].as_str() == Some(&todo2_id))
        .unwrap();
    println!(
        "   Todo 2 now has tag: {:?}\n",
        todo2["tag"].as_str().unwrap_or("none")
    );

    // ── 7. Delete ───────────────────────────────────────────────────
    println!("7. DELETE — removing 'Read a book'...");
    client
        .transact(&json!([
            ["delete-entity", "todos", &todo3_id],
        ]))
        .await?;

    let data = client.query(&json!({"todos": {}})).await?;
    println!(
        "   {} todos remaining.\n",
        data["todos"].as_array().unwrap().len()
    );

    // ── 8. Links ────────────────────────────────────────────────────
    println!("8. LINKS — creating a user and linking to a todo...");
    let user_id = uuid();
    client
        .transact(&json!([
            ["update", "users", &user_id, {"name": "Alice", "email": "alice@example.com"}],
            ["link", "users", &user_id, {"todos": &todo1_id}],
        ]))
        .await?;

    // Query with nested relationships
    let data = client
        .query(&json!({
            "users": {
                "todos": {}
            }
        }))
        .await?;
    let user = &data["users"].as_array().unwrap()[0];
    let user_todos = user["todos"].as_array().unwrap();
    println!("   User '{}' has {} linked todo(s).", user["name"], user_todos.len());
    for t in user_todos {
        println!("   - {}", t["text"].as_str().unwrap_or("?"));
    }
    println!();

    // ── 9. Unlink ───────────────────────────────────────────────────
    println!("9. UNLINK — removing the link...");
    client
        .transact(&json!([
            ["unlink", "users", &user_id, {"todos": &todo1_id}],
        ]))
        .await?;

    let data = client
        .query(&json!({
            "users": {
                "todos": {}
            }
        }))
        .await?;
    let user_todos = data["users"].as_array().unwrap()[0]["todos"]
        .as_array()
        .unwrap();
    println!("   User now has {} linked todo(s).\n", user_todos.len());

    println!("=== Done! App expires in 14 days. ===");
    Ok(())
}
