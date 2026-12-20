//! Typed schema definition with derive macros.
//!
//! Demonstrates how to define entities, links, and a schema using
//! `#[derive(InstantEntity)]`, `#[derive(InstantLinks)]`, and `instant_schema!`,
//! then deploy and use them.
//!
//! Equivalent to upstream InstantDB `instant.schema.ts` + `instant.perms.ts` patterns.

use instant_admin::ephemeral::create_ephemeral_app;
use instant_admin::AdminClient;
use instant_core::typed::{InstantEntity, InstantSchema};
use instant_schema::{instant_schema, InstantEntity, InstantLinks};
use serde_json::json;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ── Schema Definition ───────────────────────────────────────────────

#[derive(InstantEntity)]
#[instant(name = "products")]
struct Product {
    #[instant(indexed, unique)]
    slug: String,
    title: String,
    price: f64,
    #[instant(optional)]
    description: Option<String>,
    draft: bool,
}

#[derive(InstantEntity)]
#[instant(name = "reviews")]
struct Review {
    body: String,
    rating: f64,
    #[instant(indexed)]
    author: String,
}

#[derive(InstantEntity)]
#[instant(name = "categories")]
struct Category {
    #[instant(unique)]
    name: String,
    #[instant(optional)]
    color: Option<String>,
}

#[derive(InstantLinks)]
#[allow(dead_code)]
enum AppLinks {
    #[instant(
        forward(on = "products", has = "many", label = "reviews"),
        reverse(on = "reviews", has = "one", label = "product"),
    )]
    ProductReviews,

    #[instant(
        forward(on = "categories", has = "many", label = "products"),
        reverse(on = "products", has = "many", label = "categories"),
    )]
    CategoryProducts,
}

instant_schema! {
    schema AppSchema {
        entities: [Product, Review, Category],
        links: AppLinks,
    }
}

// ── Main ────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== typed-schema: Derive macros + schema deployment ===\n");

    // ── 1. Create app ───────────────────────────────────────────────
    println!("1. Creating ephemeral app...");
    let app = create_ephemeral_app("typed-schema-example").await?;
    let client = AdminClient::new(&app.id, &app.admin_token);
    println!("   App ID: {}\n", app.id);

    // ── 2. Deploy schema ────────────────────────────────────────────
    println!("2. Deploying schema...");
    let schema_value = AdminClient::schema_def_to_push_value(&AppSchema::schema_def());
    println!("   Schema JSON:\n{}\n", serde_json::to_string_pretty(&schema_value)?);

    client.deploy_schema(&schema_value).await?;
    println!("   Schema deployed!\n");

    // ── 3. Verify schema ────────────────────────────────────────────
    println!("3. Pulling schema back to verify...");
    let pulled = client.pull_schema().await?;
    let entities: Vec<&str> = pulled["schema"]["entities"]
        .as_object()
        .map(|m| m.keys().map(|k| k.as_str()).collect())
        .unwrap_or_default();
    println!("   Entities in DB: {:?}", entities);

    let links: Vec<&str> = pulled["schema"]["links"]
        .as_object()
        .map(|m| m.keys().map(|k| k.as_str()).collect())
        .unwrap_or_default();
    println!("   Links in DB: {:?}\n", links);

    // ── 4. Typed creates ────────────────────────────────────────────
    println!("4. Creating data with typed entities...");
    let widget_id = uuid();
    let gadget_id = uuid();

    let widget = Product {
        slug: "widget-pro".into(),
        title: "Widget Pro".into(),
        price: 29.99,
        description: Some("The best widget money can buy.".into()),
        draft: false,
    };
    let widget_chunk = Product::create(widget_id.as_str(), &widget);
    client.transact_chunks(&[widget_chunk]).await?;

    let gadget = Product {
        slug: "gadget-lite".into(),
        title: "Gadget Lite".into(),
        price: 9.99,
        description: None,
        draft: true,
    };
    let gadget_chunk = Product::create(gadget_id.as_str(), &gadget);
    client.transact_chunks(&[gadget_chunk]).await?;
    println!("   Created 2 products.\n");

    // ── 5. Typed queries ────────────────────────────────────────────
    println!("5. Running typed queries...");

    // All products
    let q: serde_json::Value = Product::query().build().into();
    let data = client.query(&q).await?;
    let products = data["products"].as_array().unwrap();
    println!("   All products: {} found", products.len());

    // Filtered: non-draft, price > $10
    let q: serde_json::Value = Product::query()
        .filter(Product::FIELDS.draft.eq(false))
        .order(Product::FIELDS.price, instant_core::typed::OrderDir::Desc)
        .build()
        .into();
    let data = client.query(&q).await?;
    let products = data["products"].as_array().unwrap();
    println!("   Non-draft products: {} found", products.len());
    for p in products {
        println!(
            "   - {} (${:.2})",
            p["title"].as_str().unwrap_or("?"),
            p["price"].as_f64().unwrap_or(0.0),
        );
    }
    println!();

    // ── 6. Create reviews and link ──────────────────────────────────
    println!("6. Creating reviews and linking to products...");
    let review1_id = uuid();
    let review2_id = uuid();
    client
        .transact(&json!([
            ["update", "reviews", &review1_id, {"body": "Absolutely love it!", "rating": 5, "author": "alice"}],
            ["update", "reviews", &review2_id, {"body": "Good value for the price.", "rating": 4, "author": "bob"}],
            ["link", "products", &widget_id, {"reviews": &review1_id}],
            ["link", "products", &widget_id, {"reviews": &review2_id}],
        ]))
        .await?;
    println!("   Linked 2 reviews to Widget Pro.\n");

    // ── 7. Nested query ─────────────────────────────────────────────
    println!("7. Querying products with nested reviews...");
    let data = client
        .query(&json!({
            "products": {
                "reviews": {}
            }
        }))
        .await?;

    for product in data["products"].as_array().unwrap() {
        let reviews = product["reviews"].as_array().map(|a| a.len()).unwrap_or(0);
        println!(
            "   {} — {} review(s)",
            product["title"].as_str().unwrap_or("?"),
            reviews,
        );
        if let Some(revs) = product["reviews"].as_array() {
            for r in revs {
                println!(
                    "     {} — {} stars by {}",
                    r["body"].as_str().unwrap_or(""),
                    r["rating"],
                    r["author"].as_str().unwrap_or("?"),
                );
            }
        }
    }
    println!();

    // ── 8. Categories (many-to-many) ────────────────────────────────
    println!("8. Creating categories and many-to-many links...");
    let cat_electronics_id = uuid();
    let cat_deals_id = uuid();
    client
        .transact(&json!([
            ["update", "categories", &cat_electronics_id, {"name": "Electronics", "color": "#3b82f6"}],
            ["update", "categories", &cat_deals_id, {"name": "Deals", "color": "#ef4444"}],
            ["link", "categories", &cat_electronics_id, {"products": &widget_id}],
            ["link", "categories", &cat_electronics_id, {"products": &gadget_id}],
            ["link", "categories", &cat_deals_id, {"products": &gadget_id}],
        ]))
        .await?;

    let data = client
        .query(&json!({
            "categories": {
                "products": {}
            }
        }))
        .await?;

    for cat in data["categories"].as_array().unwrap() {
        let prods = cat["products"].as_array().map(|a| a.len()).unwrap_or(0);
        println!("   {} — {} product(s)", cat["name"].as_str().unwrap_or("?"), prods);
    }
    println!();

    println!("=== Done! App expires in 14 days. ===");
    Ok(())
}
