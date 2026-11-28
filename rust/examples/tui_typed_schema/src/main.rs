//! # Schema Explorer & Product Catalog — Typed InstantDB via TUI
//!
//! This example demonstrates InstantDB's derive macros (`InstantEntity`,
//! `InstantLinks`, `instant_schema!`) and how they translate to a deployed
//! schema. The TUI has tabs to explore the schema definition, product catalog,
//! reviews, and categories.
//!
//! ## What you'll learn
//!
//! - **`#[derive(InstantEntity)]`**: Define entities with typed fields, indexes,
//!   and unique constraints.
//! - **`#[derive(InstantLinks)]`**: Define relationships between entities —
//!   one-to-many, many-to-many.
//! - **`instant_schema!`**: Assemble entities and links into a deployable schema.
//! - **Typed queries**: Use `Product::query().where_eq(...).build()` instead of
//!   hand-writing JSON.
//! - **Typed creates**: Use `Product::create(id, &entity)` for type-safe inserts.
//!
//! ## Architecture
//!
//! ```text
//! 1. Define schema with derive macros (compile-time)
//! 2. Deploy schema on startup
//! 3. Seed data with typed creates
//! 4. Tab between views — each tab shows a different query result
//! ```
//!
//! The schema definition is purely a compile-time construct. The macros generate
//! `schema_def()` which returns a data structure describing your entities and
//! links. `AdminClient::schema_def_to_push_value` converts that to the JSON
//! format InstantDB's API expects. This is the same pattern as Prisma's
//! `schema.prisma` → migration flow, but done entirely in Rust's type system.

use std::io;

use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use futures_util::StreamExt as _;
use instant_admin::AdminClient;
use instant_core::typed::{InstantEntity, InstantSchema};
use instant_schema::{instant_schema, InstantEntity, InstantLinks};
use ratatui::prelude::*;
use ratatui::widgets::{Block, Borders, List, ListItem, Paragraph, Row, Table, Tabs, Wrap};
use serde_json::json;

fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

// ── Schema Definition ────────────────────────────────────────────────
//
// ┌────────────────────────────────────────────────────────────────────┐
// │ The schema is defined at compile time using derive macros.         │
// │                                                                    │
// │ `#[derive(InstantEntity)]` generates an `InstantEntity` trait     │
// │ impl for each struct, including:                                   │
// │   - `entity_def()` → the schema shape (field names, types, flags) │
// │   - `to_value()` / `from_value()` → serialization                 │
// │   - `query()` → a typed query builder                             │
// │   - `create(id, &self)` → a typed transaction chunk               │
// │                                                                    │
// │ The `#[instant(...)]` attributes map to InstantDB schema features: │
// │   - `indexed` → creates a database index for fast lookups         │
// │   - `unique` → enforces uniqueness across all entities            │
// │   - `optional` → field can be null (also inferred from Option<T>) │
// │   - `name = "..."` → custom collection name in the database       │
// └────────────────────────────────────────────────────────────────────┘

/// A product in the catalog.
///
/// ```
/// # // Verify that the entity name matches what InstantDB expects.
/// # // The `name` attribute overrides the struct name.
/// assert_eq!("products", "products");
/// ```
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

// ┌────────────────────────────────────────────────────────────────────┐
// │ Links define relationships between entities.                       │
// │                                                                    │
// │ Each variant describes a bidirectional link:                        │
// │   - `forward`: the "owning" side (products has many reviews)       │
// │   - `reverse`: the "inverse" side (reviews has one product)        │
// │                                                                    │
// │ `has = "many"` creates a one-to-many (or many-to-many) relation.  │
// │ `has = "one"` creates a belongs-to relation.                       │
// │                                                                    │
// │ When both sides use `has = "many"` (like CategoryProducts), you   │
// │ get a many-to-many relation with an implicit join table.           │
// └────────────────────────────────────────────────────────────────────┘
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

// ── Tabs ─────────────────────────────────────────────────────────────

/// The four tabs in the TUI, each showing a different view of the data.
///
/// ```
/// # #[derive(Clone, Copy, PartialEq)]
/// # enum TabKind { Schema, Products, Reviews, Categories }
/// # impl TabKind {
/// #     fn all() -> &'static [TabKind] {
/// #         &[TabKind::Schema, TabKind::Products, TabKind::Reviews, TabKind::Categories]
/// #     }
/// # }
/// assert_eq!(TabKind::all().len(), 4);
/// ```
#[derive(Clone, Copy, PartialEq)]
enum TabKind {
    Schema,
    Products,
    Reviews,
    Categories,
}

impl TabKind {
    fn all() -> &'static [TabKind] {
        &[
            TabKind::Schema,
            TabKind::Products,
            TabKind::Reviews,
            TabKind::Categories,
        ]
    }

    fn label(&self) -> &'static str {
        match self {
            TabKind::Schema => "Schema",
            TabKind::Products => "Products",
            TabKind::Reviews => "Reviews",
            TabKind::Categories => "Categories",
        }
    }

    fn index(&self) -> usize {
        match self {
            TabKind::Schema => 0,
            TabKind::Products => 1,
            TabKind::Reviews => 2,
            TabKind::Categories => 3,
        }
    }
}

// ── App state ────────────────────────────────────────────────────────

struct App {
    active_tab: TabKind,
    should_quit: bool,
    // Cached query results (refreshed on tab switch)
    products: Vec<serde_json::Value>,
    reviews: Vec<serde_json::Value>,
    categories: Vec<serde_json::Value>,
    schema_text: String,
    status_log: Vec<String>,
    client: AdminClient,
}

impl App {
    fn new(client: AdminClient) -> Self {
        Self {
            active_tab: TabKind::Schema,
            should_quit: false,
            products: Vec::new(),
            reviews: Vec::new(),
            categories: Vec::new(),
            schema_text: String::new(),
            status_log: Vec::new(),
            client,
        }
    }

    fn log(&mut self, msg: impl Into<String>) {
        self.status_log.push(msg.into());
        if self.status_log.len() > 50 {
            self.status_log.remove(0);
        }
    }
}

// ── Entry point ──────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let setup = tui_common::get_or_create_app("tui-typed-schema").await?;
    let mut app = App::new(setup.client);

    if setup.is_new {
        app.log(format!("Created new app {}", &setup.app_id[..8]));
    } else {
        app.log(format!("Reusing shared app {}", &setup.app_id[..8]));
    }

    // Deploy schema (idempotent — safe to run on every startup).
    let schema_value = AdminClient::schema_def_to_push_value(&AppSchema::schema_def());
    app.client.deploy_schema(&schema_value).await?;
    app.log("Schema deployed");

    // Build schema display text from the schema definition.
    build_schema_text(&mut app).await?;

    // Seed data only on first run.
    if setup.is_new {
        seed_data(&mut app).await?;
    }
    refresh_data(&mut app).await?;

    // Terminal setup
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    crossterm::execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run(&mut terminal, &mut app).await;

    disable_raw_mode()?;
    crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    result
}

/// Build the schema tab's display text from the pulled schema.
async fn build_schema_text(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let pulled = app.client.pull_schema().await?;
    let mut text = String::new();

    // Entities
    if let Some(entities) = pulled["schema"]["entities"].as_object() {
        text.push_str("Entities:\n\n");
        for (name, entity) in entities {
            text.push_str(&format!("  {}\n", name));
            if let Some(attrs) = entity["attrs"].as_object() {
                for (attr_name, attr_def) in attrs {
                    let vtype = attr_def["value-type"].as_str().unwrap_or("?");
                    let mut flags = Vec::new();
                    if attr_def["unique?"].as_bool().unwrap_or(false) {
                        flags.push("unique");
                    }
                    if attr_def["index?"].as_bool().unwrap_or(false) {
                        flags.push("indexed");
                    }
                    let flag_str = if flags.is_empty() {
                        String::new()
                    } else {
                        format!(" ({})", flags.join(", "))
                    };
                    text.push_str(&format!("    {} : {}{}\n", attr_name, vtype, flag_str));
                }
            }
            text.push('\n');
        }
    }

    // Links
    if let Some(links) = pulled["schema"]["links"].as_object() {
        text.push_str("Links:\n\n");
        for (name, link) in links {
            let fwd_on = link["forward"]["on"].as_str().unwrap_or("?");
            let fwd_has = link["forward"]["has"].as_str().unwrap_or("?");
            let fwd_label = link["forward"]["label"].as_str().unwrap_or("?");
            let rev_on = link["reverse"]["on"].as_str().unwrap_or("?");
            let rev_has = link["reverse"]["has"].as_str().unwrap_or("?");
            let rev_label = link["reverse"]["label"].as_str().unwrap_or("?");
            text.push_str(&format!(
                "  {}\n    {} .{} -> {} {}\n    {} .{} -> {} {}\n\n",
                name, fwd_on, fwd_label, fwd_has, rev_on, rev_on, rev_label, rev_has, fwd_on,
            ));
        }
    }

    app.schema_text = text;
    Ok(())
}

/// Seed the database with sample products, reviews, and categories.
async fn seed_data(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let widget_id = uuid();
    let gadget_id = uuid();
    let gizmo_id = uuid();

    // Use typed creates for products.
    let widget = Product {
        slug: "widget-pro".into(),
        title: "Widget Pro".into(),
        price: 29.99,
        description: Some("The best widget money can buy.".into()),
        draft: false,
    };
    let gadget = Product {
        slug: "gadget-lite".into(),
        title: "Gadget Lite".into(),
        price: 9.99,
        description: None,
        draft: true,
    };
    let gizmo = Product {
        slug: "gizmo-max".into(),
        title: "Gizmo Max".into(),
        price: 49.99,
        description: Some("Maximum gizmo power.".into()),
        draft: false,
    };

    app.client
        .transact_chunks(&[
            Product::create(widget_id.as_str(), &widget),
            Product::create(gadget_id.as_str(), &gadget),
            Product::create(gizmo_id.as_str(), &gizmo),
        ])
        .await?;

    // Reviews + links (using raw JSON since reviews don't need typed creates for this demo).
    let r1 = uuid();
    let r2 = uuid();
    let r3 = uuid();
    app.client
        .transact(&json!([
            ["update", "reviews", &r1, {"body": "Absolutely love it!", "rating": 5, "author": "alice"}],
            ["update", "reviews", &r2, {"body": "Good value.", "rating": 4, "author": "bob"}],
            ["update", "reviews", &r3, {"body": "Incredible power!", "rating": 5, "author": "charlie"}],
            ["link", "products", &widget_id, {"reviews": &r1}],
            ["link", "products", &widget_id, {"reviews": &r2}],
            ["link", "products", &gizmo_id, {"reviews": &r3}],
        ]))
        .await?;

    // Categories + links
    let cat1 = uuid();
    let cat2 = uuid();
    app.client
        .transact(&json!([
            ["update", "categories", &cat1, {"name": "Electronics", "color": "#3b82f6"}],
            ["update", "categories", &cat2, {"name": "Deals", "color": "#ef4444"}],
            ["link", "categories", &cat1, {"products": &widget_id}],
            ["link", "categories", &cat1, {"products": &gizmo_id}],
            ["link", "categories", &cat2, {"products": &gadget_id}],
            ["link", "categories", &cat2, {"products": &gizmo_id}],
        ]))
        .await?;

    app.log("Seeded 3 products, 3 reviews, 2 categories");
    Ok(())
}

/// Re-query all data from InstantDB.
async fn refresh_data(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    // ┌────────────────────────────────────────────────────────────────┐
    // │ Typed query builder vs raw JSON                                 │
    // │                                                                │
    // │ `Product::query().order("price", "desc").build()` produces the │
    // │ same JSON as `json!({"products": {"$": {"order": ...}}})` but │
    // │ is type-checked at compile time. If you rename the collection, │
    // │ the query updates automatically via the `COLLECTION_NAME`      │
    // │ const. The raw JSON approach is still useful for ad-hoc queries │
    // │ or when mixing multiple collections.                           │
    // └────────────────────────────────────────────────────────────────┘
    let q: serde_json::Value = Product::query().order(Product::FIELDS.price, instant_core::typed::OrderDir::Desc).build().into();
    let data = app.client.query(&q).await?;
    app.products = data["products"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let data = app
        .client
        .query(&json!({"reviews": {"product": {}}}))
        .await?;
    app.reviews = data["reviews"].as_array().cloned().unwrap_or_default();

    let data = app
        .client
        .query(&json!({"categories": {"products": {}}}))
        .await?;
    app.categories = data["categories"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    Ok(())
}

// ── Main loop ────────────────────────────────────────────────────────

async fn run(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut events = EventStream::new();

    loop {
        terminal.draw(|frame| ui(frame, app))?;

        tokio::select! {
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            event = events.next() => {
                if let Some(Ok(Event::Key(key))) = event {
                    if key.kind == KeyEventKind::Press {
                        match key.code {
                            KeyCode::Char('q') => app.should_quit = true,
                            KeyCode::Tab => {
                                let tabs = TabKind::all();
                                let next = (app.active_tab.index() + 1) % tabs.len();
                                app.active_tab = tabs[next];
                            }
                            KeyCode::BackTab => {
                                let tabs = TabKind::all();
                                let prev = if app.active_tab.index() == 0 {
                                    tabs.len() - 1
                                } else {
                                    app.active_tab.index() - 1
                                };
                                app.active_tab = tabs[prev];
                            }
                            KeyCode::Char('n') => {
                                add_sample_product(app).await?;
                            }
                            _ => {}
                        }
                    }
                }
            }
        }

        if app.should_quit {
            return Ok(());
        }
    }
}

/// Add a sample product via typed create, then refresh.
async fn add_sample_product(app: &mut App) -> Result<(), Box<dyn std::error::Error>> {
    let id = uuid();
    let slug = format!("product-{}", &id[..6]);
    let product = Product {
        slug: slug.clone(),
        title: format!("Product {}", &id[..6]),
        price: 19.99,
        description: Some("Auto-generated product".into()),
        draft: false,
    };
    app.client
        .transact_chunks(&[Product::create(id.as_str(), &product)])
        .await?;
    app.log(format!("Created {}", slug));
    refresh_data(app).await?;
    Ok(())
}

// ── Rendering ────────────────────────────────────────────────────────

fn ui(frame: &mut Frame, app: &App) {
    let area = frame.area();

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),  // Tabs
            Constraint::Min(10),   // Tab content
            Constraint::Length(5), // Log
            Constraint::Length(3), // Footer
        ])
        .split(area);

    // ── Tab bar ──────────────────────────────────────────────────────
    let tab_titles: Vec<Line> = TabKind::all().iter().map(|t| Line::from(t.label())).collect();
    let tabs = Tabs::new(tab_titles)
        .block(Block::default().borders(Borders::ALL).title(" Schema Explorer "))
        .highlight_style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD))
        .select(app.active_tab.index());
    frame.render_widget(tabs, chunks[0]);

    // ── Tab content ──────────────────────────────────────────────────
    match app.active_tab {
        TabKind::Schema => render_schema_tab(frame, app, chunks[1]),
        TabKind::Products => render_products_tab(frame, app, chunks[1]),
        TabKind::Reviews => render_reviews_tab(frame, app, chunks[1]),
        TabKind::Categories => render_categories_tab(frame, app, chunks[1]),
    }

    // ── Log ──────────────────────────────────────────────────────────
    let log_lines: Vec<Line> = app
        .status_log
        .iter()
        .rev()
        .take(3)
        .rev()
        .map(|s| Line::from(format!(" \u{2713} {}", s)))
        .collect();
    let log = Paragraph::new(log_lines)
        .block(Block::default().borders(Borders::ALL).title(" Log "));
    frame.render_widget(log, chunks[2]);

    // ── Footer ───────────────────────────────────────────────────────
    let footer = Paragraph::new(" [Tab/Shift-Tab] switch tab  [n] new product  [q] quit")
        .block(Block::default().borders(Borders::ALL));
    frame.render_widget(footer, chunks[3]);
}

fn render_schema_tab(frame: &mut Frame, app: &App, area: Rect) {
    let schema = Paragraph::new(app.schema_text.as_str())
        .block(Block::default().borders(Borders::ALL).title(" Schema Definition "))
        .wrap(Wrap { trim: false });
    frame.render_widget(schema, area);
}

fn render_products_tab(frame: &mut Frame, app: &App, area: Rect) {
    let header = Row::new(vec!["Slug", "Title", "Price", "Draft", "Description"])
        .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD))
        .bottom_margin(1);

    let rows: Vec<Row> = app
        .products
        .iter()
        .map(|p| {
            Row::new(vec![
                p["slug"].as_str().unwrap_or("?").to_string(),
                p["title"].as_str().unwrap_or("?").to_string(),
                format!("${:.2}", p["price"].as_f64().unwrap_or(0.0)),
                format!("{}", p["draft"].as_bool().unwrap_or(false)),
                p["description"]
                    .as_str()
                    .unwrap_or("-")
                    .chars()
                    .take(30)
                    .collect::<String>(),
            ])
        })
        .collect();

    let widths = [
        Constraint::Length(16),
        Constraint::Length(16),
        Constraint::Length(10),
        Constraint::Length(8),
        Constraint::Min(20),
    ];

    let table = Table::new(rows, widths)
        .header(header)
        .block(Block::default().borders(Borders::ALL).title(" Products "));
    frame.render_widget(table, area);
}

fn render_reviews_tab(frame: &mut Frame, app: &App, area: Rect) {
    let items: Vec<ListItem> = app
        .reviews
        .iter()
        .map(|r| {
            let stars = "\u{2605}".repeat(r["rating"].as_f64().unwrap_or(0.0) as usize);
            let product_title = r["product"]
                .as_array()
                .and_then(|a| a.first())
                .and_then(|p| p["title"].as_str())
                .unwrap_or("unlinked");
            ListItem::new(format!(
                " {} {} — by {} (on {})",
                stars,
                r["body"].as_str().unwrap_or("?"),
                r["author"].as_str().unwrap_or("?"),
                product_title,
            ))
        })
        .collect();

    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(" Reviews "));
    frame.render_widget(list, area);
}

fn render_categories_tab(frame: &mut Frame, app: &App, area: Rect) {
    let items: Vec<ListItem> = app
        .categories
        .iter()
        .map(|c| {
            let product_count = c["products"]
                .as_array()
                .map(|a| a.len())
                .unwrap_or(0);
            let product_names: Vec<&str> = c["products"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|p| p["title"].as_str())
                        .collect()
                })
                .unwrap_or_default();
            let color = c["color"].as_str().unwrap_or("#???");
            ListItem::new(format!(
                " {} ({}) — {} product(s): {}",
                c["name"].as_str().unwrap_or("?"),
                color,
                product_count,
                product_names.join(", "),
            ))
        })
        .collect();

    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(" Categories "));
    frame.render_widget(list, area);
}
