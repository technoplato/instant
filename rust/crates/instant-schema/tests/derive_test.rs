//! ┌─────────────────────────────────────────────────────┐
//! │  SCHEMA DERIVE TESTS                                │
//! │  Tests for #[derive(InstantEntity)] and friends     │
//! ├─────────────────────────────────────────────────────┤
//! │                                                     │
//! │  #[derive(InstantEntity)]                           │
//! │       ↓                                             │
//! │  impl InstantEntity for MyType { ... }              │
//! │       ↓                                             │
//! │  Type-safe queries and transactions                 │
//! │                                                     │
//! ├─────────────────────────────────────────────────────┤
//! │  WHY: Derive macros are tested as integration tests │
//! │  because they generate code that must compile and   │
//! │  produce correct trait implementations.             │
//! │                                                     │
//! │  TESTED BY: self (12 tests)                         │
//! │  EDGE CASES: empty entities, custom field types,    │
//! │  links between entities, schema validation          │
//! │                                                     │
//! │  CHANGELOG:                                         │
//! │  • v0.1.0 — Initial port from JS SDK               │
//! │                                                     │
//! │  HISTORY: git log --oneline --follow --             │
//! │    crates/instant-schema/tests/derive_test.rs       │
//! └─────────────────────────────────────────────────────┘

use instant_core::typed::{InstantEntity, InstantLinks, InstantSchema};
use instant_core::value::Value;
use instant_schema::{InstantEntity, InstantLinks, instant_schema};

// ---------------------------------------------------------------------------
// Test entities
// ---------------------------------------------------------------------------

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
    rating: i64,
}

#[derive(InstantEntity)]
struct User {
    name: String,
    age: i32,
}

// ---------------------------------------------------------------------------
// Test links
// ---------------------------------------------------------------------------

#[derive(InstantLinks)]
enum AppLinks {
    #[instant(
        forward(on = "products", has = "many", label = "reviews"),
        reverse(on = "reviews", has = "one", label = "product"),
    )]
    ProductReviews,
}

// ---------------------------------------------------------------------------
// Test schema assembly
// ---------------------------------------------------------------------------

instant_schema! {
    schema TestSchema {
        entities: [Product, Review, User],
        links: AppLinks,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn entity_collection_name() {
    assert_eq!(Product::COLLECTION_NAME, "products");
    assert_eq!(Review::COLLECTION_NAME, "reviews");
}

#[test]
fn entity_collection_name_default() {
    // User has no #[instant(name = "...")] so defaults to "users"
    assert_eq!(User::COLLECTION_NAME, "users");
}

#[test]
fn entity_def_attrs() {
    let def = Product::entity_def();
    assert_eq!(def.attrs.len(), 5);

    let slug = def.attrs.get("slug").unwrap();
    assert!(slug.unique);
    assert!(slug.indexed);
    assert_eq!(slug.value_type, "string");

    let price = def.attrs.get("price").unwrap();
    assert_eq!(price.value_type, "number");
    assert!(!price.unique);

    let desc = def.attrs.get("description").unwrap();
    assert!(!desc.required); // Option<T> → optional

    let draft = def.attrs.get("draft").unwrap();
    assert_eq!(draft.value_type, "boolean");
}

#[test]
fn to_value_and_from_value() {
    let p = Product {
        slug: "widget-a".into(),
        title: "Widget A".into(),
        price: 9.99,
        description: Some("A nice widget".into()),
        draft: false,
    };

    let v = p.to_value();
    assert_eq!(v.get("slug").and_then(|v| v.as_str()), Some("widget-a"));
    assert_eq!(v.get("title").and_then(|v| v.as_str()), Some("Widget A"));
    assert!((v.get("price").and_then(|v| v.as_f64()).unwrap() - 9.99).abs() < f64::EPSILON);
    assert_eq!(v.get("draft").and_then(|v| v.as_bool()), Some(false));

    let p2 = Product::from_value(&v).unwrap();
    assert_eq!(p2.slug, "widget-a");
    assert_eq!(p2.title, "Widget A");
    assert_eq!(p2.description.as_deref(), Some("A nice widget"));
    assert!(!p2.draft);
}

#[test]
fn to_value_with_none_optional() {
    let p = Product {
        slug: "w".into(),
        title: "W".into(),
        price: 0.0,
        description: None,
        draft: true,
    };
    let v = p.to_value();
    // None fields are omitted
    assert!(v.get("description").is_none());
}

#[test]
fn from_value_missing_optional() {
    use std::collections::BTreeMap;
    let mut map = BTreeMap::new();
    map.insert("slug".to_string(), Value::from("s"));
    map.insert("title".to_string(), Value::from("T"));
    map.insert("price".to_string(), Value::Float(instant_core::value::OrderedFloat(1.0)));
    map.insert("draft".to_string(), Value::Bool(false));
    let v = Value::Object(map);

    let p = Product::from_value(&v).unwrap();
    assert!(p.description.is_none());
}

#[test]
fn query_builder_from_entity() {
    let q = Product::query()
        .filter(Product::FIELDS.slug.eq("widget-a"))
        .limit(1)
        .build();

    let products = q.get("products").unwrap();
    let dollar = products.get("$").unwrap();
    let wh = dollar.get("where").unwrap();
    assert_eq!(wh.get("slug").and_then(|v| v.as_str()), Some("widget-a"));
}

#[test]
fn find_by_unique_field() {
    // Product has #[instant(unique)] on slug, so find_by_slug should exist
    let q = Product::find_by_slug("widget-a").build();
    let products = q.get("products").unwrap();
    let dollar = products.get("$").unwrap();
    let wh = dollar.get("where").unwrap();
    assert_eq!(wh.get("slug").and_then(|v| v.as_str()), Some("widget-a"));
}

#[test]
fn typed_fields_from_derive_macro() {
    use instant_core::typed::OrderDir;

    let q = Product::query()
        .filter(Product::FIELDS.price.gt(5.0))
        .order(Product::FIELDS.price, OrderDir::Asc)
        .limit(10)
        .build();

    let dollar = q.get("products").unwrap().get("$").unwrap();
    let wh = dollar.get("where").unwrap();
    assert!(wh.get("price").unwrap().get("$gt").is_some());
    assert_eq!(dollar.get("order").unwrap().get("price").and_then(|v| v.as_str()), Some("asc"));
}

#[test]
fn typed_fields_string_eq() {
    let q = Product::query()
        .filter(Product::FIELDS.slug.eq("widget-b"))
        .build();

    let wh = q.get("products").unwrap().get("$").unwrap().get("where").unwrap();
    assert_eq!(wh.get("slug").and_then(|v| v.as_str()), Some("widget-b"));
}

#[test]
fn typed_fields_boolean_eq() {
    let q = Product::query()
        .filter(Product::FIELDS.draft.eq(true))
        .build();

    let wh = q.get("products").unwrap().get("$").unwrap().get("where").unwrap();
    assert_eq!(wh.get("draft").and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn create_transaction() {
    let p = Product {
        slug: "w".into(),
        title: "W".into(),
        price: 5.0,
        description: None,
        draft: false,
    };
    let chunk = Product::create("product-1", &p);
    assert_eq!(chunk.etype, "products");
    assert_eq!(chunk.ops.len(), 1);
    assert_eq!(chunk.ops[0][0], Value::from("create"));
}

#[test]
fn link_defs() {
    let links = AppLinks::link_defs();
    assert_eq!(links.len(), 1);
    let (name, link) = &links[0];
    assert_eq!(name, "ProductReviews");
    assert_eq!(link.forward.on, "products");
    assert_eq!(link.forward.has, "many");
    assert_eq!(link.forward.label, "reviews");
    assert_eq!(link.reverse.on, "reviews");
    assert_eq!(link.reverse.has, "one");
    assert_eq!(link.reverse.label, "product");
}

#[test]
fn schema_assembly() {
    let schema = TestSchema::schema_def();
    assert_eq!(schema.entities.len(), 3);
    assert!(schema.entities.contains_key("products"));
    assert!(schema.entities.contains_key("reviews"));
    assert!(schema.entities.contains_key("users"));
    assert_eq!(schema.links.len(), 1);
    assert!(schema.links.contains_key("ProductReviews"));
}

#[test]
fn integer_field_roundtrip() {
    let r = Review {
        body: "Great product!".into(),
        rating: 5,
    };
    let v = r.to_value();
    assert_eq!(v.get("rating").and_then(|v| v.as_i64()), Some(5));

    let r2 = Review::from_value(&v).unwrap();
    assert_eq!(r2.rating, 5);
    assert_eq!(r2.body, "Great product!");
}

// ---------------------------------------------------------------------------
// Whole numbers: a stored value an integer field cannot hold is an error
// ---------------------------------------------------------------------------

#[derive(InstantEntity, Debug, PartialEq)]
#[instant(name = "counters")]
struct Counter {
    seq: i64,
    small: i32,
    count: u32,
    total: u64,
    index: usize,
    offset: isize,
    #[instant(optional)]
    maybe: Option<i64>,
    ratio: f64,
}

fn counter_row() -> serde_json::Value {
    serde_json::json!({
        "seq": 7, "small": -3, "count": 4, "total": 5, "index": 6, "offset": -6, "ratio": 0.5
    })
}

fn counter_with(field: &str, value: serde_json::Value) -> Result<Counter, String> {
    let mut row = counter_row();
    row[field] = value;
    Counter::from_value(&Value::from(row))
}

#[test]
fn an_entity_names_its_integer_fields() {
    assert_eq!(
        Counter::integer_fields(),
        ["seq", "small", "count", "total", "index", "offset", "maybe"]
    );
    assert!(Product::integer_fields().is_empty());
    assert_eq!(Review::integer_fields(), ["rating"]);
}

#[test]
fn whole_numbers_read_into_integer_fields() {
    let counter = Counter::from_value(&Value::from(counter_row())).expect("a counter");
    assert_eq!(
        counter,
        Counter { seq: 7, small: -3, count: 4, total: 5, index: 6, offset: -6, maybe: None, ratio: 0.5 }
    );
    // A whole number written as a float is the same number.
    assert_eq!(counter_with("seq", serde_json::json!(9.0)).map(|c| c.seq), Ok(9));
    assert_eq!(counter_with("maybe", serde_json::json!(11)).map(|c| c.maybe), Ok(Some(11)));
    assert_eq!(counter_with("maybe", serde_json::json!(null)).map(|c| c.maybe), Ok(None));
    // And it writes back as it was read.
    let again = Counter::from_value(&counter.to_value()).expect("round trip");
    assert_eq!(again, counter);
}

#[test]
fn a_fraction_in_an_integer_field_is_an_error_that_names_the_field() {
    for field in ["seq", "small", "count", "total", "index", "offset", "maybe"] {
        let refused = counter_with(field, serde_json::json!(3.5)).expect_err("3.5 is not a whole number");
        assert!(refused.contains(field) && refused.contains("3.5"), "{field}: {refused}");
    }
    // A float field takes it.
    assert_eq!(counter_with("ratio", serde_json::json!(3.5)).map(|c| c.ratio), Ok(3.5));
}

#[test]
fn a_number_out_of_an_integer_fields_range_is_an_error_not_a_wrapped_number() {
    for (field, value) in [
        ("small", serde_json::json!(4_294_967_296_i64)),
        ("count", serde_json::json!(-1)),
        ("total", serde_json::json!(-1)),
        ("index", serde_json::json!(-1)),
    ] {
        let refused = counter_with(field, value).expect_err("out of range");
        assert!(refused.contains(field), "{field}: {refused}");
    }
}

#[test]
fn a_stored_row_with_a_fraction_fails_the_typed_check() {
    use instant_core::typed_rows::check_row;
    let mut row = counter_row();
    row["seq"] = serde_json::json!(3.5);
    let problems = check_row::<Counter>(&Value::from(row));
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        (problems[0].field.as_str(), problems[0].expected.as_str(), problems[0].found),
        ("seq", "integer", "fraction")
    );
    assert!(check_row::<Counter>(&Value::from(counter_row())).is_empty());
}
