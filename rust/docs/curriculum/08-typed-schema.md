# Lesson 8: Derive Macros and Type-Safe Schemas

**Difficulty:** Advanced
**Time:** 40 minutes
**Key Rust Concepts:** Procedural macros, `syn`, `quote!`, derive macros, trait bounds, associated types

## What You'll Learn

Up to this point, every query and mutation has used raw JSON (`serde_json::Value`). That works, but it means typos in field names and wrong types show up at runtime, not compile time. In this lesson, you'll see how Rust's derive macros generate type-safe wrappers around the JSON API -- catching errors when you compile, not when your app is running in production.

This lesson covers:
1. Why typed schemas matter (JS runtime checking vs. Rust compile-time guarantees)
2. The three derive macros: `InstantEntity`, `InstantLinks`, `instant_schema!`
3. How procedural macros work (`proc-macro` crate, `syn`, `quote!`)
4. What the macros actually generate (the expanded code)
5. How to use typed queries and transactions

## 1. Why Typed Schemas?

### The Problem: Runtime Errors

Without types, mistakes hide until they hit production:

```rust
// Typo in field name -- compiles fine, fails at runtime
let q = json!({"prodcuts": {}});  // "prodcuts" instead of "products"
let data = client.query(&q).await?;
// data["prodcuts"] is empty -- silent failure

// Wrong type -- compiles fine, corrupts data
client.transact(&json!([
    ["update", "products", &id, {"price": "not-a-number"}]  // string instead of f64
])).await?;
```

### JS Approach: Runtime Type Checking

The InstantDB JS SDK uses a runtime schema definition in `instant.schema.ts`:

```typescript
// instant.schema.ts -- checked at runtime, not compile time
const schema = i.schema({
  entities: {
    products: i.entity({
      slug: i.string().unique().indexed(),
      title: i.string(),
      price: i.number(),
      description: i.string().optional(),
      draft: i.boolean(),
    }),
  },
  links: {
    productReviews: {
      forward: { on: "products", has: "many", label: "reviews" },
      reverse: { on: "reviews", has: "one", label: "product" },
    },
  },
});
```

TypeScript provides some checking at the editor level, but the actual validation happens when the schema is pushed to the server.

### Rust Approach: Compile-Time Guarantees

The Rust SDK uses derive macros that generate code at compile time:

```rust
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
```

This gives you:
- **Type-checked fields** -- `price` is `f64`, not a string. The compiler rejects `price: "oops"`.
- **Named collection** -- `Product::COLLECTION_NAME` is `"products"`. Rename once, updates everywhere.
- **Query builder** -- `Product::query().where_eq("slug", "widget-a")` instead of hand-writing JSON.
- **Serialization** -- `Product::create(id, &product)` generates the right transaction format.

If you misspell a struct field, the compiler catches it. If you pass the wrong type, the compiler catches it. If you forget a required field, the compiler catches it.

## 2. The Three Macros

The typed schema system has three macros, each in `crates/instant-schema/`:

### `#[derive(InstantEntity)]` -- Entities

Turns a Rust struct into an InstantDB entity with serialization, deserialization, and query building:

```rust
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
```

**Struct-level attributes:**
- `#[instant(name = "...")]` -- Custom collection name. Defaults to lowercased struct name + "s" (e.g., `Product` becomes `"products"`).

**Field-level attributes:**
- `#[instant(indexed)]` -- Create a database index for fast lookups.
- `#[instant(unique)]` -- Enforce uniqueness across all entities.
- `#[instant(optional)]` -- Field can be null. Also auto-inferred from `Option<T>`.
- Attributes can be combined: `#[instant(indexed, unique)]`.

**Type mapping:**

| Rust Type | InstantDB Type | Macro Function |
|-----------|---------------|----------------|
| `String` | `string` | `attr_string()` |
| `f64`, `f32`, `i64`, `i32`, `u64`, `u32` | `number` | `attr_number()` |
| `bool` | `boolean` | `attr_boolean()` |
| `serde_json::Value` | `json` | `attr_json()` |
| `Option<T>` | mapped type + `.optional()` | auto-detected |

### `#[derive(InstantLinks)]` -- Relationships

Turns a Rust enum into a set of link definitions between entities:

```rust
#[derive(InstantLinks)]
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
```

Each variant describes a bidirectional link:
- **`forward`**: The "owning" side. `on` is the entity, `has` is the cardinality, `label` is the field name.
- **`reverse`**: The "inverse" side.
- When both sides have `has = "many"`, it is a many-to-many relationship.
- Optional: `#[instant(on_delete = "cascade")]` for cascade deletes.

Variants must be unit variants (no fields) -- each variant is just a declaration, not a value.

### `instant_schema!` -- Assembly

Combines entities and links into a single schema type:

```rust
instant_schema! {
    schema AppSchema {
        entities: [Product, Review, Category],
        links: AppLinks,
    }
}
```

This generates a `pub struct AppSchema;` with an `InstantSchema` trait implementation. The `links` field is optional if you have no relationships.

## 3. JS vs Rust: Side by Side

### Defining a Schema

**JS:**
```typescript
const schema = i.schema({
  entities: {
    products: i.entity({
      slug: i.string().unique().indexed(),
      title: i.string(),
      price: i.number(),
    }),
    reviews: i.entity({
      body: i.string(),
      rating: i.number(),
    }),
  },
  links: {
    productReviews: {
      forward: { on: "products", has: "many", label: "reviews" },
      reverse: { on: "reviews", has: "one", label: "product" },
    },
  },
});
```

**Rust:**
```rust
#[derive(InstantEntity)]
#[instant(name = "products")]
struct Product {
    #[instant(indexed, unique)]
    slug: String,
    title: String,
    price: f64,
}

#[derive(InstantEntity)]
#[instant(name = "reviews")]
struct Review {
    body: String,
    rating: f64,
}

#[derive(InstantLinks)]
enum AppLinks {
    #[instant(
        forward(on = "products", has = "many", label = "reviews"),
        reverse(on = "reviews", has = "one", label = "product"),
    )]
    ProductReviews,
}

instant_schema! {
    schema AppSchema {
        entities: [Product, Review],
        links: AppLinks,
    }
}
```

### Creating Data

**JS:**
```typescript
db.transact(tx.products[id].update({ slug: "widget", title: "Widget", price: 9.99 }));
```

**Rust:**
```rust
let product = Product { slug: "widget".into(), title: "Widget".into(), price: 9.99 };
let chunk = Product::create("product-1", &product);
client.transact_chunks(&[chunk]).await?;
```

### Querying Data

**JS:**
```typescript
const { data } = db.useQuery({ products: { $: { where: { slug: "widget" } } } });
```

**Rust:**
```rust
let q: serde_json::Value = Product::query()
    .where_eq("slug", "widget")
    .build()
    .into();
let data = client.query(&q).await?;
```

## 4. How Procedural Macros Work

**New Rust concept: Procedural macros.**

Rust has two kinds of macros:
- **Declarative macros** (`macro_rules!`) -- Pattern matching on syntax. Like a fancy find-and-replace.
- **Procedural macros** -- Actual Rust programs that run at compile time. They receive a token stream (the source code) as input and produce a new token stream (generated code) as output.

Derive macros are a specific kind of procedural macro. When you write `#[derive(InstantEntity)]`, the compiler:

1. Parses your struct into a token stream
2. Passes it to the `derive_instant_entity` function
3. Gets back a new token stream containing the trait implementation
4. Adds the generated code to your crate

### The proc-macro Crate Requirement

Procedural macros **must** live in their own crate with `proc-macro = true` in `Cargo.toml`:

```toml
[lib]
proc-macro = true
```

This is a compiler requirement. The macro crate gets compiled and loaded as a compiler plugin -- it cannot be mixed with regular library code. That is why `instant-schema` is a separate crate from `instant-core`.

### The Two Key Libraries: `syn` and `quote`

**`syn`** -- Parses Rust source code into a structured AST (abstract syntax tree). When your macro receives `struct Product { slug: String, ... }`, `syn` turns that token stream into a `DeriveInput` struct with fields, attributes, and types you can inspect.

**`quote`** -- Generates Rust source code from templates. The `quote!` macro lets you write Rust code with interpolated variables:

```rust
use quote::quote;

let name = /* some identifier */;
let output = quote! {
    impl MyTrait for #name {
        fn hello() -> &'static str { "world" }
    }
};
```

The `#name` syntax interpolates the variable. `#(#items)*` repeats for each element in a collection.

## 5. Walking Through the Macro Expansion

### Step 1: Parse the Input

Open `crates/instant-schema/src/entity.rs`. The `derive` function starts by parsing the struct:

```rust
pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;                    // e.g., "Product"
    let collection_name = parse_collection_name(&input);  // e.g., "products"

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            _ => panic!("InstantEntity only supports structs with named fields"),
        },
        _ => panic!("InstantEntity can only be derived for structs"),
    };
```

`parse_macro_input!` is from `syn`. It converts the raw `TokenStream` into a `DeriveInput`, which has:
- `ident` -- the struct name
- `data` -- the struct body (fields, types)
- `attrs` -- the `#[instant(...)]` attributes

### Step 2: Process Each Field

For each field, the macro reads the type and attributes, then generates an attribute definition:

```rust
let attr_inserts: Vec<_> = fields
    .iter()
    .map(|f| {
        let field_name = f.ident.as_ref().unwrap().to_string();
        let (ty, is_option) = unwrap_option_type(&f.ty);
        let attr_fn = type_to_attr_fn(&ty);
        let (indexed, unique, explicit_optional) = parse_field_attrs(f);
        let optional = is_option || explicit_optional;

        let mut chain = quote! { instant_core::schema::#attr_fn() };
        if unique {
            chain = quote! { #chain.unique() };
        }
        if indexed {
            chain = quote! { #chain.indexed() };
        }
        if optional {
            chain = quote! { #chain.optional() };
        }

        quote! {
            attrs.insert(#field_name.to_string(), #chain);
        }
    })
    .collect();
```

For a field like `#[instant(indexed, unique)] slug: String`, this generates:

```rust
attrs.insert("slug".to_string(), instant_core::schema::attr_string().unique().indexed());
```

### Step 3: Generate the Trait Impl

The macro assembles all the pieces using `quote!`:

```rust
let expanded = quote! {
    impl instant_core::typed::InstantEntity for #name {
        const COLLECTION_NAME: &'static str = #collection_name;

        fn entity_def() -> instant_core::schema::EntityDef {
            let mut attrs = std::collections::HashMap::new();
            #(#attr_inserts)*
            instant_core::schema::EntityDef { attrs }
        }

        fn to_value(&self) -> instant_core::value::Value {
            use instant_core::value::Value;
            use instant_core::typed::ToInstantValue;
            let mut map = std::collections::BTreeMap::new();
            #(#to_value_inserts)*
            Value::Object(map)
        }

        fn from_value(v: &instant_core::value::Value) -> Result<Self, String> {
            let obj = v.as_object().ok_or("expected object")?;
            Ok(Self {
                #(#from_value_fields,)*
            })
        }
    }
};
```

The `#(#attr_inserts)*` syntax repeats the contents for each element -- like `.map().join()` in JS but at the code-generation level.

### What the Expanded Code Looks Like

When you write:

```rust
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
```

The macro generates (approximately):

```rust
impl instant_core::typed::InstantEntity for Product {
    const COLLECTION_NAME: &'static str = "products";

    fn entity_def() -> instant_core::schema::EntityDef {
        let mut attrs = std::collections::HashMap::new();
        attrs.insert("slug".to_string(), instant_core::schema::attr_string().unique().indexed());
        attrs.insert("title".to_string(), instant_core::schema::attr_string());
        attrs.insert("price".to_string(), instant_core::schema::attr_number());
        attrs.insert("description".to_string(), instant_core::schema::attr_string().optional());
        attrs.insert("draft".to_string(), instant_core::schema::attr_boolean());
        instant_core::schema::EntityDef { attrs }
    }

    fn to_value(&self) -> instant_core::value::Value {
        use instant_core::value::Value;
        use instant_core::typed::ToInstantValue;
        let mut map = std::collections::BTreeMap::new();
        map.insert("slug".to_string(), self.slug.to_instant_value());
        map.insert("title".to_string(), self.title.to_instant_value());
        map.insert("price".to_string(), self.price.to_instant_value());
        match &self.description {
            Some(v) => { map.insert("description".to_string(), v.to_instant_value()); }
            None => {}
        }
        map.insert("draft".to_string(), self.draft.to_instant_value());
        Value::Object(map)
    }

    fn from_value(v: &instant_core::value::Value) -> Result<Self, String> {
        let obj = v.as_object().ok_or("expected object")?;
        Ok(Self {
            slug: obj.get("slug").map(|v| v.as_str().unwrap_or("").to_string())
                .ok_or_else(|| format!("missing field: {}", "slug"))?,
            title: obj.get("title").map(|v| v.as_str().unwrap_or("").to_string())
                .ok_or_else(|| format!("missing field: {}", "title"))?,
            price: obj.get("price").map(|v| v.as_f64().unwrap_or(0.0))
                .ok_or_else(|| format!("missing field: {}", "price"))?,
            description: obj.get("description").and_then(|v| {
                if v.is_null() { None } else { Some(v.as_str().unwrap_or("").to_string()) }
            }),
            draft: obj.get("draft").map(|v| v.as_bool().unwrap_or(false))
                .ok_or_else(|| format!("missing field: {}", "draft"))?,
        })
    }
}

// Bonus: find_by methods for unique fields
impl Product {
    pub fn find_by_slug(value: impl Into<instant_core::value::Value>) -> EntityQueryBuilder<Self> {
        Self::query().where_eq("slug", value)
    }
}
```

Notice how `Option<String>` fields are handled specially:
- In `to_value`, `None` is skipped entirely (not serialized as null).
- In `from_value`, missing keys produce `None` instead of an error.
- In `entity_def`, the attribute gets `.optional()`.

The macro also generates `find_by_slug` because `slug` has `#[instant(unique)]`. This is a convenience method that creates a pre-filtered query.

## 6. The Trait Definitions

Open `crates/instant-core/src/typed.rs`. Three traits define the typed interface:

### `InstantEntity`

```rust
pub trait InstantEntity: Sized {
    const COLLECTION_NAME: &'static str;
    fn entity_def() -> EntityDef;
    fn to_value(&self) -> Value;
    fn from_value(v: &Value) -> Result<Self, String>;

    fn query() -> EntityQueryBuilder<Self> {
        EntityQueryBuilder::new()
    }

    fn create(id: impl Into<Value>, entity: &Self) -> TransactionChunk {
        crate::instatx::tx(Self::COLLECTION_NAME, id).create(entity.to_value())
    }
}
```

**New Rust concept: Associated constants.** `const COLLECTION_NAME: &'static str` is a constant defined on the trait. Each implementation provides its own value. This is like a static property in TypeScript -- it belongs to the type, not an instance.

**New Rust concept: Default trait methods.** `query()` and `create()` have implementations in the trait itself. Types that implement `InstantEntity` get these methods for free. They can override them if needed, but the default works for all generated implementations.

### `InstantLinks`

```rust
pub trait InstantLinks {
    fn link_defs() -> Vec<(String, LinkDef)>;
}
```

Returns a list of named link definitions. Each `LinkDef` has a `forward` and `reverse` `LinkSide`:

```rust
pub struct LinkDef {
    pub forward: LinkSide,
    pub reverse: LinkSide,
}

pub struct LinkSide {
    pub on: String,      // entity name ("products")
    pub has: String,     // cardinality ("one" or "many")
    pub label: String,   // field name ("reviews")
    pub on_delete: Option<String>,  // optional cascade
}
```

### `InstantSchema`

```rust
pub trait InstantSchema {
    fn schema_def() -> InstantSchemaDef;
}
```

Combines all entities and links into one `InstantSchemaDef` that can be deployed to InstantDB.

## 7. The EntityQueryBuilder

The query builder provides a type-safe way to construct InstaQL queries:

```rust
pub struct EntityQueryBuilder<E: InstantEntity> {
    wheres: Vec<(String, WhereClause)>,
    order_key: Option<String>,
    order_dir: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
    _marker: std::marker::PhantomData<E>,
}
```

**New Rust concept: `PhantomData`.** The builder is generic over `E: InstantEntity`, but it doesn't actually store an `E` value. `PhantomData<E>` tells the compiler "this type is logically associated with `E`" without taking up any memory. This lets the builder use `E::COLLECTION_NAME` in the `build()` method.

Usage:

```rust
// All products
let q = Product::query().build();
// -> { "products": {} }

// Filtered + ordered + paginated
let q = Product::query()
    .where_eq("draft", false)
    .where_gt("price", 10.0_f64)
    .order("price", "desc")
    .limit(10)
    .offset(20)
    .build();
// -> { "products": { "$": { "where": { "draft": false, "price": { "$gt": 10.0 } },
//                            "order": { "price": "desc" }, "limit": 10, "offset": 20 } } }

// Find by unique field (generated by the macro)
let q = Product::find_by_slug("widget-pro").build();
// -> { "products": { "$": { "where": { "slug": "widget-pro" } } } }
```

The builder methods use a **fluent interface** (each returns `self`), which is the same pattern as JS method chaining:

```rust
pub fn where_eq(mut self, field: &str, value: impl Into<Value>) -> Self {
    self.wheres.push((field.to_string(), WhereClause::Eq(value.into())));
    self
}
```

**New Rust concept: `impl Into<Value>`.** This accepts any type that can convert into a `Value` -- strings, numbers, booleans. You don't need to manually wrap values.

## 8. The ToInstantValue Conversion Trait

The derive macro's `to_value()` calls `.to_instant_value()` on each field. This trait handles the conversion:

```rust
pub trait ToInstantValue {
    fn to_instant_value(&self) -> Value;
}

impl ToInstantValue for String {
    fn to_instant_value(&self) -> Value {
        Value::String(self.clone())
    }
}

impl ToInstantValue for f64 {
    fn to_instant_value(&self) -> Value {
        Value::Float(OrderedFloat(*self))
    }
}

impl ToInstantValue for bool {
    fn to_instant_value(&self) -> Value {
        Value::Bool(*self)
    }
}
```

Each Rust primitive type has its own implementation. If you have a custom type, you can implement `ToInstantValue` for it to make it work with the derive macro.

## 9. The Links Macro in Detail

Open `crates/instant-schema/src/links.rs`. The links derive macro parses enum variants with `#[instant(forward(...), reverse(...))]` attributes:

```rust
pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;

    let variants = match &input.data {
        Data::Enum(data) => &data.variants,
        _ => panic!("InstantLinks can only be derived for enums"),
    };
```

For each variant, it extracts the forward and reverse sides:

```rust
let link_entries: Vec<_> = variants
    .iter()
    .map(|variant| {
        // Must be a unit variant (no fields)
        match &variant.fields {
            Fields::Unit => {}
            _ => panic!("InstantLinks variants must be unit variants"),
        }

        let variant_name = variant.ident.to_string();
        let (fwd, rev, on_delete) = parse_link_attrs(variant);

        quote! {
            (
                #variant_name.to_string(),
                instant_core::schema::LinkDef {
                    forward: instant_core::schema::LinkSide {
                        on: #fwd_on.to_string(),
                        has: #fwd_has.to_string(),
                        label: #fwd_label.to_string(),
                        on_delete: #fwd_on_delete,
                    },
                    reverse: instant_core::schema::LinkSide { ... },
                },
            )
        }
    })
    .collect();
```

The attribute parsing uses `syn`'s `parse_nested_meta` API to walk through the nested parenthesized groups like `forward(on = "products", has = "many", label = "reviews")`.

## 10. The Schema Assembly Macro

Open `crates/instant-schema/src/schema_macro.rs`. The `instant_schema!` macro is a function-like proc macro (not a derive). It defines a custom syntax parser:

```rust
struct SchemaInput {
    name: Ident,
    entities: Vec<Type>,
    links: Option<Type>,
}
```

The `Parse` trait implementation reads the `schema Name { entities: [...], links: Type }` syntax. Then the expansion generates:

```rust
let expanded = quote! {
    pub struct #name;

    impl instant_core::typed::InstantSchema for #name {
        fn schema_def() -> instant_core::schema::InstantSchemaDef {
            let mut entities = std::collections::HashMap::new();
            #(#entity_inserts)*   // calls entity_def() for each entity type

            let mut links = std::collections::HashMap::new();
            #links_insert         // calls link_defs() on the links type

            instant_core::schema::InstantSchemaDef { entities, links }
        }
    }
};
```

**New Rust concept: Derive macros vs. function-like macros.** `#[derive(InstantEntity)]` is a derive macro -- it is attached to a type definition. `instant_schema!` is a function-like macro -- it creates its own syntax. The difference is in how you invoke them, not in their power. Both receive and return token streams.

## 11. Deploying a Schema

Once you have a schema type, deploy it to InstantDB:

```rust
// 1. Get the schema definition
let schema_def = AppSchema::schema_def();

// 2. Convert to the JSON format InstantDB expects
let push_value = AdminClient::schema_def_to_push_value(&schema_def);

// 3. Deploy to the server
client.deploy_schema(&push_value).await?;

// 4. Verify by pulling it back
let pulled = client.pull_schema().await?;
```

This is idempotent -- safe to run on every startup. The server applies any differences.

## 12. Try It

```bash
# Non-interactive typed schema example
cargo run --example typed_schema

# Interactive TUI with schema explorer
cargo run --example tui_typed_schema
```

The TUI typed schema example has four tabs: Schema (showing the deployed schema definition), Products, Reviews, and Categories. Press `n` to create a new product using the typed `Product::create()` API. Press Tab to switch between views.

## 13. Viewing the Tests

The derive macros are tested in `crates/instant-schema/tests/derive_test.rs`. The tests verify:

```rust
#[test]
fn entity_collection_name() {
    assert_eq!(Product::COLLECTION_NAME, "products");
    assert_eq!(Review::COLLECTION_NAME, "reviews");
}

#[test]
fn entity_collection_name_default() {
    assert_eq!(User::COLLECTION_NAME, "users");  // no #[instant(name = "...")]
}

#[test]
fn entity_def_attrs() {
    let def = Product::entity_def();
    assert_eq!(def.attrs.len(), 5);
    assert!(def.attrs.get("slug").unwrap().unique);
    assert!(def.attrs.get("slug").unwrap().indexed);
    assert!(!def.attrs.get("description").unwrap().required);  // Option<T> -> optional
}

#[test]
fn find_by_unique_field() {
    // Macro generates find_by_slug because slug has #[instant(unique)]
    let q = Product::find_by_slug("widget-a").build();
    let wh = q.get("products").unwrap().get("$").unwrap().get("where").unwrap();
    assert_eq!(wh.get("slug").and_then(|v| v.as_str()), Some("widget-a"));
}

#[test]
fn schema_assembly() {
    let schema = TestSchema::schema_def();
    assert_eq!(schema.entities.len(), 3);
    assert!(schema.entities.contains_key("products"));
    assert_eq!(schema.links.len(), 1);
    assert!(schema.links.contains_key("ProductReviews"));
}
```

Run them with:

```bash
cargo test -p instant-schema
```

## Exercises

### Exercise 1: Add a New Entity

Add a `User` entity to the typed schema example (`examples/typed_schema/src/main.rs`):

```rust
#[derive(InstantEntity)]
struct User {
    #[instant(unique)]
    email: String,
    name: String,
    age: i32,
}
```

1. Add it to the `instant_schema!` macro's entity list.
2. Add a link from users to reviews (`has = "many"` reviews, review `has = "one"` author).
3. Create a few users and link them to existing reviews.
4. Query users with their nested reviews.

**Hints:**
- Add a new variant to `AppLinks` with `forward(on = "users", has = "many", label = "reviews")` and `reverse(on = "reviews", has = "one", label = "author")`.
- Use `User::create(id, &user)` for typed creates.
- The `find_by_email` method will be auto-generated because `email` has `#[instant(unique)]`.

### Exercise 2: Write a Custom ToInstantValue

Create a custom type that implements `ToInstantValue`:

```rust
struct Money {
    amount: f64,
    currency: String,
}
```

Implement `ToInstantValue` for it so it serializes to a JSON object `{ "amount": 29.99, "currency": "USD" }`. Then use it as a field in an entity struct and verify that `to_value()` and `from_value()` round-trip correctly.

**Hints:**
- `ToInstantValue` returns a `Value`, and `Value::Object(BTreeMap)` can hold nested objects.
- You'll need to also update the `type_to_attr_fn` and `type_to_extractor` functions in `entity.rs` if you want the derive macro to handle `Money` fields automatically. Or, just implement the `InstantEntity` trait manually for entities that contain `Money`.

### Exercise 3: Explore Macro Expansion

Use `cargo expand` to see the actual code generated by the derive macros. Install it first:

```bash
cargo install cargo-expand
```

Then run:

```bash
cargo expand -p instant-schema --test derive_test
```

This shows the full expanded code. Find the `InstantEntity` implementation for `Product` and compare it to the manually-written implementation in `crates/instant-core/src/typed.rs` (in the `#[cfg(test)]` block). Answer these questions:

1. What does the macro-generated code do differently for `Option<String>` fields vs. required fields?
2. How does the `find_by_slug` method know which field to filter on?
3. What happens if you remove the `#[instant(name = "products")]` attribute -- what collection name does the struct get?

**Hints:**
- Look at the `to_value` method for how `None` values are handled.
- The `find_by_*` methods are only generated for fields with `#[instant(unique)]`.
- Without the `name` attribute, `parse_collection_name` falls back to `struct_name.to_lowercase() + "s"`.

---

**Previous lesson:** [Lesson 7: Rooms & Presence](07-rooms.md) -- streams, presence, and real-time topics.
