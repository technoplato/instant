//! ┌─────────────────────────────────────────────────────────┐
//! │  INSTANT-SCHEMA                                        │
//! │  Proc-macro crate for deriving InstantDB schema types  │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   User writes:          Macro expands to:              │
//! │   ┌──────────────┐      ┌─────────────────────┐       │
//! │   │ #[derive(    │      │ impl InstantEntity   │       │
//! │   │  InstantEnt)]│─────▶│   fn entity_def()    │       │
//! │   │ struct Prod { │      │   fn to_value()      │       │
//! │   │   slug: Str, │      │   fn from_value()    │       │
//! │   │   price: f64 │      │   fn query()         │       │
//! │   │ }            │      │   fn create()        │       │
//! │   └──────────────┘      └─────────────────────┘       │
//! │                                                        │
//! │   #[derive(InstantLinks)]   instant_schema! { .. }     │
//! │   enum AppLinks { .. }      -> impl InstantSchema      │
//! │          │                            │                 │
//! │          └──── link_defs() ───────────┘                │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Proc macros must live in their own crate         │
//! │  (Rust compiler requirement). Keeps schema definition  │
//! │  declarative — users write structs, not boilerplate.   │
//! │                                                        │
//! │  ALTERNATIVES: Manual trait impls (verbose, error-     │
//! │  prone), build.rs code-gen (less ergonomic), or        │
//! │  serde-style runtime reflection (no compile-time       │
//! │  guarantees).                                          │
//! │                                                        │
//! │  TESTED BY: crates/instant-schema/tests/derive_test.rs │
//! │             inline #[cfg(test)] in schema_macro.rs     │
//! │  EDGE CASES: Option<T> optional inference, custom      │
//! │              collection names, combined attributes,    │
//! │              empty entity/link sets, serde_json::Value │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial port from JS SDK schema helpers   │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/instant-schema/src/lib.rs             │
//! └─────────────────────────────────────────────────────────┘

use proc_macro::TokenStream;

mod entity;
mod links;
mod schema_macro;

/// Derive macro for `InstantEntity`.
///
/// Generates implementations of the `InstantEntity` trait from a struct
/// definition, including `entity_def()`, `to_value()`, `from_value()`,
/// `query()`, and `create()`.
///
/// # Attributes
///
/// - `#[instant(name = "collection_name")]` — Set the InstantDB collection name
///   (defaults to lowercased struct name + "s")
///
/// # Field Attributes
///
/// - `#[instant(indexed)]` — Mark field as indexed
/// - `#[instant(unique)]` — Mark field as unique
/// - `#[instant(optional)]` — Mark field as optional (also inferred from `Option<T>`)
/// - `#[instant(indexed, unique)]` — Multiple attributes can be combined
///
/// # Type Mapping
///
/// - `String` → `attr_string()`
/// - `f64`, `f32`, `i64`, `i32`, `u64`, `u32`, `usize`, `isize` → `attr_number()`
/// - `bool` → `attr_boolean()`
/// - `Option<T>` → mapped type with `.optional()`
/// - `serde_json::Value` or `Value` → `attr_json()`
///
/// # Example
///
/// ```ignore
/// #[derive(InstantEntity)]
/// #[instant(name = "products")]
/// struct Product {
///     #[instant(indexed, unique)]
///     slug: String,
///     title: String,
///     price: f64,
///     #[instant(optional)]
///     description: Option<String>,
///     draft: bool,
/// }
/// ```
#[proc_macro_derive(InstantEntity, attributes(instant))]
pub fn derive_instant_entity(input: TokenStream) -> TokenStream {
    entity::derive(input)
}

/// Derive macro for `InstantLinks`.
///
/// Generates an implementation of the `InstantLinks` trait from an enum
/// definition, producing `link_defs()` that returns the link definitions.
///
/// # Variant Attributes
///
/// - `#[instant(forward(on = "entity", has = "many", label = "label"))]` — Forward side
/// - `#[instant(reverse(on = "entity", has = "one", label = "label"))]` — Reverse side
/// - `#[instant(on_delete = "cascade")]` — Optional cascade delete on forward side
///
/// # Example
///
/// ```ignore
/// #[derive(InstantLinks)]
/// enum AppLinks {
///     #[instant(
///         forward(on = "products", has = "many", label = "reviews"),
///         reverse(on = "reviews", has = "one", label = "product"),
///     )]
///     ProductReviews,
/// }
/// ```
#[proc_macro_derive(InstantLinks, attributes(instant))]
pub fn derive_instant_links(input: TokenStream) -> TokenStream {
    links::derive(input)
}

/// Macro to assemble entities and links into an `InstantSchema` implementation.
///
/// # Example
///
/// ```ignore
/// instant_schema! {
///     schema AppSchema {
///         entities: [Product, Review, User],
///         links: AppLinks,
///     }
/// }
/// ```
#[proc_macro]
pub fn instant_schema(input: TokenStream) -> TokenStream {
    schema_macro::expand(input)
}
