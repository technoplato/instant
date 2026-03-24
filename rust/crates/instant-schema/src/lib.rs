//! Proc-macro crate for deriving InstantDB schema types.
//!
//! Provides `#[derive(InstantEntity)]` and `#[derive(InstantLinks)]` for
//! generating [`InstantEntity`](instant_core::typed::InstantEntity) and
//! [`InstantLinks`](instant_core::typed::InstantLinks) trait implementations
//! from Rust structs/enums. Also provides the `instant_schema!` macro
//! for combining entities and links into a full schema definition.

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
