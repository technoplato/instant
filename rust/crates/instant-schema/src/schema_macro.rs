//! ┌─────────────────────────────────────────────────────────┐
//! │  SCHEMA_MACRO                                          │
//! │  Implementation of the instant_schema! proc macro      │
//! ├─────────────────────────────────────────────────────────┤
//! │                                                        │
//! │   instant_schema! {              pub struct AppSchema;  │
//! │     schema AppSchema {           impl InstantSchema {   │
//! │       entities: [Prod, Rev],  =>   fn schema_def() {   │
//! │       links: AppLinks,               entities + links  │
//! │     }                              -> InstantSchemaDef │
//! │   }                              }                     │
//! │                                                        │
//! │   Parse phase:                                         │
//! │   ┌────────────┐  syn   ┌──────────────┐              │
//! │   │ TokenStream│───────▶│ SchemaInput  │              │
//! │   └────────────┘        │  .name       │              │
//! │                         │  .entities[] │              │
//! │   Expand phase:         │  .links?     │              │
//! │   ┌──────────────┐      └──────┬───────┘              │
//! │   │ quote! { .. }│◄────────────┘                      │
//! │   └──────┬───────┘                                    │
//! │          ▼                                            │
//! │   TokenStream (output)                                │
//! │                                                        │
//! ├─────────────────────────────────────────────────────────┤
//! │  WHY: Combines per-entity and per-link derive output   │
//! │  into a single schema type the admin client can push.  │
//! │  Separate from entity/links derives for clarity.       │
//! │                                                        │
//! │  ALTERNATIVES: A single mega-derive that does          │
//! │  entities + links + schema (too complex), or runtime   │
//! │  registration (loses compile-time safety).             │
//! │                                                        │
//! │  TESTED BY: crates/instant-schema/tests/derive_test.rs │
//! │  EDGE CASES: Missing links field (optional), trailing  │
//! │              commas, empty entity list, unknown fields  │
//! │                                                        │
//! │  CHANGELOG:                                            │
//! │  • v0.1.0 — Initial port from JS SDK schema helpers   │
//! │                                                        │
//! │  HISTORY: git log --oneline --follow --                │
//! │           crates/instant-schema/src/schema_macro.rs    │
//! └─────────────────────────────────────────────────────────┘

use proc_macro::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{braced, Ident, Token, Type};

/// Parses:
/// ```ignore
/// instant_schema! {
///     schema AppSchema {
///         entities: [Product, Review, User],
///         links: AppLinks,
///     }
/// }
/// ```
struct SchemaInput {
    name: Ident,
    entities: Vec<Type>,
    links: Option<Type>,
}

impl Parse for SchemaInput {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        // Parse "schema"
        let kw: Ident = input.parse()?;
        if kw != "schema" {
            return Err(syn::Error::new(kw.span(), "expected `schema`"));
        }

        let name: Ident = input.parse()?;

        let content;
        braced!(content in input);

        let mut entities = Vec::new();
        let mut links: Option<Type> = None;

        while !content.is_empty() {
            let field_name: Ident = content.parse()?;
            let _colon: Token![:] = content.parse()?;

            if field_name == "entities" {
                let inner;
                syn::bracketed!(inner in content);
                while !inner.is_empty() {
                    let ty: Type = inner.parse()?;
                    entities.push(ty);
                    if !inner.is_empty() {
                        let _comma: Token![,] = inner.parse()?;
                    }
                }
            } else if field_name == "links" {
                links = Some(content.parse()?);
            } else {
                return Err(syn::Error::new(
                    field_name.span(),
                    "expected `entities` or `links`",
                ));
            }

            // Optional trailing comma
            if content.peek(Token![,]) {
                let _comma: Token![,] = content.parse()?;
            }
        }

        Ok(SchemaInput {
            name,
            entities,
            links,
        })
    }
}

pub fn expand(input: TokenStream) -> TokenStream {
    let schema_input = syn::parse_macro_input!(input as SchemaInput);
    let name = &schema_input.name;
    let entities = &schema_input.entities;

    let entity_inserts: Vec<_> = entities
        .iter()
        .map(|ty| {
            quote! {
                entities.insert(
                    <#ty as instant_core::typed::InstantEntity>::COLLECTION_NAME.to_string(),
                    <#ty as instant_core::typed::InstantEntity>::entity_def(),
                );
            }
        })
        .collect();

    let links_insert = if let Some(ref links_ty) = schema_input.links {
        quote! {
            for (name, link_def) in <#links_ty as instant_core::typed::InstantLinks>::link_defs() {
                links.insert(name, link_def);
            }
        }
    } else {
        quote! {}
    };

    let expanded = quote! {
        pub struct #name;

        impl instant_core::typed::InstantSchema for #name {
            fn schema_def() -> instant_core::schema::InstantSchemaDef {
                let mut entities = std::collections::HashMap::new();
                #(#entity_inserts)*

                let mut links = std::collections::HashMap::new();
                #links_insert

                instant_core::schema::InstantSchemaDef { entities, links }
            }
        }
    };

    TokenStream::from(expanded)
}
