//! ┌─────────────────────────────────────────────────┐
//! │  LINKS                                           │
//! │  #[derive(InstantLinks)] proc macro impl         │
//! ├─────────────────────────────────────────────────┤
//! │                                                  │
//! │   #[derive(InstantLinks)]                        │
//! │   enum AppLinks {                                │
//! │     #[instant(                                   │
//! │       forward(on="todos", has="one", label="o"), │
//! │       reverse(on="owners", has="many", label="t")│
//! │     )]                                           │
//! │     TodoOwner,                                   │
//! │   }                                              │
//! │        │                                         │
//! │        ▼                                         │
//! │   impl InstantLinks for AppLinks {               │
//! │     link_defs() -> Vec<(String, LinkDef)>        │
//! │   }                                              │
//! │                                                  │
//! ├─────────────────────────────────────────────────┤
//! │  WHY: Declarative link definitions so the schema │
//! │       captures cardinality + direction at the    │
//! │       type level.                                │
//! │  ALTERNATIVES: Manual LinkDef construction       │
//! │  TESTED BY: instant-schema integration tests     │
//! │  EDGE CASES: on_delete cascade, missing forward/ │
//! │              reverse attrs, non-unit variants     │
//! │                                                  │
//! │  CHANGELOG:                                      │
//! │  • v0.1.0 — Initial port from JS SDK             │
//! │                                                  │
//! │  HISTORY: git log --oneline --follow --           │
//! │    crates/instant-schema/src/links.rs             │
//! └─────────────────────────────────────────────────┘
//!
//! `#[derive(InstantLinks)]` implementation.
//!
//! Generates [`InstantLinks`](instant_core::typed::InstantLinks) from an
//! enum where each unit variant represents a link relationship. Link
//! metadata (forward/reverse entity, cardinality, label) is specified
//! via `#[instant(forward(...))]` and `#[instant(reverse(...))]` attributes.

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, Data, DeriveInput, Fields};

pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;

    let variants = match &input.data {
        Data::Enum(data) => &data.variants,
        _ => panic!("InstantLinks can only be derived for enums"),
    };

    let link_entries: Vec<_> = variants
        .iter()
        .map(|variant| {
            match &variant.fields {
                Fields::Unit => {}
                _ => panic!(
                    "InstantLinks variants must be unit variants (no fields): {}",
                    variant.ident
                ),
            }

            let variant_name = variant.ident.to_string();
            let (fwd, rev, on_delete) = parse_link_attrs(variant);

            let fwd_on = &fwd.on;
            let fwd_has = &fwd.has;
            let fwd_label = &fwd.label;
            let rev_on = &rev.on;
            let rev_has = &rev.has;
            let rev_label = &rev.label;

            let fwd_on_delete = match &on_delete {
                Some(od) => quote! { Some(#od.to_string()) },
                None => quote! { None },
            };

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
                        reverse: instant_core::schema::LinkSide {
                            on: #rev_on.to_string(),
                            has: #rev_has.to_string(),
                            label: #rev_label.to_string(),
                            on_delete: None,
                        },
                    },
                )
            }
        })
        .collect();

    let expanded = quote! {
        impl instant_core::typed::InstantLinks for #name {
            fn link_defs() -> Vec<(String, instant_core::schema::LinkDef)> {
                vec![
                    #(#link_entries,)*
                ]
            }
        }
    };

    TokenStream::from(expanded)
}

struct LinkSideAttrs {
    on: String,
    has: String,
    label: String,
}

fn parse_link_attrs(variant: &syn::Variant) -> (LinkSideAttrs, LinkSideAttrs, Option<String>) {
    let mut forward: Option<LinkSideAttrs> = None;
    let mut reverse: Option<LinkSideAttrs> = None;
    let mut on_delete: Option<String> = None;

    for attr in &variant.attrs {
        if !attr.path().is_ident("instant") {
            continue;
        }
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("forward") {
                let content;
                syn::parenthesized!(content in meta.input);
                forward = Some(parse_link_side_from_stream(&content)?);
            } else if meta.path.is_ident("reverse") {
                let content;
                syn::parenthesized!(content in meta.input);
                reverse = Some(parse_link_side_from_stream(&content)?);
            } else if meta.path.is_ident("on_delete") {
                let value = meta.value()?;
                let lit: syn::LitStr = value.parse()?;
                on_delete = Some(lit.value());
            }
            Ok(())
        });
    }

    let forward = forward.unwrap_or_else(|| {
        panic!(
            "InstantLinks variant {} missing #[instant(forward(...))]",
            variant.ident
        )
    });
    let reverse = reverse.unwrap_or_else(|| {
        panic!(
            "InstantLinks variant {} missing #[instant(reverse(...))]",
            variant.ident
        )
    });

    (forward, reverse, on_delete)
}

fn parse_link_side_from_stream(
    input: &syn::parse::ParseBuffer,
) -> syn::Result<LinkSideAttrs> {
    let mut on = String::new();
    let mut has = String::new();
    let mut label = String::new();

    while !input.is_empty() {
        let ident: syn::Ident = input.parse()?;
        let _eq: syn::Token![=] = input.parse()?;
        let lit: syn::LitStr = input.parse()?;

        match ident.to_string().as_str() {
            "on" => on = lit.value(),
            "has" => has = lit.value(),
            "label" => label = lit.value(),
            other => {
                return Err(syn::Error::new(
                    ident.span(),
                    format!("unknown link attribute: {}", other),
                ));
            }
        }

        if !input.is_empty() {
            let _comma: syn::Token![,] = input.parse()?;
        }
    }

    if on.is_empty() || has.is_empty() || label.is_empty() {
        return Err(syn::Error::new(
            proc_macro2::Span::call_site(),
            "Link side must have on, has, and label attributes",
        ));
    }

    Ok(LinkSideAttrs { on, has, label })
}
