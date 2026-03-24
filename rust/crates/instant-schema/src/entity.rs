//! `#[derive(InstantEntity)]` implementation.
//!
//! Generates [`InstantEntity`](instant_core::typed::InstantEntity) from a
//! struct with named fields. Maps Rust types to InstantDB attribute types
//! (String -> attr_string, f64 -> attr_number, etc.) and generates
//! `to_value`, `from_value`, `entity_def`, and `query` implementations.

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, Data, DeriveInput, Fields, Type};

pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let name = &input.ident;

    let collection_name = parse_collection_name(&input);

    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            _ => panic!("InstantEntity only supports structs with named fields"),
        },
        _ => panic!("InstantEntity can only be derived for structs"),
    };

    // Generate entity_def() body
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

    // Generate to_value() body
    let to_value_inserts: Vec<_> = fields
        .iter()
        .map(|f| {
            let field_ident = f.ident.as_ref().unwrap();
            let field_name = field_ident.to_string();
            let (_, is_option) = unwrap_option_type(&f.ty);

            if is_option {
                quote! {
                    match &self.#field_ident {
                        Some(v) => {
                            map.insert(#field_name.to_string(), v.to_instant_value());
                        }
                        None => {}
                    }
                }
            } else {
                quote! {
                    map.insert(#field_name.to_string(), self.#field_ident.to_instant_value());
                }
            }
        })
        .collect();

    // Generate from_value() body
    let from_value_fields: Vec<_> = fields
        .iter()
        .map(|f| {
            let field_ident = f.ident.as_ref().unwrap();
            let field_name = field_ident.to_string();
            let (inner_ty, is_option) = unwrap_option_type(&f.ty);
            let extractor = type_to_extractor(&inner_ty);

            if is_option {
                quote! {
                    #field_ident: obj.get(#field_name).and_then(|v| {
                        if v.is_null() { None } else { Some(#extractor) }
                    })
                }
            } else {
                quote! {
                    #field_ident: obj.get(#field_name)
                        .map(|v| #extractor)
                        .ok_or_else(|| format!("missing field: {}", #field_name))?
                }
            }
        })
        .collect();

    // Generate find_by_X methods for unique fields
    let unique_finders: Vec<_> = fields
        .iter()
        .filter_map(|f| {
            let (_, unique, _) = parse_field_attrs(f);
            if !unique {
                return None;
            }
            let field_ident = f.ident.as_ref().unwrap();
            let field_name = field_ident.to_string();
            let finder_name = syn::Ident::new(
                &format!("find_by_{}", field_name),
                field_ident.span(),
            );
            Some(quote! {
                pub fn #finder_name(value: impl Into<instant_core::value::Value>) -> instant_core::typed::EntityQueryBuilder<Self> {
                    Self::query().where_eq(#field_name, value)
                }
            })
        })
        .collect();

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

        impl #name {
            #(#unique_finders)*
        }
    };

    TokenStream::from(expanded)
}

fn parse_collection_name(input: &DeriveInput) -> String {
    for attr in &input.attrs {
        if !attr.path().is_ident("instant") {
            continue;
        }
        let mut name = None;
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("name") {
                let value = meta.value()?;
                let lit: syn::LitStr = value.parse()?;
                name = Some(lit.value());
            }
            Ok(())
        });
        if let Some(n) = name {
            return n;
        }
    }
    let struct_name = input.ident.to_string().to_lowercase();
    format!("{}s", struct_name)
}

fn parse_field_attrs(field: &syn::Field) -> (bool, bool, bool) {
    let mut indexed = false;
    let mut unique = false;
    let mut optional = false;

    for attr in &field.attrs {
        if !attr.path().is_ident("instant") {
            continue;
        }
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("indexed") {
                indexed = true;
            } else if meta.path.is_ident("unique") {
                unique = true;
            } else if meta.path.is_ident("optional") {
                optional = true;
            }
            Ok(())
        });
    }

    (indexed, unique, optional)
}

fn unwrap_option_type(ty: &Type) -> (String, bool) {
    if let Type::Path(type_path) = ty {
        let seg = type_path.path.segments.last().unwrap();
        if seg.ident == "Option" {
            if let syn::PathArguments::AngleBracketed(args) = &seg.arguments {
                if let Some(syn::GenericArgument::Type(inner)) = args.args.first() {
                    return (type_to_string(inner), true);
                }
            }
        }
        return (type_to_string(ty), false);
    }
    (type_to_string(ty), false)
}

fn type_to_string(ty: &Type) -> String {
    if let Type::Path(type_path) = ty {
        let seg = type_path.path.segments.last().unwrap();
        return seg.ident.to_string();
    }
    quote!(#ty).to_string()
}

fn type_to_attr_fn(ty_name: &str) -> syn::Ident {
    let fn_name = match ty_name {
        "String" | "str" => "attr_string",
        "f64" | "f32" | "i64" | "i32" | "u64" | "u32" | "usize" | "isize" => "attr_number",
        "bool" => "attr_boolean",
        "Value" => "attr_json",
        _ => "attr_any",
    };
    syn::Ident::new(fn_name, proc_macro2::Span::call_site())
}

fn type_to_extractor(ty_name: &str) -> proc_macro2::TokenStream {
    match ty_name {
        "String" | "str" => quote! { v.as_str().unwrap_or("").to_string() },
        "f64" => quote! { v.as_f64().unwrap_or(0.0) },
        "f32" => quote! { v.as_f64().unwrap_or(0.0) as f32 },
        "i64" => quote! { v.as_i64().unwrap_or(0) },
        "i32" => quote! { v.as_i64().unwrap_or(0) as i32 },
        "u64" => quote! { v.as_i64().unwrap_or(0) as u64 },
        "u32" => quote! { v.as_i64().unwrap_or(0) as u32 },
        "bool" => quote! { v.as_bool().unwrap_or(false) },
        _ => quote! { v.clone() },
    }
}
