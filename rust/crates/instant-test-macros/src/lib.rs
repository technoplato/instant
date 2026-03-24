//! Proc-macro crate providing the `#[instant_test]` attribute macro.
//!
//! Wraps async test functions with pool initialization, schema deployment,
//! database checkout, and cleanup. This eliminates boilerplate in
//! integration tests that need an ephemeral InstantDB app.

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, ItemFn};

/// Attribute macro for InstantDB integration tests.
///
/// Wraps an async test function with pool initialization, schema deployment,
/// database checkout, and cleanup.
///
/// # Usage
///
/// ```ignore
/// #[instant_test(schema = my_schema)]
/// async fn test_create_product(db: EphemeralDb) {
///     let result = db.admin_client.query(&json!({"products": {}})).await.unwrap();
///     assert_eq!(result["products"].as_array().unwrap().len(), 0);
/// }
/// ```
///
/// Expands to:
/// ```ignore
/// #[tokio::test]
/// async fn test_create_product() {
///     use instant_test::DbPool;
///     use instant_core::typed::InstantSchema;
///     use instant_admin::AdminClient;
///
///     static POOL: tokio::sync::OnceCell<DbPool> = tokio::sync::OnceCell::const_new();
///     let pool = POOL.get_or_init(|| DbPool::init(4)).await;
///
///     let schema_value = AdminClient::schema_def_to_push_value(&my_schema::schema_def());
///     let db = pool.checkout(Some(&schema_value)).await.expect("no db available");
///
///     // ... test body ...
///
///     pool.checkin(db).await;
/// }
/// ```
#[proc_macro_attribute]
pub fn instant_test(attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemFn);
    let attrs = attr.to_string();

    // Parse schema = <path> from attributes
    let schema_path = parse_schema_attr(&attrs);

    let fn_name = &input.sig.ident;
    let fn_block = &input.block;
    let fn_attrs = &input.attrs;

    // Check if the function takes a `db` parameter
    let has_db_param = !input.sig.inputs.is_empty();

    let body = if has_db_param {
        if let Some(schema) = schema_path {
            let schema_ident: syn::Path = syn::parse_str(&schema).expect("invalid schema path");
            quote! {
                #(#fn_attrs)*
                #[tokio::test]
                async fn #fn_name() {
                    use instant_admin::AdminClient;
                    use instant_core::typed::InstantSchema;

                    static POOL: tokio::sync::OnceCell<instant_test::DbPool> = tokio::sync::OnceCell::const_new();
                    let pool = POOL.get_or_init(|| instant_test::DbPool::init(4)).await;

                    let schema_value = AdminClient::schema_def_to_push_value(
                        &<#schema_ident as InstantSchema>::schema_def()
                    );
                    let db = pool.checkout(Some(&schema_value)).await
                        .expect("no ephemeral db available in pool");

                    let __result = {
                        let db = &db;
                        async move #fn_block
                    }.await;

                    pool.checkin(db).await;
                }
            }
        } else {
            quote! {
                #(#fn_attrs)*
                #[tokio::test]
                async fn #fn_name() {
                    static POOL: tokio::sync::OnceCell<instant_test::DbPool> = tokio::sync::OnceCell::const_new();
                    let pool = POOL.get_or_init(|| instant_test::DbPool::init(4)).await;

                    let db = pool.checkout(None).await
                        .expect("no ephemeral db available in pool");

                    let __result = {
                        let db = &db;
                        async move #fn_block
                    }.await;

                    pool.checkin(db).await;
                }
            }
        }
    } else {
        // No db parameter — just wrap in tokio::test
        quote! {
            #(#fn_attrs)*
            #[tokio::test]
            async fn #fn_name() #fn_block
        }
    };

    TokenStream::from(body)
}

fn parse_schema_attr(attrs: &str) -> Option<String> {
    let attrs = attrs.trim();
    if attrs.is_empty() {
        return None;
    }

    // Parse "schema = SomePath"
    for part in attrs.split(',') {
        let part = part.trim();
        if let Some(rest) = part.strip_prefix("schema") {
            let rest = rest.trim();
            if let Some(value) = rest.strip_prefix('=') {
                return Some(value.trim().to_string());
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_schema_attr_basic() {
        assert_eq!(
            parse_schema_attr("schema = MySchema"),
            Some("MySchema".to_string())
        );
    }

    #[test]
    fn parse_schema_attr_with_path() {
        assert_eq!(
            parse_schema_attr("schema = crate::schema::AppSchema"),
            Some("crate::schema::AppSchema".to_string())
        );
    }

    #[test]
    fn parse_schema_attr_empty() {
        assert_eq!(parse_schema_attr(""), None);
    }
}
