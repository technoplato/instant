//! ┌───────────────────────────────────────────────────────────────────────────────┐
//! │  LIVE TEST GATE (test support)                                                │
//! ├───────────────────────────────────────────────────────────────────────────────┤
//! │  The gate for tests that need a real Instant server.                          │
//! │                                                                               │
//! │  No test reaches a real server unless `INSTANT_TEST_API_URI` names one        │
//! │  (for example `http://127.0.0.1:28888`). With it unset, a plain               │
//! │  `cargo test --workspace` makes no connection off this machine: the live      │
//! │  tests are `#[ignore]`d, and if one is run anyway it stops here with a        │
//! │  message instead of falling back to Instant Cloud.                            │
//! │                                                                               │
//! │  Instant Cloud (`*.instantdb.com`) is refused even when named, unless         │
//! │  `INSTANT_TEST_ALLOW_CLOUD=1` is set as well: naming it by accident must not  │
//! │  be enough to send it traffic.                                                │
//! │                                                                               │
//! │  Apps: each test makes its own new small app. With                            │
//! │  `INSTANT_TEST_OWNER_TOKEN_FILE` set to a JSON file that has an `ownerToken`  │
//! │  field, the app is made with `POST /dash/apps` as that owner (the file is     │
//! │  read here and the token is never printed). Without it, the app is made with  │
//! │  the unauthenticated `POST /dash/apps/ephemeral`.                             │
//! │                                                                               │
//! │  HISTORY: git log --oneline --follow --                                       │
//! │    crates/instant-client/tests/support/live.rs                                │
//! └───────────────────────────────────────────────────────────────────────────────┘

use serde_json::{json, Value};

/// Names the server live tests may use.
pub(crate) const API_URI_VAR: &str = "INSTANT_TEST_API_URI";
/// Must be `1` as well before a `*.instantdb.com` host is accepted.
pub(crate) const ALLOW_CLOUD_VAR: &str = "INSTANT_TEST_ALLOW_CLOUD";
/// Optional: a JSON file with an `ownerToken` field, for `POST /dash/apps`.
pub(crate) const OWNER_TOKEN_FILE_VAR: &str = "INSTANT_TEST_OWNER_TOKEN_FILE";

/// A real server a live test may talk to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LiveTarget {
    /// HTTP base, without a trailing slash: `http://127.0.0.1:28888`.
    pub(crate) api_uri: String,
    /// The session socket: `ws://127.0.0.1:28888/runtime/session`.
    pub(crate) ws_uri: String,
}

/// Why a named server was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GateError {
    /// The value is not an http(s) URL with a host.
    NotAUrl(String),
    /// The host is Instant Cloud and `INSTANT_TEST_ALLOW_CLOUD=1` was not set.
    CloudRefused(String),
}

impl std::fmt::Display for GateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GateError::NotAUrl(v) => write!(
                f,
                "{API_URI_VAR}={v:?} is not an http:// or https:// URL with a host"
            ),
            GateError::CloudRefused(host) => write!(
                f,
                "{API_URI_VAR} names Instant Cloud ({host}); refused unless {ALLOW_CLOUD_VAR}=1 is set too"
            ),
        }
    }
}

/// The host part of an http(s) URL, lower-cased, without port or path.
fn host_of(uri: &str) -> Option<(&'static str, String)> {
    let (scheme, rest) = if let Some(r) = uri.strip_prefix("http://") {
        ("http", r)
    } else if let Some(r) = uri.strip_prefix("https://") {
        ("https", r)
    } else {
        return None;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    // Drop any userinfo, then the port. An IPv6 literal keeps its brackets.
    let hostport = authority.rsplit('@').next().unwrap_or("");
    let host = if hostport.starts_with('[') {
        hostport.split(']').next().map(|h| format!("{h}]")).unwrap_or_default()
    } else {
        hostport.split(':').next().unwrap_or("").to_string()
    };
    if host.is_empty() {
        return None;
    }
    Some((scheme, host.to_ascii_lowercase()))
}

fn is_instant_cloud(host: &str) -> bool {
    host == "instantdb.com" || host.ends_with(".instantdb.com")
}

/// The pure gate: what the two variables' values mean.
///
/// - unset or empty: `Ok(None)`, no live server, no network.
/// - a Cloud host without the allow flag: `Err(CloudRefused)`.
/// - anything else that is an http(s) URL: `Ok(Some(target))`.
pub(crate) fn resolve(api_uri: Option<&str>, allow_cloud: Option<&str>) -> Result<Option<LiveTarget>, GateError> {
    let raw = match api_uri.map(str::trim) {
        None | Some("") => return Ok(None),
        Some(v) => v,
    };
    let (scheme, host) = host_of(raw).ok_or_else(|| GateError::NotAUrl(raw.to_string()))?;
    if is_instant_cloud(&host) && allow_cloud.map(str::trim) != Some("1") {
        return Err(GateError::CloudRefused(host));
    }
    let api_uri = raw.trim_end_matches('/').to_string();
    let ws_scheme = if scheme == "https" { "wss" } else { "ws" };
    let after_scheme = &api_uri[scheme.len() + 3..];
    let ws_uri = format!("{ws_scheme}://{after_scheme}/runtime/session");
    Ok(Some(LiveTarget { api_uri, ws_uri }))
}

/// The gate read from the environment.
pub(crate) fn target() -> Result<Option<LiveTarget>, GateError> {
    resolve(
        std::env::var(API_URI_VAR).ok().as_deref(),
        std::env::var(ALLOW_CLOUD_VAR).ok().as_deref(),
    )
}

/// For a live test: the named server, or a panic that says how to name one.
/// Never falls back to a default server.
pub(crate) fn require() -> LiveTarget {
    match target() {
        Ok(Some(t)) => t,
        Ok(None) => panic!(
            "this test needs a real Instant server: set {API_URI_VAR} (for example http://127.0.0.1:28888) and run with --ignored"
        ),
        Err(e) => panic!("{e}"),
    }
}

/// A new small app on the live server.
#[derive(Clone)]
pub(crate) struct LiveApp {
    pub(crate) id: String,
    pub(crate) admin_token: String,
}

/// Make a new app on the live server, for one test.
pub(crate) async fn make_app(target: &LiveTarget, title: &str) -> LiveApp {
    if let Ok(path) = std::env::var(OWNER_TOKEN_FILE_VAR) {
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: cannot read the file: {e}"));
        let state: Value = serde_json::from_str(&text)
            .unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: not JSON: {e}"));
        let owner = state["ownerToken"]
            .as_str()
            .unwrap_or_else(|| panic!("{OWNER_TOKEN_FILE_VAR}: no ownerToken field"))
            .to_string();
        let id = uuid::Uuid::new_v4().to_string();
        let admin_token = uuid::Uuid::new_v4().to_string();
        let resp = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .expect("http client")
            .post(format!("{}/dash/apps", target.api_uri))
            .bearer_auth(owner)
            .json(&json!({"id": id, "title": title, "admin_token": admin_token}))
            .send()
            .await
            .expect("POST /dash/apps");
        let status = resp.status();
        assert!(status.is_success(), "/dash/apps answered HTTP {status}");
        return LiveApp { id, admin_token };
    }
    let app = instant_admin::ephemeral::create_ephemeral_app_with_uri(&target.api_uri, title)
        .await
        .unwrap_or_else(|e| panic!("create ephemeral app {title}: {e}"));
    LiveApp {
        id: app.id,
        admin_token: app.admin_token,
    }
}

/// Delete a temporary app created via `make_app` when `INSTANT_TEST_OWNER_TOKEN_FILE`
/// is set. Returns the HTTP status code (expected 200).
pub(crate) async fn delete_app(target: &LiveTarget, app: &LiveApp) -> Option<u16> {
    let Ok(path) = std::env::var(OWNER_TOKEN_FILE_VAR) else {
        return None;
    };
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: cannot read the file: {e}"));
    let state: Value = serde_json::from_str(&text)
        .unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: not JSON: {e}"));
    let owner = state["ownerToken"]
        .as_str()
        .unwrap_or_else(|| panic!("{OWNER_TOKEN_FILE_VAR}: no ownerToken field"))
        .to_string();
    let resp = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .expect("http client")
        .delete(format!("{}/dash/apps/{}", target.api_uri, app.id))
        .bearer_auth(owner)
        .send()
        .await
        .expect("DELETE /dash/apps/{id}");
    Some(resp.status().as_u16())
}
