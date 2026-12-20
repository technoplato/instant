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
//! │  read here and the token is never printed). Without it, or with               │
//! │  `INSTANT_TEST_EPHEMERAL=1`, the app is made with the unauthenticated         │
//! │  `POST /dash/apps/ephemeral`. Either route takes the app's schema and rules   │
//! │  in the same call (`make_app_with`).                                          │
//! │                                                                               │
//! │  An app made as an owner is deleted by `delete_app`. An ephemeral app has no  │
//! │  delete route: the server removes it when it expires (14 days).               │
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
/// Optional: `1` makes apps with `POST /dash/apps/ephemeral` even when an
/// owner's token file is named.
pub(crate) const EPHEMERAL_VAR: &str = "INSTANT_TEST_EPHEMERAL";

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

fn is_instant_cloud(host: &str) -> bool {
    let canonical = host.trim_end_matches('.');
    canonical == "instantdb.com" || canonical.ends_with(".instantdb.com")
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
    let parsed = url::Url::parse(raw).map_err(|_| GateError::NotAUrl(raw.to_string()))?;
    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(GateError::NotAUrl(raw.to_string()));
    }
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| GateError::NotAUrl(raw.to_string()))?
        .to_ascii_lowercase();
    let canonical_host = host.trim_end_matches('.');
    if canonical_host.is_empty() {
        return Err(GateError::NotAUrl(raw.to_string()));
    }
    if is_instant_cloud(canonical_host) && allow_cloud.map(str::trim) != Some("1") {
        return Err(GateError::CloudRefused(canonical_host.to_string()));
    }
    let api_uri = parsed.as_str().trim_end_matches('/').to_string();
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
    /// Made with `POST /dash/apps/ephemeral`: the server removes it when it
    /// expires, and there is no route to delete it sooner.
    pub(crate) ephemeral: bool,
}

/// The owner's token, when the environment names a file that holds one and
/// does not ask for ephemeral apps. Read here; never printed.
fn owner_token() -> Option<String> {
    if std::env::var(EPHEMERAL_VAR).ok().as_deref().map(str::trim) == Some("1") {
        return None;
    }
    let path = std::env::var(OWNER_TOKEN_FILE_VAR).ok()?;
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: cannot read the file: {e}"));
    let state: Value =
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{OWNER_TOKEN_FILE_VAR}: not JSON: {e}"));
    Some(
        state["ownerToken"]
            .as_str()
            .unwrap_or_else(|| panic!("{OWNER_TOKEN_FILE_VAR}: no ownerToken field"))
            .to_string(),
    )
}

fn http(seconds: u64) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(seconds))
        .build()
        .expect("http client")
}

/// Make a new app on the live server, for one test.
pub(crate) async fn make_app(target: &LiveTarget, title: &str) -> LiveApp {
    make_app_with(target, title, None, None).await
}

/// Make a new app with its schema and its permission rules, in the one call
/// that creates it: the server applies both before it answers.
///
/// `schema` is `{"entities": {"<etype>": {"attrs": {"<name>": {"valueType":
/// .., "required": .., "config": {"indexed": .., "unique": ..}}}}}, "links":
/// {}}`. `rules` is the rules object itself, `{"<etype>": {"allow": {..}}}`.
pub(crate) async fn make_app_with(
    target: &LiveTarget,
    title: &str,
    schema: Option<&Value>,
    rules: Option<&Value>,
) -> LiveApp {
    let mut body = json!({"title": title});
    if let Some(schema) = schema {
        body["schema"] = schema.clone();
    }
    if let Some(rules) = rules {
        body["rules"] = json!({"code": rules});
    }

    if let Some(owner) = owner_token() {
        let id = uuid::Uuid::new_v4().to_string();
        let admin_token = uuid::Uuid::new_v4().to_string();
        body["id"] = json!(id);
        body["admin_token"] = json!(admin_token);
        let resp = http(60)
            .post(format!("{}/dash/apps", target.api_uri))
            .bearer_auth(owner)
            .json(&body)
            .send()
            .await
            .expect("POST /dash/apps");
        let status = resp.status();
        let answer = resp.text().await.unwrap_or_default();
        assert!(
            status.is_success(),
            "/dash/apps answered HTTP {status}: {}",
            answer.chars().take(400).collect::<String>()
        );
        return LiveApp {
            id,
            admin_token,
            ephemeral: false,
        };
    }

    let resp = http(60)
        .post(format!("{}/dash/apps/ephemeral", target.api_uri))
        .json(&body)
        .send()
        .await
        .expect("POST /dash/apps/ephemeral");
    let status = resp.status();
    let answer = resp.text().await.unwrap_or_default();
    assert!(
        status.is_success(),
        "/dash/apps/ephemeral answered HTTP {status}: {} (a server that refuses ephemeral apps needs {OWNER_TOKEN_FILE_VAR})",
        answer.chars().take(400).collect::<String>()
    );
    let answer: Value = serde_json::from_str(&answer).expect("the new app as JSON");
    let app = &answer["app"];
    let text = |keys: &[&str]| -> String {
        keys.iter()
            .find_map(|key| app[*key].as_str())
            .unwrap_or_else(|| panic!("/dash/apps/ephemeral answered without {keys:?}"))
            .to_string()
    };
    LiveApp {
        id: text(&["id"]),
        admin_token: text(&["admin-token", "admin_token", "adminToken"]),
        ephemeral: true,
    }
}

/// Delete an app `make_app` made as an owner. Returns the HTTP status
/// (expected 200), or `None` for an ephemeral app, which has no delete
/// route and is removed by the server when it expires.
pub(crate) async fn delete_app(target: &LiveTarget, app: &LiveApp) -> Option<u16> {
    if app.ephemeral {
        return None;
    }
    let owner = owner_token()?;
    let resp = http(30)
        .delete(format!("{}/dash/apps/{}", target.api_uri, app.id))
        .bearer_auth(owner)
        .send()
        .await
        .expect("DELETE /dash/apps/{id}");
    Some(resp.status().as_u16())
}
