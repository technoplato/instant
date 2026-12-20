//! ┌────────────────────────────────────────────────────────────────────────────┐
//! │  LIVE RUNTIME TESTS (ignored unless a server is named)                     │
//! ├────────────────────────────────────────────────────────────────────────────┤
//! │  The runtime against a real Instant server.                                │
//! │                                                                            │
//! │  `#[ignore]`d and gated: nothing here runs, and nothing connects, unless   │
//! │  `INSTANT_TEST_API_URI` names the server (see instant-client's             │
//! │  `tests/support/live.rs`). Never Instant Cloud by default.                 │
//! │                                                                            │
//! │    INSTANT_TEST_API_URI=http://127.0.0.1:28888 \                           │
//! │      cargo test -p instant-functions --test live_own_instant -- --ignored  │
//! │                                                                            │
//! │  Each test makes its own new small app and stays well under two minutes.   │
//! │                                                                            │
//! │  WHY: live testing measured, on a real server, two items reported          │
//! │  Deleted that nobody deleted and a note's update reported as a Create.     │
//! │  The fake server reproduces the same fault; this verifies that it is       │
//! │  gone where it was found.                                                  │
//! │                                                                            │
//! │  HISTORY: git log --oneline --follow --                                    │
//! │    crates/instant-functions/tests/live_own_instant.rs                      │
//! └────────────────────────────────────────────────────────────────────────────┘

#[path = "../../instant-client/tests/support/mod.rs"]
mod support;

use instant_admin::AdminClient;
use instant_client::{ConnectionConfig, InstantAsync};
use instant_core::schema::{attr_string, EntityDef};
use instant_core::typed::InstantEntity;
use instant_core::value::Value as CoreValue;
use instant_functions::registry::HandlerRegistry;
use instant_functions::runtime::{run, RuntimeConfig};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use support::live;

macro_rules! entity {
    ($name:ident, $coll:expr) => {
        #[derive(Debug, Clone)]
        struct $name {
            title: String,
        }
        impl InstantEntity for $name {
            const COLLECTION_NAME: &'static str = $coll;
            fn entity_def() -> EntityDef {
                let mut attrs = HashMap::new();
                attrs.insert("title".into(), attr_string());
                EntityDef { attrs }
            }
            fn to_value(&self) -> CoreValue {
                let mut m = BTreeMap::new();
                m.insert("title".to_string(), CoreValue::from(self.title.as_str()));
                CoreValue::Object(m)
            }
            fn from_value(v: &CoreValue) -> Result<Self, String> {
                let o = v.as_object().ok_or("expected object")?;
                Ok($name {
                    title: o.get("title").and_then(|v| v.as_str()).unwrap_or("").to_string(),
                })
            }
        }
    };
}
entity!(Item, "items");
entity!(Note, "notes");

type Log = Arc<Mutex<Vec<String>>>;

/// Log every create, update and delete of `E` as `<collection>:<kind>:<name>`,
/// where the name is the short one the test gave the row's id.
fn register_all<E: InstantEntity + Send + Sync + 'static>(
    reg: &mut HandlerRegistry,
    log: &Log,
    names: &Arc<Mutex<HashMap<String, String>>>,
) {
    let label = E::COLLECTION_NAME;
    let mut q = serde_json::Map::new();
    q.insert(label.to_string(), json!({}));
    let q = Value::Object(q);
    let name_of = |names: &Arc<Mutex<HashMap<String, String>>>, id: &str| {
        names.lock().unwrap().get(id).cloned().unwrap_or_else(|| format!("?{}", &id[..8.min(id.len())]))
    };
    let (l, n) = (log.clone(), names.clone());
    reg.on_create::<E, _, _>(q.clone(), move |c| {
        let (l, n) = (l.clone(), n.clone());
        async move {
            l.lock().unwrap().push(format!("{label}:create:{}", name_of(&n, &c.data.id)));
            Ok(())
        }
    });
    let (l, n) = (log.clone(), names.clone());
    reg.on_update::<E, _, _>(q.clone(), move |c| {
        let (l, n) = (l.clone(), n.clone());
        async move {
            l.lock().unwrap().push(format!("{label}:update:{}", name_of(&n, &c.data.id)));
            Ok(())
        }
    });
    let (l, n) = (log.clone(), names.clone());
    reg.on_delete::<E, _, _>(q, move |c| {
        let (l, n) = (l.clone(), n.clone());
        async move {
            l.lock().unwrap().push(format!("{label}:delete:{}", name_of(&n, &c.data.id)));
            Ok(())
        }
    });
}

/// Wait until the log holds `want` entries (or 8 s), then a little longer for
/// anything that should not have come, and return the log, sorted.
async fn settled(log: &Log, want: usize) -> Vec<String> {
    let t0 = Instant::now();
    while log.lock().unwrap().len() < want && t0.elapsed() < Duration::from_secs(8) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let mut out = log.lock().unwrap().clone();
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: set INSTANT_TEST_API_URI and run with --ignored"]
async fn live_two_collections_report_only_what_changed() {
    let target = live::require();
    let app = live::make_app(&target, "rust-instantdb test: two collections").await;
    let admin = AdminClient::with_api_uri(&app.id, &app.admin_token, &target.api_uri);
    let id = || uuid::Uuid::new_v4().to_string();
    let (i1, i2, n1, x) = (id(), id(), id(), id());
    let names: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::from([
        (i1.clone(), "i1".to_string()),
        (i2.clone(), "i2".to_string()),
        (n1.clone(), "n1".to_string()),
        (x.clone(), "x".to_string()),
    ])));
    admin
        .transact(&json!([
            ["update", "items", i1, {"title": "i1"}],
            ["update", "items", i2, {"title": "i2"}],
            ["update", "notes", n1, {"title": "n1"}]
        ]))
        .await
        .expect("seed three rows");

    let log: Log = Arc::new(Mutex::new(vec![]));
    let mut reg = HandlerRegistry::new();
    register_all::<Item>(&mut reg, &log, &names);
    register_all::<Note>(&mut reg, &log, &names);
    let cfg = ConnectionConfig::admin(&app.id, &app.admin_token).with_ws_uri(&target.ws_uri);
    let client = InstantAsync::new(cfg).await.expect("connect to the live server");
    let h = tokio::spawn(run(client, reg, RuntimeConfig::default()));

    let mut want = vec!["items:create:i1".to_string(), "items:create:i2".into(), "notes:create:n1".into()];
    let mut check = |step: &str, got: Vec<String>, add: Option<&str>| {
        if let Some(a) = add {
            want.push(a.to_string());
            want.sort();
        }
        println!("MEASURED live after {step}: {got:?}");
        assert_eq!(got, want, "after {step}");
    };
    check("start", settled(&log, 3).await, None);
    admin.transact(&json!([["update", "items", x, {"title": "x"}]])).await.expect("create x");
    check("create item x", settled(&log, 4).await, Some("items:create:x"));
    admin.transact(&json!([["update", "items", x, {"title": "x2"}]])).await.expect("update x");
    check("update item x", settled(&log, 5).await, Some("items:update:x"));
    admin.transact(&json!([["delete", "items", x]])).await.expect("delete x");
    check("delete item x", settled(&log, 6).await, Some("items:delete:x"));
    admin.transact(&json!([["update", "notes", n1, {"title": "n1 changed"}]])).await.expect("change n1");
    check("change note n1", settled(&log, 7).await, Some("notes:update:n1"));
    h.abort();
}
