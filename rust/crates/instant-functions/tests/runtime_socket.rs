//! ┌─────────────────────────────────────────────────────────────────────────────────┐
//! │  THE RUNTIME OVER A SOCKET                                                      │
//! ├─────────────────────────────────────────────────────────────────────────────────┤
//! │  The runtime over a socket: handlers, the fake server, and what they are told.  │
//! │                                                                                 │
//! │  Runtime reliability probes (t06 here; t07 and t20 join it with the             │
//! │  runtime's own fixes), against the fake server shared with instant-client.      │
//! │                                                                                 │
//! │  WHY: none of the runtime's tests opened a socket, so none saw two              │
//! │  collections at once: rows nobody deleted were reported Deleted (audit M2).     │
//! │                                                                                 │
//! │  HISTORY: git log --oneline --follow --                                         │
//! │    crates/instant-functions/tests/runtime_socket.rs                             │
//! └─────────────────────────────────────────────────────────────────────────────────┘

#[path = "../../instant-client/tests/support/mod.rs"]
mod support;

use instant_client::{ConnectionConfig, InstantAsync};
use instant_core::schema::{attr_string, EntityDef};
use instant_core::typed::InstantEntity;
use instant_core::value::Value as CoreValue;
use instant_functions::registry::HandlerRegistry;
use instant_functions::runtime::{run, RuntimeConfig};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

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
entity!(Todo, "todos");
entity!(Note, "notes");

type Log = Arc<Mutex<Vec<String>>>;

fn log_new() -> Log {
    Arc::new(Mutex::new(vec![]))
}

fn snapshot(log: &Log) -> Vec<String> {
    log.lock().unwrap().clone()
}

async fn connect(mock: &Mock) -> InstantAsync {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    InstantAsync::new(cfg).await.expect("connect to the fake server")
}

fn register_logging(reg: &mut HandlerRegistry, log: &Log) {
    let l = log.clone();
    reg.on_create::<Todo, _, _>(json!({"todos": {}}), move |ctx| {
        let l = l.clone();
        async move {
            l.lock()
                .unwrap()
                .push(format!("todos:create:{}:{}", ctx.data.id, ctx.data.entity.title));
            Ok(())
        }
    });
    let l = log.clone();
    reg.on_delete::<Todo, _, _>(json!({"todos": {}}), move |ctx| {
        let l = l.clone();
        async move {
            l.lock().unwrap().push(format!("todos:delete:{}", ctx.data.id));
            Ok(())
        }
    });
    let l = log.clone();
    reg.on_create::<Note, _, _>(json!({"notes": {}}), move |ctx| {
        let l = l.clone();
        async move {
            l.lock()
                .unwrap()
                .push(format!("notes:create:{}:{}", ctx.data.id, ctx.data.entity.title));
            Ok(())
        }
    });
    let l = log.clone();
    reg.on_delete::<Note, _, _>(json!({"notes": {}}), move |ctx| {
        let l = l.clone();
        async move {
            l.lock().unwrap().push(format!("notes:delete:{}", ctx.data.id));
            Ok(())
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t06_runtime_events_for_two_collections() {
    let mock = Mock::start(Opts::default()).await;
    mock.put("todos", "t1", json!({"title": "a"}));
    mock.put("todos", "t2", json!({"title": "b"}));
    mock.put("notes", "n1", json!({"title": "x"}));
    let log = log_new();
    let mut reg = HandlerRegistry::new();
    register_logging(&mut reg, &log);
    let client = connect(&mock).await;
    let h = tokio::spawn(run(client, reg, RuntimeConfig::default()));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let a = snapshot(&log);
    mock.send(Ctl::Refresh { only: vec!["todos".into()] });
    tokio::time::sleep(Duration::from_millis(800)).await;
    let b = snapshot(&log);
    mock.send(Ctl::Refresh { only: vec!["notes".into()] });
    tokio::time::sleep(Duration::from_millis(800)).await;
    let c = snapshot(&log);
    h.abort();
    println!("MEASURED t06 after_start={a:?}");
    println!("MEASURED t06 after_todos_refresh={b:?}");
    println!("MEASURED t06 after_notes_refresh={c:?}");
    let deletes = c.iter().filter(|e| e.contains(":delete:")).count();
    let mut creates: Vec<String> = c.iter().filter(|e| e.contains(":create:")).cloned().collect();
    creates.sort();
    println!("MEASURED t06 deletes={deletes} creates={}", creates.len());
    assert_eq!(deletes, 0, "rows nobody deleted were reported Deleted");
    assert_eq!(
        creates,
        vec!["notes:create:n1:x", "todos:create:t1:a", "todos:create:t2:b"],
        "each of the 3 rows should be Created once, with its own data"
    );
}
