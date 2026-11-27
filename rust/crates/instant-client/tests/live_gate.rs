//! ┌──────────────────────────────────────────────────────────────────────────┐
//! │  LIVE GATE TESTS                                                         │
//! ├──────────────────────────────────────────────────────────────────────────┤
//! │  The gate that keeps tests off Instant Cloud (`tests/support/live.rs`).  │
//! │                                                                          │
//! │  HISTORY: git log --oneline --follow --                                  │
//! │    crates/instant-client/tests/live_gate.rs                              │
//! └──────────────────────────────────────────────────────────────────────────┘

mod support;

use support::live::{resolve, GateError, LiveTarget};

#[test]
fn unset_means_no_live_server() {
    assert_eq!(resolve(None, None), Ok(None));
    assert_eq!(resolve(Some(""), None), Ok(None));
    assert_eq!(resolve(Some("   "), Some("1")), Ok(None));
}

#[test]
fn a_local_server_is_accepted_and_its_socket_is_derived() {
    assert_eq!(
        resolve(Some("http://127.0.0.1:28888"), None),
        Ok(Some(LiveTarget {
            api_uri: "http://127.0.0.1:28888".into(),
            ws_uri: "ws://127.0.0.1:28888/runtime/session".into(),
        }))
    );
    assert_eq!(
        resolve(Some("https://instant.example.test/"), None),
        Ok(Some(LiveTarget {
            api_uri: "https://instant.example.test".into(),
            ws_uri: "wss://instant.example.test/runtime/session".into(),
        }))
    );
}

#[test]
fn instant_cloud_is_refused_unless_allowed_by_name() {
    for uri in [
        "https://api.instantdb.com",
        "https://API.InstantDB.com/",
        "http://api.instantdb.com:443/x",
        "https://user@api.instantdb.com",
        "https://instantdb.com",
        "https://api.instantdb.com.",
        "https://instantdb.com.",
        "https://api.instantdb.com.:443/",
        "https://api.instantdb.com\\@127.0.0.1",
    ] {
        assert!(
            matches!(resolve(Some(uri), None), Err(GateError::CloudRefused(_))),
            "{uri} must be refused without the allow flag"
        );
        assert!(
            matches!(resolve(Some(uri), Some("yes")), Err(GateError::CloudRefused(_))),
            "{uri}: only the value 1 allows Cloud"
        );
        assert!(matches!(resolve(Some(uri), Some("1")), Ok(Some(_))), "{uri} with the allow flag");
    }
    // A host that only contains the name is not Cloud.
    assert!(matches!(resolve(Some("http://notinstantdb.com"), None), Ok(Some(_))));
    assert!(matches!(resolve(Some("http://instantdb.com.example.test"), None), Ok(Some(_))));
}

#[test]
fn a_value_that_is_not_a_url_is_refused() {
    for v in ["127.0.0.1:28888", "ws://127.0.0.1:28888", "http://", "localhost"] {
        assert!(matches!(resolve(Some(v), None), Err(GateError::NotAUrl(_))), "{v}");
    }
}
