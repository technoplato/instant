//! ┌─────────────────────────────────────────────────────────────────────────────┐
//! │  STATE SEVERAL PEERS SHARE                                                  │
//! ├─────────────────────────────────────────────────────────────────────────────┤
//! │  Two clients of one app, against the fake server:                           │
//! │  • One row two writers derive alike stays one row, whichever write is       │
//! │    confirmed first, with no moment where it is missing or doubled.          │
//! │  • A peer that joins a room late has the others' state in its first value,  │
//! │    then follows each change and drops the fields a change leaves out.       │
//! │                                                                             │
//! │  WHY: a player shared by several devices is state of this kind. Its fields  │
//! │  differ by state (a moment it started, a moment it paused), and a field     │
//! │  left over from the state before would be read as true.                     │
//! │                                                                             │
//! │  HISTORY: git log --oneline --follow --                                     │
//! │    crates/instant-client/tests/shared_state.rs                              │
//! └─────────────────────────────────────────────────────────────────────────────┘

mod support;

use futures_util::{Stream, StreamExt};
use instant_client::async_api::PresenceStream;
use instant_client::{ConnectionConfig, InstantAsync};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use support::*;

/// A room named by a hash of a secret, as a host names one it wants kept private.
const ROOM: &str = "3f1c9a07d2b84e6f5a90c7e1b3d2486f0e9a7c5b1d3f2e4a6b8c0d1e2f3a4b5c";

async fn connect(mock: &Mock) -> Arc<InstantAsync> {
    let cfg = ConnectionConfig::admin("app", "tok").with_ws_uri(&mock.url());
    let client = InstantAsync::new(cfg).await;
    Arc::new(client.expect("connect to the fake server"))
}

async fn next<S: Stream + Unpin>(stream: &mut S) -> S::Item {
    tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("a value within 5 s")
        .expect("an open stream")
}

/// What each peer in the room says, in a stable order. The keys are session ids, new on every run.
fn said(presence: &Value) -> Vec<Value> {
    let peers = presence.as_object().expect("peers by session id");
    let mut said: Vec<Value> = peers.values().map(|peer| peer["data"].clone()).collect();
    said.sort_by_key(Value::to_string);
    said
}

/// The values `stream` gives until one in which the peers say `want`, in any order.
async fn until_said(stream: &mut PresenceStream, want: &[Value]) -> Vec<Value> {
    let mut want = want.to_vec();
    want.sort_by_key(Value::to_string);
    let mut seen = vec![];
    loop {
        seen.push(next(stream).await);
        if said(&seen[seen.len() - 1]) == want {
            return seen;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_row_written_twice_stays_one_row_whichever_write_is_confirmed_first() {
    let mock = Mock::start(Opts {
        hold_transacts: true,
        ..Opts::default()
    })
    .await;
    let client = connect(&mock).await;
    let mut notes = client.subscribe(&json!({"notes": {}})).await;
    let first = next(&mut notes).await.expect("a result");
    assert_eq!(first["notes"], json!([]));

    let step =
        |field: &str, value: Value| json!(["add-triple", "r1", attr_id("notes", field), value]);
    let row = json!({"id": "r1", "title": "one row", "status": "ready", "n": 3});
    let steps: Vec<Value> = ["id", "title", "status", "n"]
        .iter()
        .map(|field| step(field, row[*field].clone()))
        .collect();
    let reversed: Vec<Value> = steps.iter().rev().cloned().collect();

    let mut writes = vec![];
    for (sent, steps) in [steps, reversed].into_iter().enumerate() {
        let writer = client.clone();
        writes.push(tokio::spawn(
            async move { writer.transact(&json!(steps)).await },
        ));
        let server = mock.clone();
        let arrived = wait_until(5000, || server.frames_with_op("transact").len() > sent).await;
        assert!(arrived.is_some(), "write {sent} reached the server");
    }

    // The second write is confirmed first, then the server's own copy of the row arrives.
    for (idx, write) in writes.into_iter().enumerate().rev() {
        mock.send(Ctl::ReplyTransact { idx, ok: true });
        let confirmed = tokio::time::timeout(Duration::from_secs(5), write).await;
        let confirmed = confirmed.expect("an answer").expect("the writer's task");
        assert!(
            confirmed.expect("confirmed").is_some(),
            "write {idx} has a tx id"
        );
    }
    mock.put(
        "notes",
        "r1",
        json!({"title": "one row", "status": "ready", "n": 3}),
    );
    mock.put("notes", "r2", json!({"title": "the server's last word"}));
    mock.send(Ctl::RefreshWithTx {
        only: vec!["notes".into()],
        tx_id: 1_000,
    });

    loop {
        let view = next(&mut notes).await.expect("a result");
        let rows = view["notes"].as_array().expect("rows");
        let ours: Vec<&Value> = rows.iter().filter(|r| r["id"] == "r1").collect();
        assert_eq!(ours, [&row], "one row, the same in every view: {view}");
        if row_ids(&view, "notes") == ["r1", "r2"] {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_peer_has_the_rooms_state_at_once_and_follows_each_change() {
    let mock = Mock::start(Opts {
        shared_rooms: true,
        ..Opts::default()
    })
    .await;
    let (leader, follower) = (connect(&mock).await, connect(&mock).await);
    let playing = json!({"state": "playing", "fromMs": 4_000, "startedAtMs": 1_700_000_000_000_i64, "muted": false});
    let paused = json!({"state": "paused", "atMs": 9_500, "muted": true});
    let listening = json!({"state": "listening"});

    let mut leads = leader
        .join_room_with_presence("player", ROOM, Some(playing.clone()))
        .await;
    assert_eq!(said(&next(&mut leads).await), [playing.clone()]);

    let mut follows = follower
        .join_room_with_presence("player", ROOM, Some(listening.clone()))
        .await;
    let seen = until_said(&mut follows, &[playing, listening.clone()]).await;
    assert_eq!(seen.len(), 1, "all there in the first value: {seen:?}");
    let leads_view = until_said(&mut leads, &said(&seen[0])).await;
    assert_eq!(
        leads_view.last(),
        seen.last(),
        "both peers hold the same room"
    );

    // `fromMs` and `startedAtMs` go with the state they belonged to.
    leader.publish_presence("player", ROOM, &paused).await;
    let seen = until_said(&mut follows, &[paused.clone(), listening.clone()]).await;
    assert_eq!(seen.len(), 1, "one change, one value: {seen:?}");
    assert_eq!(
        follower.get_presence("player", ROOM).await.as_ref(),
        seen.last(),
        "a read gives what the stream gave"
    );

    // A burst: values may be skipped on the way, but the room never goes back, and ends at the last.
    let at = |n: i64| json!({"state": "paused", "atMs": n, "muted": true});
    for n in 1..=50 {
        leader.publish_presence("player", ROOM, &at(n)).await;
    }
    let seen = until_said(&mut follows, &[at(50), listening.clone()]).await;
    let moments: Vec<i64> = seen
        .iter()
        .flat_map(|view| said(view))
        .filter_map(|peer| peer["atMs"].as_i64())
        .collect();
    assert!(
        moments.is_sorted(),
        "never back to an older state: {moments:?}"
    );

    leader.leave_room("player", ROOM).await;
    until_said(&mut follows, &[listening]).await;
}
