//! A silent push note, taken in ([`crate::push`]). Nothing is yet.

use super::Reactor;
use crate::error::Result;
use crate::push::{PushMark, PushOutcome};

impl Reactor {
    /// Take in a push note as it was delivered: the payload's JSON, whole.
    /// `received_at_ms` is when it was, in milliseconds since 1970; the
    /// store's clock says so otherwise.
    pub async fn apply_push_delta(&self, _payload: &[u8], _received_at_ms: Option<i64>) -> PushOutcome {
        PushOutcome::Failed { reason: "not yet".to_owned() }
    }

    /// What the device keeps of each row a note named, by entity and id.
    pub async fn push_marks(&self) -> Result<Vec<PushMark>> {
        Ok(Vec::new())
    }
}
