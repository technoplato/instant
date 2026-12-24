//! Telling whoever listens, and keeping nothing for one that never comes.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

/// Tells one listener each thing once, in its order, from when it asks to
/// listen. What is told while nobody listens is let go of: a client runs for
/// days, and what it kept for a listener that never came would only grow.
pub(crate) struct Listener<T>(Arc<Mutex<Option<UnboundedSender<T>>>>);

impl<T> Listener<T> {
    /// Everything told from here on. `None` while another listens.
    pub(crate) fn listen(&self) -> Option<UnboundedReceiver<T>> {
        let mut listens = self.lock();
        if listens.as_ref().is_some_and(|listener| !listener.is_closed()) {
            return None;
        }
        let (tell, told) = unbounded_channel();
        *listens = Some(tell);
        Some(told)
    }

    pub(crate) fn tell(&self, what: T) {
        if let Some(listener) = &*self.lock() {
            let _ = listener.send(what);
        }
    }

    /// Somebody has asked to listen, and may have gone since.
    pub(crate) fn had_one(&self) -> bool {
        self.lock().is_some()
    }

    pub(crate) fn is_there(&self) -> bool {
        self.lock().as_ref().is_some_and(|listener| !listener.is_closed())
    }

    /// Returns when whoever listens now has gone.
    pub(crate) async fn left(&self) {
        let listener = self.lock().clone();
        if let Some(listener) = listener {
            listener.closed().await;
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<UnboundedSender<T>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T> Clone for Listener<T> {
    fn clone(&self) -> Self {
        Listener(self.0.clone())
    }
}

impl<T> Default for Listener<T> {
    fn default() -> Self {
        Listener(Arc::default())
    }
}
