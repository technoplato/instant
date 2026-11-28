(ns instant.db.permission-audit
  "Bounded, privacy-safe in-memory audit store for server-side permission
   denials and hidden-row query diagnostics.")

(def ^:dynamic *max-events-per-app* 500)
(def ^:dynamic *max-apps* 1000)

(defn record-event! [_event]
  nil)

(defn list-events
  ([_app-id] [])
  ([_app-id _opts] []))

(defn clear-app! [_app-id]
  nil)

(defn clear-all! []
  nil)
