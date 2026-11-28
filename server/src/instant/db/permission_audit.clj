(ns instant.db.permission-audit
  "Bounded, privacy-safe in-memory audit store for server-side permission
   denials and hidden-row query diagnostics.

   Stores only structural metadata (app-id, kind, entity-type, action, rule
   label/expression, auth-user-id, count, timestamp-ms). Never stores row
   contents, user emails, tokens, or query literal values."
  (:require
   [clojure.string :as string])
  (:import
   (clojure.lang PersistentQueue)))

(def ^:dynamic *max-events-per-app* 500)
(def ^:dynamic *max-apps* 1000)

(def default-limit 100)
(def max-limit 500)

(def ^:private max-rule-length 1024)

(def valid-kinds
  #{"write-denied" "query-rows-hidden"})

(def ^:private valid-actions
  #{"view" "create" "update" "delete" "link" "unlink"})

(defonce ^:private store*
  (atom {:seq 0
         :apps {}}))

(defn- coerce-id-str
  "Accepts only a UUID or a non-blank string, returning its trimmed string
   representation. Rejects blank strings and arbitrary maps/collections so
   structured values are never stringified into audit records."
  [v]
  (cond
    (uuid? v)
    (str v)

    (string? v)
    (let [trimmed (string/trim v)]
      (when-not (string/blank? trimmed)
        trimmed))

    :else
    nil))

(defn normalize-action
  "Coerces a permission action keyword/string into the closed set of audit
   actions. Maps `:restore` to `\"update\"`."
  [action]
  (when (or (string? action) (keyword? action))
    (let [s (name action)
          s (if (= "restore" s) "update" s)]
      (when (contains? valid-actions s)
        s))))

(defn sanitize-rule
  "Extracts a privacy-safe rule expression/label string or nil. Never
   stringifies arbitrary maps or row data."
  [rule]
  (cond
    (string? rule)
    (let [trimmed (string/trim rule)]
      (when-not (string/blank? trimmed)
        (if (> (count trimmed) max-rule-length)
          (subs trimmed 0 max-rule-length)
          trimmed)))

    (boolean? rule)
    (str rule)

    (keyword? rule)
    (name rule)

    :else
    nil))

(defn- sanitize-event
  [{:keys [id app-id kind entity-type action rule auth-user-id count timestamp-ms]}]
  (let [app-id-str (coerce-id-str app-id)
        id-str (if (nil? id)
                 (str (random-uuid))
                 (coerce-id-str id))
        auth-user-id-str (when (some? auth-user-id)
                           (coerce-id-str auth-user-id))
        auth-user-id-valid? (or (nil? auth-user-id)
                                (some? auth-user-id-str))
        kind-str (when (or (string? kind) (keyword? kind))
                   (name kind))
        entity-type-str (when (or (string? entity-type) (keyword? entity-type))
                          (let [s (string/trim (name entity-type))]
                            (when-not (string/blank? s) s)))
        action-str (normalize-action action)
        cnt (when (and (integer? count) (pos? count))
              (long count))
        ts (long (if (and (integer? timestamp-ms) (not (neg? timestamp-ms)))
                   timestamp-ms
                   (System/currentTimeMillis)))]
    (when (and app-id-str
               id-str
               auth-user-id-valid?
               (contains? valid-kinds kind-str)
               entity-type-str
               action-str
               cnt)
      {:id id-str
       :app-id app-id-str
       :kind kind-str
       :entity-type entity-type-str
       :action action-str
       :rule (sanitize-rule rule)
       :auth-user-id auth-user-id-str
       :count cnt
       :timestamp-ms ts})))

(defn- append-bounded [^PersistentQueue q item max-len]
  (let [q' (conj (or q PersistentQueue/EMPTY) item)]
    (loop [cur q']
      (if (> (count cur) max-len)
        (recur (pop cur))
        cur))))

(defn- evict-lru-apps [apps max-apps]
  (loop [m apps]
    (if (> (count m) max-apps)
      (let [oldest-key (key (apply min-key (comp :touched-seq val) m))]
        (recur (dissoc m oldest-key)))
      m)))

(defn record-event!
  "Records a sanitized permission audit event for `:app-id` in the bounded
   in-memory ring buffer. Returns the recorded event map, or nil if invalid or
   non-positive `:count`."
  [raw-event]
  (when-let [event (sanitize-event raw-event)]
    (let [app-id (:app-id event)
          max-per-app (max 1 (long *max-events-per-app*))
          max-apps (max 1 (long *max-apps*))]
      (swap! store*
             (fn [{:keys [seq apps]}]
               (let [next-seq (inc (long seq))
                     prev-entry (get apps app-id)
                     next-events (append-bounded (:events prev-entry) event max-per-app)
                     next-apps (-> apps
                                   (assoc app-id {:events next-events
                                                  :touched-seq next-seq})
                                   (evict-lru-apps max-apps))]
                 {:seq next-seq
                  :apps next-apps})))
      event)))

(defn list-events
  "Lists recent permission audit events for `app-id`, newest first.
   Supports optional `:limit` (default 100, max 500), `:since-ms`, `:kind`,
   and `:entity-type`."
  ([app-id]
   (list-events app-id nil))
  ([app-id {:keys [limit since-ms kind entity-type]}]
   (let [app-id-str (coerce-id-str app-id)
         eff-limit (-> (or limit default-limit)
                       long
                       (max 1)
                       (min max-limit))
         kind-str (when (or (string? kind) (keyword? kind))
                    (name kind))
         etype-str (when (or (string? entity-type) (keyword? entity-type))
                     (name entity-type))
         since (when (some? since-ms) (long since-ms))
         events (when app-id-str
                  (some-> @store* :apps (get app-id-str) :events))]
     (if-not (seq events)
       []
       (->> (rseq (vec events))
            (filter (fn [ev]
                      (and (or (nil? since) (>= (:timestamp-ms ev) since))
                           (or (nil? kind-str) (= (:kind ev) kind-str))
                           (or (nil? etype-str) (= (:entity-type ev) etype-str)))))
            (take eff-limit)
            vec)))))

(defn clear-app!
  "Removes all stored permission audit events for `app-id`."
  [app-id]
  (when-let [app-id-str (coerce-id-str app-id)]
    (swap! store* update :apps dissoc app-id-str))
  nil)

(defn clear-all!
  "Clears all stored permission audit events across all apps (for tests)."
  []
  (reset! store* {:seq 0 :apps {}})
  nil)
