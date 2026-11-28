(ns instant.db.permission-audit-test
  (:require
   [clojure.core.async :as a]
   [clojure.string :as string]
   [clojure.test :refer [deftest is testing]]
   [instant.config :as config]
   [instant.core :as core]
   [instant.db.datalog :as d]
   [instant.db.instaql :as iq]
   [instant.db.model.attr :as attr-model]
   [instant.db.permission-audit :as permission-audit]
   [instant.db.permissioned-transaction :as permissioned-tx]
   [instant.fixtures :refer [with-empty-app]]
   [instant.flags :as flags]
   [instant.grouped-queue :as grouped-queue]
   [instant.isn :as isn]
   [instant.jdbc.aurora :as aurora]
   [instant.lib.ring.websocket :as ws]
   [instant.model.app-user :as app-user-model]
   [instant.model.app-user-refresh-token :as refresh-token-model]
   [instant.model.rule :as rule-model]
   [instant.reactive.ephemeral :as eph]
   [instant.reactive.receive-queue :as receive-queue]
   [instant.reactive.session :as session]
   [instant.reactive.store :as rs]
   [instant.util.async :as ua]
   [instant.util.exception :as ex]
   [instant.util.instaql :refer [instaql-nodes->object-tree]]
   [instant.util.json :refer [->json <-json]]
   [instant.util.test :as test-util]
   [instant.util.tracer :as tracer])
  (:import
   (java.io ByteArrayInputStream)))

(def ^:private expected-event-keys
  #{:id :app-id :kind :entity-type :action :rule :auth-user-id :count :timestamp-ms})

(defn- http-req
  [{:keys [method uri headers query-string body]}]
  (with-redefs [tracer/*silence-exceptions?* (atom true)]
    (let [req (cond-> {:request-method method
                       :uri uri
                       :headers (merge {"content-type" "application/json"} headers)}
                query-string (assoc :query-string query-string)
                body (assoc :body (ByteArrayInputStream.
                                   (.getBytes ^String (->json body) "UTF-8"))))
          resp ((core/handler) req)]
      (update resp :body (fn [b]
                           (if (string? b)
                             (<-json b true)
                             b))))))

(defn- with-test-sockets [f]
  (let [store (rs/init)
        _ (eph/init-store store)
        receive-q (grouped-queue/start
                   {:ctx {:store store}
                    :group-key-fn session/group-key
                    :combine-fn session/combine
                    :process-fn #(session/straight-jacket-process-receive-q-event store %2 %3)
                    :max-workers 1})
        make-socket (fn []
                      {:id (random-uuid)
                       :ws-conn (a/chan 100)
                       :receive-q receive-q
                       :ping-job (future)
                       :pending-handlers (session/create-pending-handlers)})
        socket-1 (make-socket)
        socket-2 (make-socket)
        read-msg (fn [{:keys [ws-conn id]}]
                   (let [ret (ua/<!!-timeout ws-conn)]
                     (if (= :timeout ret)
                       (throw (ex-info "Timed out waiting for ws response" {:id id}))
                       (dissoc ret :client-event-id :trace-id))))
        send-msg (fn [socket msg]
                   (session/handle-receive store (rs/session store (:id socket)) msg {}))
        blocking-send (fn [expected-op socket msg]
                        (send-msg socket msg)
                        (let [ret (read-msg socket)]
                          (is (= expected-op (:op ret)))
                          ret))]
    (session/on-open store socket-1)
    (session/on-open store socket-2)
    (binding [config/*env* :test]
      (with-redefs [receive-queue/receive-q receive-q
                    ws/send-json! (fn [_app-id msg fake-ws-conn]
                                    (a/put! fake-ws-conn msg))]
        (try
          (f {:store store
              :socket-1 socket-1
              :socket-2 socket-2
              :read-msg read-msg
              :send-msg send-msg
              :blocking-send blocking-send})
          (finally
            (session/on-close store socket-1)
            (session/on-close store socket-2)
            (grouped-queue/stop receive-q)))))))

(deftest ring-buffer-and-privacy-sanitization-test
  (let [app-a (random-uuid)
        app-b (random-uuid)
        user-id (random-uuid)]
    (try
      (permission-audit/clear-app! app-a)
      (permission-audit/clear-app! app-b)

      (testing "strict event schema strips extra sensitive fields and ignores non-positive counts"
        (is (nil? (permission-audit/record-event!
                   {:app-id app-a
                    :kind "query-rows-hidden"
                    :entity-type "todos"
                    :action "view"
                    :count 0})))
        (let [recorded (permission-audit/record-event!
                        {:app-id app-a
                         :kind "write-denied"
                         :entity-type "todos"
                         :action :create
                         :rule "auth.id == data.ownerId"
                         :auth-user-id user-id
                         :count 1
                         :timestamp-ms 1000
                         :data {"title" "SECRET_ROW_VALUE"}
                         :email "private@example.invalid"
                         :token "secret-bearer-token"})]
          (is (some? recorded))
          (is (= expected-event-keys (set (keys recorded))))
          (is (uuid? (some-> (:id recorded) parse-uuid)))
          (is (= (str app-a) (:app-id recorded)))
          (is (= "write-denied" (:kind recorded)))
          (is (= "todos" (:entity-type recorded)))
          (is (= "create" (:action recorded)))
          (is (= "auth.id == data.ownerId" (:rule recorded)))
          (is (= (str user-id) (:auth-user-id recorded)))
          (is (= 1 (:count recorded)))
          (is (= 1000 (:timestamp-ms recorded)))
          (let [serialized (pr-str recorded)]
            (is (not (string/includes? serialized "SECRET_ROW_VALUE")))
            (is (not (string/includes? serialized "private@example.invalid")))
            (is (not (string/includes? serialized "secret-bearer-token"))))))

      (testing "per-app ring buffer evicts oldest events past 500"
        (permission-audit/clear-app! app-a)
        (doseq [i (range 1 526)]
          (permission-audit/record-event!
           {:app-id app-a
            :kind "query-rows-hidden"
            :entity-type "todos"
            :action "view"
            :rule "false"
            :auth-user-id nil
            :count i
            :timestamp-ms (+ 10000 i)}))
        (let [all-events (permission-audit/list-events app-a {:limit 500})
              default-events (permission-audit/list-events app-a)
              clamped-events (permission-audit/list-events app-a {:limit 999})]
          (is (= 500 (count all-events)))
          (is (= 100 (count default-events)))
          (is (= 500 (count clamped-events)))
          ;; Newest first: 525 down to 26 (oldest 1..25 evicted)
          (is (= 525 (:count (first all-events))))
          (is (= 26 (:count (last all-events))))))

      (testing "bounded app map evicts least-recently-used app"
        (binding [permission-audit/*max-apps* 3]
          (let [apps (repeatedly 4 random-uuid)]
            (try
              (permission-audit/clear-all!)
              (doseq [[idx a] (map-indexed vector apps)]
                (permission-audit/record-event!
                 {:app-id a
                  :kind "write-denied"
                  :entity-type "items"
                  :action "update"
                  :rule "false"
                  :count (inc idx)
                  :timestamp-ms (+ 20000 idx)}))
              ;; First app was evicted when 4th was inserted
              (is (empty? (permission-audit/list-events (first apps))))
              (doseq [a (rest apps)]
                (is (= 1 (count (permission-audit/list-events a)))))
              (finally
                (doseq [a apps]
                  (permission-audit/clear-app! a)))))))

      (testing "filtering by since-ms, kind, entity-type, and clear-app! isolation"
        (permission-audit/clear-app! app-a)
        (permission-audit/clear-app! app-b)
        (permission-audit/record-event!
         {:app-id app-a :kind "write-denied" :entity-type "todos" :action "create" :rule "false" :count 1 :timestamp-ms 1700000001100})
        (permission-audit/record-event!
         {:app-id app-a :kind "query-rows-hidden" :entity-type "notes" :action "view" :rule "false" :count 4 :timestamp-ms 1700000002200})
        (permission-audit/record-event!
         {:app-id app-a :kind "write-denied" :entity-type "notes" :action "delete" :rule "false" :count 1 :timestamp-ms 1700000003300})
        (permission-audit/record-event!
         {:app-id app-b :kind "write-denied" :entity-type "todos" :action "create" :rule "false" :count 1 :timestamp-ms 1700000003300})
        (is (= 2 (count (permission-audit/list-events app-a {:since-ms 1700000002200}))))
        (is (= 2 (count (permission-audit/list-events app-a {:kind "write-denied"}))))
        (is (= 2 (count (permission-audit/list-events app-a {:entity-type "notes"}))))
        (is (= 1 (count (permission-audit/list-events app-a {:kind "write-denied" :entity-type "notes" :since-ms 1700000002500}))))
        (permission-audit/clear-app! app-a)
        (is (empty? (permission-audit/list-events app-a)))
        (is (= 1 (count (permission-audit/list-events app-b)))))

      (testing "sanitize-event rejects blank app-id and non-string/non-UUID map values"
        (permission-audit/clear-app! app-a)
        (is (nil? (permission-audit/record-event!
                   {:app-id ""
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:app-id "   "
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:app-id {:secret "leaked-app"}
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:id {:secret "leaked-id"}
                    :app-id app-a
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:id "   "
                    :app-id app-a
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:app-id app-a
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :auth-user-id {:email "leaked@example.invalid"}
                    :count 1})))
        (is (nil? (permission-audit/record-event!
                   {:app-id app-a
                    :kind "write-denied"
                    :entity-type "todos"
                    :action "create"
                    :auth-user-id "   "
                    :count 1})))
        (is (empty? (permission-audit/list-events app-a)))
        (let [custom-id (random-uuid)
              valid (permission-audit/record-event!
                     {:id custom-id
                      :app-id (str app-a)
                      :kind "write-denied"
                      :entity-type "todos"
                      :action "create"
                      :auth-user-id (str user-id)
                      :count 1})]
          (is (some? valid))
          (is (= (str custom-id) (:id valid)))
          (is (= (str app-a) (:app-id valid)))
          (is (= (str user-id) (:auth-user-id valid)))))
      (finally
        (permission-audit/clear-app! app-a)
        (permission-audit/clear-app! app-b)))))

(deftest refused-write-records-audit-event-test
  (with-empty-app
    (fn [{app-id :id make-ctx :make-ctx}]
      (try
        (permission-audit/clear-app! app-id)
        (let [attr->id (test-util/make-attrs
                        app-id
                        [[:todos/id :unique?]
                         [:todos/title]
                         [:todos/ownerId]
                         [[:todos/tag :tags/todos] :many]
                         [:tags/id :unique?]
                         [:tags/label]])
              owner-id (random-uuid)
              other-id (random-uuid)
              existing-todo-id (random-uuid)
              linked-todo-id (random-uuid)
              tag-id (random-uuid)
              secret-title "TOP_SECRET_WRITE_VALUE_999"]
          ;; Seed initial entities as admin (should record 0 audit events)
          (permissioned-tx/transact!
           (make-ctx {:admin? true})
           [[:add-triple existing-todo-id (:todos/id attr->id) existing-todo-id]
            [:add-triple existing-todo-id (:todos/title attr->id) "seed"]
            [:add-triple existing-todo-id (:todos/ownerId attr->id) (str owner-id)]
            [:add-triple linked-todo-id (:todos/id attr->id) linked-todo-id]
            [:add-triple linked-todo-id (:todos/title attr->id) "linked-seed"]
            [:add-triple linked-todo-id (:todos/ownerId attr->id) (str owner-id)]
            [:add-triple tag-id (:tags/id attr->id) tag-id]
            [:add-triple tag-id (:tags/label attr->id) "urgent"]
            [:add-triple linked-todo-id (:todos/tag attr->id) tag-id]])
          (is (empty? (permission-audit/list-events app-id)))

          (rule-model/put!
           {:app-id app-id
            :code {"todos" {"allow" {"create" "auth.id == data.ownerId"
                                     "update" "false"
                                     "delete" "auth.id == data.ownerId"
                                     "link" {"tag" "false"}
                                     "unlink" {"tag" "false"}}}}})

          (testing "refused create throws permission-denied and records write-denied without row contents"
            (let [new-id (random-uuid)
                  err (test-util/perm-err?
                       (permissioned-tx/transact!
                        (make-ctx {:current-user {:id other-id
                                                  :email "other@example.invalid"}})
                        [[:add-triple new-id (:todos/id attr->id) new-id]
                         [:add-triple new-id (:todos/title attr->id) secret-title]
                         [:add-triple new-id (:todos/ownerId attr->id) (str owner-id)]]))
                  events (permission-audit/list-events app-id)]
              (is (some? err))
              (is (= {:input ["todos" :object] :expected :perms-pass?}
                     (::ex/hint (ex-data err))))
              (is (= 1 (count events)))
              (let [ev (first events)]
                (is (= expected-event-keys (set (keys ev))))
                (is (= (str app-id) (:app-id ev)))
                (is (= "write-denied" (:kind ev)))
                (is (= "todos" (:entity-type ev)))
                (is (= "create" (:action ev)))
                (is (= "auth.id == data.ownerId" (:rule ev)))
                (is (= (str other-id) (:auth-user-id ev)))
                (is (= 1 (:count ev)))
                (is (pos-int? (:timestamp-ms ev)))
                (is (not (string/includes? (pr-str ev) secret-title)))
                (is (not (string/includes? (pr-str ev) "other@example.invalid"))))))

          (testing "refused update by anonymous user records auth-user-id nil"
            (permission-audit/clear-app! app-id)
            (is (test-util/perm-err?
                 (permissioned-tx/transact!
                  (make-ctx {:current-user nil})
                  [[:add-triple existing-todo-id (:todos/title attr->id) secret-title]])))
            (let [[ev :as events] (permission-audit/list-events app-id)]
              (is (= 1 (count events)))
              (is (= "write-denied" (:kind ev)))
              (is (= "todos" (:entity-type ev)))
              (is (= "update" (:action ev)))
              (is (= "false" (:rule ev)))
              (is (nil? (:auth-user-id ev)))
              (is (= 1 (:count ev)))
              (is (not (string/includes? (pr-str ev) secret-title)))))

          (testing "refused delete records delete action"
            (permission-audit/clear-app! app-id)
            (is (test-util/perm-err?
                 (permissioned-tx/transact!
                  (make-ctx {:current-user {:id other-id}})
                  [[:delete-entity existing-todo-id "todos"]])))
            (let [[ev :as events] (permission-audit/list-events app-id)]
              (is (= 1 (count events)))
              (is (= "write-denied" (:kind ev)))
              (is (= "todos" (:entity-type ev)))
              (is (= "delete" (:action ev)))
              (is (= "auth.id == data.ownerId" (:rule ev)))
              (is (= (str other-id) (:auth-user-id ev)))))

          (testing "refused link and unlink record link/unlink actions"
            (permission-audit/clear-app! app-id)
            (is (test-util/perm-err?
                 (permissioned-tx/transact!
                  (make-ctx {:current-user {:id owner-id}})
                  [[:add-triple existing-todo-id (:todos/tag attr->id) tag-id]])))
            (is (test-util/perm-err?
                 (permissioned-tx/transact!
                  (make-ctx {:current-user {:id owner-id}})
                  [[:retract-triple linked-todo-id (:todos/tag attr->id) tag-id]])))
            (let [events (permission-audit/list-events app-id)]
              (is (= 2 (count events)))
              (is (= ["unlink" "link"] (mapv :action events)))
              (is (every? #(= "todos" (:entity-type %)) events))
              (is (every? #(= "false" (:rule %)) events))))

          (testing "allowed write and admin-check dry-run record 0 events"
            (permission-audit/clear-app! app-id)
            (let [ok-id (random-uuid)]
              (permissioned-tx/transact!
               (make-ctx {:current-user {:id owner-id}})
               [[:add-triple ok-id (:todos/id attr->id) ok-id]
                [:add-triple ok-id (:todos/title attr->id) "allowed"]
                [:add-triple ok-id (:todos/ownerId attr->id) (str owner-id)]]))
            (permissioned-tx/transact!
             (make-ctx {:current-user {:id other-id}
                        :admin-check? true
                        :admin-dry-run? true})
             [[:add-triple existing-todo-id (:todos/title attr->id) "dry-run"]])
            (is (empty? (permission-audit/list-events app-id)))))
        (finally
          (permission-audit/clear-app! app-id))))))

(deftest hidden-row-query-records-audit-event-test
  (with-empty-app
    (fn [{app-id :id make-ctx :make-ctx}]
      (try
        (permission-audit/clear-app! app-id)
        (let [attr->id (test-util/make-attrs
                        app-id
                        [[:todos/id :unique?]
                         [:todos/title]
                         [:todos/ownerId]
                         [:notes/id :unique?]
                         [:notes/body]
                         [:notes/ownerId]])
              owner-id (random-uuid)
              other-id (random-uuid)
              secret-body "PRIVATE_QUERY_ROW_PAYLOAD_42"
              seed-todo (fn [owner title]
                          (let [eid (random-uuid)]
                            [[:add-triple eid (:todos/id attr->id) eid]
                             [:add-triple eid (:todos/title attr->id) title]
                             [:add-triple eid (:todos/ownerId attr->id) (str owner)]]))
              seed-note (fn [owner body]
                          (let [eid (random-uuid)]
                            [[:add-triple eid (:notes/id attr->id) eid]
                             [:add-triple eid (:notes/body attr->id) body]
                             [:add-triple eid (:notes/ownerId attr->id) (str owner)]]))]
          (permissioned-tx/transact!
           (make-ctx {:admin? true})
           (vec (concat
                 (seed-todo owner-id "mine-1")
                 (seed-todo owner-id "mine-2")
                 (seed-todo other-id secret-body)
                 (seed-todo other-id secret-body)
                 (seed-todo other-id secret-body)
                 (seed-note owner-id "my-note")
                 (seed-note other-id secret-body)
                 (seed-note other-id secret-body))))
          (rule-model/put!
           {:app-id app-id
            :code {"todos" {"allow" {"view" "auth.id == data.ownerId"}}
                   "notes" {"allow" {"view" "auth.id == data.ownerId"}}}})
          (permission-audit/clear-app! app-id)

          (testing "query where view rule hides 3 todos records one query-rows-hidden event"
            (let [ctx (make-ctx {:db {:conn-pool (aurora/conn-pool :read)}
                                 :current-user {:id owner-id
                                                :email "owner@example.invalid"}})
                  nodes (iq/permissioned-query ctx {:todos {}})
                  tree (instaql-nodes->object-tree ctx nodes)
                  events (permission-audit/list-events app-id)]
              (is (= 2 (count (get tree "todos"))))
              (is (= 1 (count events)))
              (let [ev (first events)]
                (is (= expected-event-keys (set (keys ev))))
                (is (= (str app-id) (:app-id ev)))
                (is (= "query-rows-hidden" (:kind ev)))
                (is (= "todos" (:entity-type ev)))
                (is (= "view" (:action ev)))
                (is (= "auth.id == data.ownerId" (:rule ev)))
                (is (= (str owner-id) (:auth-user-id ev)))
                (is (= 3 (:count ev)))
                (is (pos-int? (:timestamp-ms ev)))
                (is (not (string/includes? (pr-str ev) secret-body)))
                (is (not (string/includes? (pr-str ev) "owner@example.invalid"))))))

          (testing "multi-entity query records one event per entity type with hidden rows"
            (permission-audit/clear-app! app-id)
            (let [ctx (make-ctx {:db {:conn-pool (aurora/conn-pool :read)}
                                 :current-user {:id owner-id}})
                  _ (iq/permissioned-query ctx {:todos {} :notes {}})
                  events (permission-audit/list-events app-id)
                  by-etype (into {} (map (juxt :entity-type :count) events))]
              (is (= 2 (count events)))
              (is (= {"todos" 3 "notes" 2} by-etype))))

          (testing "query where all rows pass records 0 events"
            (permission-audit/clear-app! app-id)
            (let [ctx (make-ctx {:db {:conn-pool (aurora/conn-pool :read)}
                                 :current-user {:id owner-id}})
                  nodes (iq/permissioned-query ctx {:todos {:$ {:where {:ownerId (str owner-id)}}}})
                  tree (instaql-nodes->object-tree ctx nodes)]
              (is (= 2 (count (get tree "todos"))))
              (is (empty? (permission-audit/list-events app-id)))))

          (testing "admin query bypasses rules and records 0 events"
            (permission-audit/clear-app! app-id)
            (let [ctx (make-ctx {:db {:conn-pool (aurora/conn-pool :read)}
                                 :admin? true})
                  nodes (iq/permissioned-query ctx {:todos {}})
                  tree (instaql-nodes->object-tree ctx nodes)]
              (is (= 5 (count (get tree "todos"))))
              (is (empty? (permission-audit/list-events app-id)))))

          (testing "permissioned-query-check sandbox does not pollute audit store"
            (permission-audit/clear-app! app-id)
            (let [ctx (make-ctx {:db {:conn-pool (aurora/conn-pool :read)}
                                 :current-user {:id owner-id}})]
              (iq/permissioned-query-check ctx {:todos {}} nil)
              (is (empty? (permission-audit/list-events app-id))))))
        (finally
          (permission-audit/clear-app! app-id))))))

(deftest admin-permission-events-route-test
  (with-empty-app
    (fn [{app-a-id :id token-a :admin-token}]
      (with-empty-app
        (fn [{app-b-id :id token-b :admin-token}]
          (try
            (permission-audit/clear-app! app-a-id)
            (permission-audit/clear-app! app-b-id)
            (permission-audit/record-event!
             {:app-id app-a-id :kind "write-denied" :entity-type "todos" :action "create" :rule "false" :count 1 :timestamp-ms 1700000001100})
            (permission-audit/record-event!
             {:app-id app-a-id :kind "query-rows-hidden" :entity-type "todos" :action "view" :rule "auth.id == data.ownerId" :count 3 :timestamp-ms 1700000002200})
            (permission-audit/record-event!
             {:app-id app-a-id :kind "write-denied" :entity-type "notes" :action "delete" :rule "false" :count 1 :timestamp-ms 1700000003300})
            (permission-audit/record-event!
             {:app-id app-b-id :kind "write-denied" :entity-type "secrets" :action "update" :rule "false" :count 1 :timestamp-ms 1700000004400})

            (testing "unauthenticated requests are rejected with 401"
              (let [no-auth (http-req {:method :get
                                       :uri "/admin/permission-events"
                                       :headers {"app-id" (str app-a-id)}})
                    bad-auth (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :headers {"app-id" (str app-a-id)
                                                  "authorization" "Basic invalid"}})]
                (is (= 401 (:status no-auth)))
                (is (= 401 (:status bad-auth)))))

            (testing "wrong-app token and bogus token are rejected with 403"
              (let [cross-app (http-req {:method :get
                                         :uri "/admin/permission-events"
                                         :headers {"app-id" (str app-b-id)
                                                   "authorization" (str "Bearer " token-a)}})
                    bogus-tok (http-req {:method :get
                                         :uri "/admin/permission-events"
                                         :headers {"app-id" (str app-a-id)
                                                   "authorization" (str "Bearer " (random-uuid))}})]
                (is (contains? #{401 403} (:status cross-app)))
                (is (contains? #{401 403} (:status bogus-tok)))))

            (testing "strict cross-app isolation for authenticated admin tokens"
              (let [resp-a (http-req {:method :get
                                      :uri "/admin/permission-events"
                                      :headers {"app-id" (str app-a-id)
                                                "authorization" (str "Bearer " token-a)}})
                    resp-b (http-req {:method :get
                                      :uri "/admin/permission-events"
                                      :headers {"app-id" (str app-b-id)
                                                "authorization" (str "Bearer " token-b)}})]
                (is (= 200 (:status resp-a)))
                (is (= 3 (count (get-in resp-a [:body :events]))))
                (is (every? #(= (str app-a-id) (:app-id %)) (get-in resp-a [:body :events])))
                (is (= 200 (:status resp-b)))
                (is (= 1 (count (get-in resp-b [:body :events]))))
                (is (= "secrets" (-> resp-b :body :events first :entity-type)))))

            (testing "query params limit, since_ms, kind, entity_type filter properly"
              (let [by-limit (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :query-string "limit=2"
                                        :headers {"app-id" (str app-a-id)
                                                  "authorization" (str "Bearer " token-a)}})
                    by-since (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :query-string "since_ms=1700000002200"
                                        :headers {"app-id" (str app-a-id)
                                                  "authorization" (str "Bearer " token-a)}})
                    by-kind (http-req {:method :get
                                       :uri "/admin/permission-events"
                                       :query-string "kind=query-rows-hidden"
                                       :headers {"app-id" (str app-a-id)
                                                 "authorization" (str "Bearer " token-a)}})
                    by-etype (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :query-string "entity_type=notes&kind=write-denied"
                                        :headers {"app-id" (str app-a-id)
                                                  "authorization" (str "Bearer " token-a)}})
                    bad-limit (http-req {:method :get
                                         :uri "/admin/permission-events"
                                         :query-string "limit=0"
                                         :headers {"app-id" (str app-a-id)
                                                   "authorization" (str "Bearer " token-a)}})]
                (is (= 200 (:status by-limit)))
                (is (= [1700000003300 1700000002200] (mapv :timestamp-ms (get-in by-limit [:body :events]))))
                (is (= 200 (:status by-since)))
                (is (= 2 (count (get-in by-since [:body :events]))))
                (is (= 200 (:status by-kind)))
                (is (= ["query-rows-hidden"] (mapv :kind (get-in by-kind [:body :events]))))
                (is (= 200 (:status by-etype)))
                (is (= ["notes"] (mapv :entity-type (get-in by-etype [:body :events]))))
                (is (= 400 (:status bad-limit)))))

            (testing "JWT bearer token is rejected cleanly with 401/403 (never 500)"
              (let [jwt-resp (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :headers {"app-id" (str app-a-id)
                                                  "authorization" "Bearer eyJhbGciOiJIUzI1NiJ9.foo.bar"}})]
                (is (contains? #{401 403} (:status jwt-resp)))))

            (testing "case-insensitive bearer prefix is accepted"
              (let [lower-resp (http-req {:method :get
                                          :uri "/admin/permission-events"
                                          :headers {"app-id" (str app-a-id)
                                                    "authorization" (str "bearer " token-a)}})
                    upper-resp (http-req {:method :get
                                          :uri "/admin/permission-events"
                                          :headers {"app-id" (str app-a-id)
                                                    "authorization" (str "BEARER " token-a)}})]
                (is (= 200 (:status lower-resp)))
                (is (= 3 (count (get-in lower-resp [:body :events]))))
                (is (= 200 (:status upper-resp)))
                (is (= 3 (count (get-in upper-resp [:body :events]))))))

            (testing "unknown kind and duplicate query params are rejected with 400"
              (let [headers {"app-id" (str app-a-id)
                             "authorization" (str "Bearer " token-a)}
                    unknown-kind (http-req {:method :get
                                            :uri "/admin/permission-events"
                                            :query-string "kind=bogus"
                                            :headers headers})
                    dup-kind (http-req {:method :get
                                        :uri "/admin/permission-events"
                                        :query-string "kind=write-denied&kind=query-rows-hidden"
                                        :headers headers})
                    dup-etype (http-req {:method :get
                                         :uri "/admin/permission-events"
                                         :query-string "entity_type=todos&entity_type=notes"
                                         :headers headers})
                    blank-kind (http-req {:method :get
                                          :uri "/admin/permission-events"
                                          :query-string "kind="
                                          :headers headers})
                    blank-etype (http-req {:method :get
                                           :uri "/admin/permission-events"
                                           :query-string "entity_type="
                                           :headers headers})]
                (is (= 400 (:status unknown-kind)))
                (is (= 400 (:status dup-kind)))
                (is (= 400 (:status dup-etype)))
                (is (= 400 (:status blank-kind)))
                (is (= 400 (:status blank-etype)))))
            (finally
              (permission-audit/clear-app! app-a-id)
              (permission-audit/clear-app! app-b-id))))))))

(deftest client-permission-warnings-opt-in-test
  (with-empty-app
    (fn [{app-id :id admin-token :admin-token make-ctx :make-ctx}]
      (with-empty-app
        (fn [{other-app-token :admin-token}]
          (try
            (permission-audit/clear-app! app-id)
            (let [attr->id (test-util/make-attrs
                            app-id
                            [[:todos/id :unique?]
                             [:todos/title]
                             [:todos/ownerId]])
                  owner-id (random-uuid)
                  other-id (random-uuid)
                  refresh-token-id (random-uuid)
                  secret-title "HIDDEN_CLIENT_DIAG_SECRET_VALUE"]
              (app-user-model/create! {:id owner-id
                                       :app-id app-id
                                       :email "owner@example.invalid"})
              (refresh-token-model/create! {:id refresh-token-id
                                            :app-id app-id
                                            :user-id owner-id})
              (let [seed (fn [owner title]
                           (let [eid (random-uuid)]
                             [[:add-triple eid (:todos/id attr->id) eid]
                              [:add-triple eid (:todos/title attr->id) title]
                              [:add-triple eid (:todos/ownerId attr->id) (str owner)]]))]
                (permissioned-tx/transact!
                 (make-ctx {:admin? true})
                 (vec (concat
                       (seed owner-id "visible-todo")
                       (seed other-id secret-title)
                       (seed other-id secret-title)
                       (seed other-id secret-title)))))
              (rule-model/put!
               {:app-id app-id
                :code {"todos" {"allow" {"view" "auth.id == data.ownerId"}}}})

              (testing "unauthenticated and regular WS clients cannot self-enable :permission-warnings by default"
                (permission-audit/clear-app! app-id)
                (with-test-sockets
                  (fn [{:keys [socket-1 socket-2 blocking-send]}]
                    (blocking-send :init-ok socket-1 {:op :init
                                                      :app-id app-id
                                                      :refresh-token refresh-token-id
                                                      :features ["permission-diagnostics"]})
                    (blocking-send :init-ok socket-2 {:op :init
                                                      :app-id app-id
                                                      :features ["permission-diagnostics"]})
                    (let [user-ok (blocking-send :add-query-ok socket-1
                                                 {:op :add-query
                                                  :q {:todos {}}
                                                  :include-permission-diagnostics true})
                          anon-ok (blocking-send :add-query-ok socket-2
                                                 {:op :add-query
                                                  :q {:todos {}}
                                                  :include-permission-diagnostics true})]
                      (is (not (contains? user-ok :permission-warnings)))
                      (is (not (contains? anon-ok :permission-warnings)))
                      ;; Server-side audit recording remains active even when client warnings are suppressed
                      (is (seq (permission-audit/list-events app-id {:kind "query-rows-hidden"})))))))

              (testing "HTTP /runtime/framework/query suppresses :permission-warnings by default"
                (permission-audit/clear-app! app-id)
                (let [body-opt-in (http-req {:method :post
                                             :uri "/runtime/framework/query"
                                             :headers {"app-id" (str app-id)
                                                       "authorization" (str "Bearer " refresh-token-id)}
                                             :body {:query {:todos {}}
                                                    :include-permission-diagnostics true}})
                      header-opt-in (http-req {:method :post
                                               :uri "/runtime/framework/query"
                                               :headers {"app-id" (str app-id)
                                                         "x-instant-permission-diagnostics" "true"}
                                               :body {:query {:todos {}}}})]
                  (is (= 200 (:status body-opt-in)))
                  (is (not (contains? (:body body-opt-in) :permission-warnings)))
                  (is (= 200 (:status header-opt-in)))
                  (is (not (contains? (:body header-opt-in) :permission-warnings)))
                  (is (seq (permission-audit/list-events app-id {:kind "query-rows-hidden"})))))

              (testing "unauthenticated POST /admin/query with as-guest or as-token rejects permission diagnostics with 401/403"
                (let [guest-body (http-req {:method :post
                                            :uri "/admin/query"
                                            :headers {"app-id" (str app-id)
                                                      "as-guest" "true"}
                                            :body {:query {:todos {}}
                                                   :include-permission-diagnostics true}})
                      guest-header (http-req {:method :post
                                              :uri "/admin/query"
                                              :headers {"app-id" (str app-id)
                                                        "as-guest" "true"
                                                        "x-instant-permission-diagnostics" "true"}
                                              :body {:query {:todos {}}}})
                      guest-wrong-token (http-req {:method :post
                                                   :uri "/admin/query"
                                                   :headers {"app-id" (str app-id)
                                                             "as-guest" "true"
                                                             "authorization" (str "Bearer " other-app-token)}
                                                   :body {:query {:todos {}}
                                                          :include-permission-diagnostics true}})
                      guest-jwt (http-req {:method :post
                                           :uri "/admin/query"
                                           :headers {"app-id" (str app-id)
                                                     "as-guest" "true"
                                                     "authorization" "Bearer eyJhbGciOiJIUzI1NiJ9.foo.bar"}
                                           :body {:query {:todos {}}
                                                  :include-permission-diagnostics true}})
                      token-no-admin (http-req {:method :post
                                                :uri "/admin/query"
                                                :headers {"app-id" (str app-id)
                                                          "as-token" (str refresh-token-id)}
                                                :body {:query {:todos {}}
                                                       :include-permission-diagnostics true}})
                      token-user-bearer (http-req {:method :post
                                                   :uri "/admin/query"
                                                   :headers {"app-id" (str app-id)
                                                             "as-token" (str refresh-token-id)
                                                             "authorization" (str "Bearer " refresh-token-id)}
                                                   :body {:query {:todos {}}
                                                          :include-permission-diagnostics true}})
                      guest-normal (http-req {:method :post
                                              :uri "/admin/query"
                                              :headers {"app-id" (str app-id)
                                                        "as-guest" "true"}
                                              :body {:query {:todos {}}}})]
                  (is (contains? #{401 403} (:status guest-body)))
                  (is (contains? #{401 403} (:status guest-header)))
                  (is (contains? #{401 403} (:status guest-wrong-token)))
                  (is (contains? #{401 403} (:status guest-jwt)))
                  (is (contains? #{401 403} (:status token-no-admin)))
                  (is (contains? #{401 403} (:status token-user-bearer)))
                  (is (= 200 (:status guest-normal)))
                  (is (not (contains? (:body guest-normal) :permission-warnings)))))

              (testing "explicit server config flag enables opted-in client diagnostics and defaults to false"
                (let [flag-var (resolve 'instant.config/allow-client-permission-diagnostics?)]
                  (is (some? flag-var))
                  (when flag-var
                    (is (false? (@flag-var)))
                    (with-redefs-fn {flag-var (constantly true)}
                      (fn []
                        (let [default-resp (http-req {:method :post
                                                      :uri "/runtime/framework/query"
                                                      :headers {"app-id" (str app-id)
                                                                "authorization" (str "Bearer " refresh-token-id)}
                                                      :body {:query {:todos {}}}})
                              opt-in-resp (http-req {:method :post
                                                     :uri "/runtime/framework/query"
                                                     :headers {"app-id" (str app-id)
                                                               "authorization" (str "Bearer " refresh-token-id)}
                                                     :body {:query {:todos {}}
                                                            :include-permission-diagnostics true}})]
                          (is (= 200 (:status default-resp)))
                          (is (not (contains? (:body default-resp) :permission-warnings)))
                          (is (= 200 (:status opt-in-resp)))
                          (is (= [{:entity-type "todos" :action "view" :hidden-count 3}]
                                 (get-in opt-in-resp [:body :permission-warnings])))
                          (is (not (string/includes? (pr-str (:body opt-in-resp)) secret-title))))
                        (with-test-sockets
                          (fn [{:keys [socket-1 socket-2 blocking-send]}]
                            (blocking-send :init-ok socket-1 {:op :init
                                                              :app-id app-id
                                                              :refresh-token refresh-token-id})
                            (blocking-send :init-ok socket-2 {:op :init
                                                              :app-id app-id
                                                              :refresh-token refresh-token-id
                                                              :features ["permission-diagnostics"]})
                            (let [default-ok (blocking-send :add-query-ok socket-1
                                                            {:op :add-query
                                                             :q {:todos {}}
                                                             :include-permission-diagnostics true})
                                  opt-in-ok (blocking-send :add-query-ok socket-2
                                                           {:op :add-query
                                                            :q {:todos {}}})]
                              (is (not (contains? default-ok :permission-warnings)))
                              (is (= [{:entity-type "todos" :action "view" :hidden-count 3}]
                                     (:permission-warnings opt-in-ok)))))))))))

              (testing "GET /admin/permission-events still returns audit events with verified admin token"
                (let [resp (http-req {:method :get
                                      :uri "/admin/permission-events"
                                      :headers {"app-id" (str app-id)
                                                "authorization" (str "Bearer " admin-token)}})]
                  (is (= 200 (:status resp)))
                  (is (seq (get-in resp [:body :events]))))))
            (finally
              (permission-audit/clear-app! app-id))))))))

(deftest admin-diagnostics-and-rule-wheres-test
  (with-empty-app
    (fn [{app-id :id admin-token :admin-token make-ctx :make-ctx}]
      (try
        (permission-audit/clear-app! app-id)
        (let [attr->id (test-util/make-attrs
                        app-id
                        [[:todos/id :unique?]
                         [:todos/title]
                         [:todos/ownerId]
                         [:secrets/id :unique?]
                         [:secrets/body]])
              owner-id (random-uuid)
              other-id (random-uuid)
              refresh-token-id (random-uuid)
              secret-title "RULE_WHERES_HIDDEN_SECRET"]
          (app-user-model/create! {:id owner-id
                                   :app-id app-id
                                   :email "owner@example.invalid"})
          (refresh-token-model/create! {:id refresh-token-id
                                        :app-id app-id
                                        :user-id owner-id})
          (let [seed-todo (fn [owner title]
                            (let [eid (random-uuid)]
                              [[:add-triple eid (:todos/id attr->id) eid]
                               [:add-triple eid (:todos/title attr->id) title]
                               [:add-triple eid (:todos/ownerId attr->id) (str owner)]]))
                seed-secret (fn [body]
                              (let [eid (random-uuid)]
                                [[:add-triple eid (:secrets/id attr->id) eid]
                                 [:add-triple eid (:secrets/body attr->id) body]]))]
            (permissioned-tx/transact!
             (make-ctx {:admin? true})
             (vec (concat
                   (seed-todo owner-id "mine-1")
                   (seed-todo other-id secret-title)
                   (seed-todo other-id secret-title)
                   (seed-todo other-id secret-title)
                   (seed-secret "classified-1")
                   (seed-secret "classified-2")))))
          (rule-model/put!
           {:app-id app-id
            :code {"todos" {"allow" {"view" "auth.id == data.ownerId"}}
                   "secrets" {"allow" {"view" "false"}}}})

          (with-redefs [flags/use-rule-wheres? (constantly true)]
            (testing "admin-authenticated POST /admin/query returns exact :permission-warnings even under use-rule-wheres? true"
              (permission-audit/clear-app! app-id)
              (let [as-email-body (http-req {:method :post
                                             :uri "/admin/query"
                                             :headers {"app-id" (str app-id)
                                                       "authorization" (str "Bearer " admin-token)
                                                       "as-email" "owner@example.invalid"}
                                             :body {:query {:todos {}}
                                                    :include-permission-diagnostics true}})
                    as-guest-header (http-req {:method :post
                                               :uri "/admin/query"
                                               :headers {"app-id" (str app-id)
                                                         "authorization" (str "Bearer " admin-token)
                                                         "as-guest" "true"
                                                         "x-instant-permission-diagnostics" "true"}
                                               :body {:query {:todos {}}}})
                    as-token-body (http-req {:method :post
                                             :uri "/admin/query"
                                             :headers {"app-id" (str app-id)
                                                       "authorization" (str "Bearer " admin-token)
                                                       "as-token" (str refresh-token-id)}
                                             :body {:query {:todos {}}
                                                    :include-permission-diagnostics true}})
                    false-rule-body (http-req {:method :post
                                               :uri "/admin/query"
                                               :headers {"app-id" (str app-id)
                                                         "authorization" (str "Bearer " admin-token)
                                                         "as-guest" "true"}
                                               :body {:query {:secrets {}}
                                                      :include-permission-diagnostics true}})
                    as-email-default (http-req {:method :post
                                                :uri "/admin/query"
                                                :headers {"app-id" (str app-id)
                                                          "authorization" (str "Bearer " admin-token)
                                                          "as-email" "owner@example.invalid"}
                                                :body {:query {:todos {}}}})]
                (is (= 200 (:status as-email-body)))
                (is (= 1 (count (get-in as-email-body [:body :todos]))))
                (is (= [{:entity-type "todos" :action "view" :hidden-count 3}]
                       (get-in as-email-body [:body :permission-warnings])))
                (is (not (string/includes? (pr-str (:body as-email-body)) secret-title)))

                (is (= 200 (:status as-guest-header)))
                (is (= 0 (count (get-in as-guest-header [:body :todos]))))
                (is (= [{:entity-type "todos" :action "view" :hidden-count 4}]
                       (get-in as-guest-header [:body :permission-warnings])))

                (is (= 200 (:status as-token-body)))
                (is (= [{:entity-type "todos" :action "view" :hidden-count 3}]
                       (get-in as-token-body [:body :permission-warnings])))

                (is (= 200 (:status false-rule-body)))
                (is (= 0 (count (get-in false-rule-body [:body :secrets]))))
                (is (= [{:entity-type "secrets" :action "view" :hidden-count 2}]
                       (get-in false-rule-body [:body :permission-warnings])))

                (is (= 200 (:status as-email-default)))
                (is (not (contains? (:body as-email-default) :permission-warnings)))))

            (testing "server-side GET /admin/permission-events records both hidden rows and short-circuited view:false queries under use-rule-wheres? true"
              (permission-audit/clear-app! app-id)
              ;; 1. Normal runtime query hitting short-circuited view:"false" rule
              (let [fw-resp (http-req {:method :post
                                       :uri "/runtime/framework/query"
                                       :headers {"app-id" (str app-id)
                                                 "authorization" (str "Bearer " refresh-token-id)}
                                       :body {:query {:secrets {}}}})]
                (is (= 200 (:status fw-resp)))
                (is (not (contains? (:body fw-resp) :permission-warnings))))
              ;; 2. Admin diagnostic query hitting pushable view rule (exact hidden rows)
              (let [admin-resp (http-req {:method :post
                                          :uri "/admin/query"
                                          :headers {"app-id" (str app-id)
                                                    "authorization" (str "Bearer " admin-token)
                                                    "as-email" "owner@example.invalid"}
                                          :body {:query {:todos {}}
                                                 :include-permission-diagnostics true}})]
                (is (= 200 (:status admin-resp))))
              (let [events-resp (http-req {:method :get
                                           :uri "/admin/permission-events"
                                           :query-string "kind=query-rows-hidden"
                                           :headers {"app-id" (str app-id)
                                                     "authorization" (str "Bearer " admin-token)}})
                    events (get-in events-resp [:body :events])
                    by-etype (into {} (map (juxt :entity-type identity) events))]
                (is (= 200 (:status events-resp)))
                (is (contains? by-etype "secrets"))
                (is (= "false" (get-in by-etype ["secrets" :rule])))
                (is (= "view" (get-in by-etype ["secrets" :action])))
                (is (pos-int? (get-in by-etype ["secrets" :count])))
                (is (contains? by-etype "todos"))
                (is (= 3 (get-in by-etype ["todos" :count])))))))
        (finally
          (permission-audit/clear-app! app-id))))))

(deftest admin-ws-permission-diagnostics-hash-consistency-test
  (with-empty-app
    (fn [{app-id :id make-ctx :make-ctx :as app}]
      (try
        (permission-audit/clear-app! app-id)
        (let [attr->id (test-util/make-attrs
                        app-id
                        [[:todos/id :unique?]
                         [:todos/title]
                         [:todos/ownerId]])
              owner-id (random-uuid)
              other-id (random-uuid)
              visible-eid (random-uuid)
              secret-title "WS_ADMIN_DIAG_SECRET_VALUE"]
          (app-user-model/create! {:id owner-id
                                   :app-id app-id
                                   :email "owner@example.invalid"})
          (let [seed (fn [eid owner title]
                       [[:add-triple eid (:todos/id attr->id) eid]
                        [:add-triple eid (:todos/title attr->id) title]
                        [:add-triple eid (:todos/ownerId attr->id) (str owner)]])]
            (permissioned-tx/transact!
             (make-ctx {:admin? true})
             (vec (concat
                   (seed visible-eid owner-id "visible-todo")
                   (seed (random-uuid) other-id secret-title)
                   (seed (random-uuid) other-id secret-title)
                   (seed (random-uuid) other-id secret-title)))))
          (rule-model/put!
           {:app-id app-id
            :code {"todos" {"allow" {"view" "auth.id == data.ownerId"}}}})

          (with-redefs [flags/use-rule-wheres? (constantly true)]
            (with-test-sockets
              (fn [{:keys [store socket-1 socket-2 send-msg read-msg blocking-send]}]
                (let [attrs (attr-model/get-by-app-id app-id)
                      owner {:id owner-id :email "owner@example.invalid"}]
                  ;; socket-1: verified admin session WITHOUT permission-diagnostics feature
                  (session/admin-init! store (:id socket-1)
                                       {:app app
                                        :attrs attrs
                                        :admin? false
                                        :current-user owner
                                        :inference? false
                                        :creator {:id (random-uuid)}})
                  ;; socket-2: verified admin session WITH permission-diagnostics feature
                  (session/admin-init! store (:id socket-2)
                                       {:app app
                                        :attrs attrs
                                        :admin? false
                                        :current-user owner
                                        :inference? false
                                        :creator {:id (random-uuid)}
                                        :features ["permission-diagnostics"]})

                  (testing "per-query :include-permission-diagnostics is ignored on WS :add-query so hash stays consistent"
                    (let [add-ok (blocking-send :add-query-ok socket-1
                                                {:op :add-query
                                                 :q {:todos {}}
                                                 :include-permission-diagnostics true})]
                      (is (not (contains? add-ok :permission-warnings)))
                      (rs/mark-stale-topics! store
                                             app-id
                                             1
                                             (isn/test-isn 1)
                                             [(d/pat->coarse-topic [:ea visible-eid (:todos/id attr->id)])]
                                             {})
                      (is (= 1 (count (rs/get-stale-instaql-queries store app-id (:id socket-1)))))
                      (send-msg socket-1 {:session-id (:id socket-1) :op :refresh})
                      (is (empty? (rs/get-stale-instaql-queries store app-id (:id socket-1))))
                      ;; Zero spurious :refresh-ok when nothing changed
                      (is (= :timeout (ua/<!!-timeout (:ws-conn socket-1) 150)))))

                  (testing "verified admin WS session with :features [\"permission-diagnostics\"] has consistent result-hash and live refresh"
                    (let [add-ok (blocking-send :add-query-ok socket-2
                                                {:op :add-query
                                                 :q {:todos {}}})]
                      (is (= [{:entity-type "todos" :action "view" :hidden-count 3}]
                             (:permission-warnings add-ok)))
                      (is (not (string/includes? (pr-str add-ok) secret-title)))

                      ;; Mark stale with ZERO data changes -> must NOT emit spurious :refresh-ok
                      (rs/mark-stale-topics! store
                                             app-id
                                             2
                                             (isn/test-isn 2)
                                             [(d/pat->coarse-topic [:ea visible-eid (:todos/id attr->id)])]
                                             {})
                      (is (= 1 (count (rs/get-stale-instaql-queries store app-id (:id socket-2)))))
                      (send-msg socket-2 {:session-id (:id socket-2) :op :refresh})
                      (is (empty? (rs/get-stale-instaql-queries store app-id (:id socket-2))))
                      (is (= :timeout (ua/<!!-timeout (:ws-conn socket-2) 150)))

                      ;; Insert 1 more hidden todo -> :refresh emits :refresh-ok with updated hidden-count 4
                      (let [extra-id (random-uuid)]
                        (permissioned-tx/transact!
                         (make-ctx {:admin? true})
                         [[:add-triple extra-id (:todos/id attr->id) extra-id]
                          [:add-triple extra-id (:todos/title attr->id) secret-title]
                          [:add-triple extra-id (:todos/ownerId attr->id) (str other-id)]])
                        (rs/mark-stale-topics! store
                                               app-id
                                               3
                                               (isn/test-isn 3)
                                               [(d/pat->coarse-topic [:ea extra-id (:todos/id attr->id)])]
                                               {})
                        (send-msg socket-2 {:session-id (:id socket-2) :op :refresh})
                        (let [refresh-msg (read-msg socket-2)
                              [comp] (:computations refresh-msg)]
                          (is (= :refresh-ok (:op refresh-msg)))
                          (is (= [{:entity-type "todos" :action "view" :hidden-count 4}]
                                 (:permission-warnings comp)))
                          (is (not (string/includes? (pr-str comp) secret-title))))))))))))
        (finally
          (permission-audit/clear-app! app-id))))))
