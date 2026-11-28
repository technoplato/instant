(ns instant.lib.ring.websocket-test
  (:require [clojure.test :refer [deftest is testing]]
            [instant.config :as config]
            [instant.lib.ring.undertow :as undertow]
            [instant.lib.ring.websocket :as ws]
            [instant.reactive.session :as session]
            [instant.runtime.routes :as runtime-routes]
            [instant.util.delay :as delay])
  (:import (instant.lib.ring.undertow Server)
           (io.undertow Undertow$ListenerInfo)
           (java.net InetSocketAddress URI)
           (java.net.http HttpClient WebSocket WebSocket$Listener)
           (java.util.concurrent CompletableFuture ScheduledFuture TimeUnit)))

(deftest inactive?-needs-an-unanswered-ping
  (let [idle-timeout-ms 15000]
    (testing "no ping has been sent yet"
      (is (not (ws/inactive? 100000 0 0 idle-timeout-ms))))
    (testing "the ping was answered, even if the next check runs late"
      (is (not (ws/inactive? 40000 10100 10000 idle-timeout-ms))))
    (testing "any message after the ping counts as an answer"
      (is (not (ws/inactive? 30000 12000 10000 idle-timeout-ms))))
    (testing "an unanswered ping inside the timeout"
      (is (not (ws/inactive? 25000 5000 10000 idle-timeout-ms))))
    (testing "an unanswered ping past the timeout"
      (is (ws/inactive? 25001 5000 10000 idle-timeout-ms)))))

(defn- listener-port [^Server server]
  (let [^Undertow$ListenerInfo info (first (Server/.getListenerInfo server))
        ^InetSocketAddress addr (.getAddress info)]
    (.getPort addr)))

(defn- connect-and-close-ws! [url]
  (let [client (HttpClient/newHttpClient)
        opened (CompletableFuture.)
        listener (reify WebSocket$Listener
                   (onOpen [_ ws]
                     (.complete opened ws)
                     (.request ws 1))
                   (onText [_ ws _data _last]
                     (.request ws 1)
                     nil)
                   (onClose [_ _ws _status _reason]
                     nil))
        ^WebSocket ws (-> (.newWebSocketBuilder client)
                          (.buildAsync (URI/create url) listener)
                          (.get 5 TimeUnit/SECONDS))]
    (.get opened 5 TimeUnit/SECONDS)
    (-> (.sendClose ws WebSocket/NORMAL_CLOSURE "done")
        (.get 5 TimeUnit/SECONDS))))

(deftest session-route-ping-profiles
  (testing "undertow-config omits ping overrides by default and forwards explicit ones"
    (let [default-ws (:undertow/websocket (session/undertow-config nil nil {:id (random-uuid)}))
          fast-ws (:undertow/websocket (session/undertow-config nil nil {:id (random-uuid)
                                                                         :ping-interval-ms 2000
                                                                         :idle-timeout-ms 7000}))]
      (is (not (contains? default-ws :ping-interval-ms)))
      (is (not (contains? default-ws :idle-timeout-ms)))
      (is (= 2000 (:ping-interval-ms fast-ws)))
      (is (= 7000 (:idle-timeout-ms fast-ws)))))

  (testing "/runtime/session keeps default 5000/15000 while /runtime/session-fast configures 2000/7000"
    (let [default-resp (runtime-routes/routes {:request-method :get
                                               :uri "/runtime/session"})
          fast-resp (runtime-routes/routes {:request-method :get
                                            :uri "/runtime/session-fast"})]
      (is (some? (:undertow/websocket default-resp)))
      (is (not (contains? (:undertow/websocket default-resp) :ping-interval-ms)))
      (is (not (contains? (:undertow/websocket default-resp) :idle-timeout-ms)))

      (is (some? (:undertow/websocket fast-resp))
          "/runtime/session-fast should match and return an :undertow/websocket response")
      (is (= 2000 (get-in fast-resp [:undertow/websocket :ping-interval-ms])))
      (is (= 7000 (get-in fast-resp [:undertow/websocket :idle-timeout-ms])))))

  (testing "ws-callback receives exact ping-interval-ms and idle-timeout-ms through Undertow"
    (let [scheduled (atom [])
          ping-timeouts (atom [])
          captured-ws-opts (atom [])
          orig-ws-callback ws/ws-callback]
      (with-redefs [ws/ws-callback (fn [opts]
                                     (swap! captured-ws-opts conj (select-keys opts [:ping-interval-ms :idle-timeout-ms]))
                                     (orig-ws-callback opts))
                    delay/repeat-fn (fn [_pool interval-ms f]
                                      (swap! scheduled conj {:interval-ms interval-ms :fn f})
                                      (reify ScheduledFuture
                                        (cancel [_ _] true)))
                    ws/straight-jacket-run-ping-job (fn [_ch _last-recv _last-ping _unanswered idle-timeout-ms]
                                                      (swap! ping-timeouts conj idle-timeout-ms))
                    session/on-open (fn [_store _socket] nil)
                    session/on-close (fn [_store _socket] nil)]
        (let [server (undertow/run-undertow runtime-routes/routes
                                            {:host "127.0.0.1"
                                             :port 0
                                             :websocket? true})
              port (listener-port server)
              app-id (random-uuid)]
          (try
            (connect-and-close-ws! (str "ws://127.0.0.1:" port "/runtime/session?app_id=" app-id))
            (connect-and-close-ws! (str "ws://127.0.0.1:" port "/runtime/session-fast?app_id=" app-id))
            (is (= 2 (count @scheduled))
                "both /runtime/session and /runtime/session-fast should establish websockets")
            (when (= 2 (count @scheduled))
              (doseq [{:keys [fn]} @scheduled]
                (fn))
              (is (= [{} {:ping-interval-ms 2000 :idle-timeout-ms 7000}]
                     @captured-ws-opts))
              (is (= [5000 2000] (mapv :interval-ms @scheduled)))
              (is (= [15000 7000] @ping-timeouts)))
            (finally
              (Server/.stop server))))))))

(deftest fast-session-ws-opts-validation
  (let [get-opts (resolve 'instant.config/get-fast-session-ws-opts)]
    (is (some? get-opts) "instant.config/get-fast-session-ws-opts should exist")
    (when get-opts
      (testing "defaults when unset or blank"
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts nil nil)))
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts "" "   "))))
      (testing "valid bounded overrides"
        (is (= {:ping-interval-ms 1500 :idle-timeout-ms 5000} (get-opts "1500" "5000")))
        (is (= {:ping-interval-ms 500 :idle-timeout-ms 1000} (get-opts "500" "1000"))))
      (testing "malformed or out-of-bounds values fall back safely"
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts "not-a-number" "nope")))
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts "-1" "0")))
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts "100" "99999999"))))
      (testing "idle-timeout-ms below ping-interval-ms falls back safely to defaults"
        (is (= {:ping-interval-ms 2000 :idle-timeout-ms 7000} (get-opts "10000" "5000")))))))
