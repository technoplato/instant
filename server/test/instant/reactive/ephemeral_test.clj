(ns instant.reactive.ephemeral-test
  (:require
   [clojure.core.async :as a]
   [clojure.test :refer [deftest is testing]]
   [instant.config :as config]
   [instant.lib.ring.websocket :as ws]
   [instant.model.app :as app-model]
   [instant.join-room-logger :as join-room-logger]
   [instant.reactive.ephemeral :as eph]
   [instant.reactive.receive-queue :as receive-queue]
   [instant.reactive.session :as session]
   [instant.reactive.store :as rs]
   instant.util.hazelcast
   [instant.util.tracer :as tracer]
   [instant.work-queue :as work-queue])
  (:import
   (instant.util.hazelcast JoinRoomMergeV3)
   (java.util.concurrent CountDownLatch TimeUnit)))

(defn- with-ephemeral-env [f]
  (let [store (rs/init)
        _ (eph/init-store store)
        eph-hz (delay
                 @(future
                    (eph/init-hz :test
                                 store
                                 (let [id (+ 100000 (rand-int 900000))]
                                   {:instance-name (str "test-eph-" id)
                                    :cluster-name (str "test-eph-cluster-" id)}))))
        eph-room-maps (atom {})]
    (with-redefs [eph/room-maps eph-room-maps
                  eph/hz eph-hz
                  ws/send-json! (fn [_app-id msg fake-ws-conn]
                                  (when fake-ws-conn
                                    (a/put! fake-ws-conn msg)))
                  receive-queue/put! (fn [_q _event] nil)]
      (try
        ;; Eagerly realize Hazelcast on the test thread (mirroring eph/start)
        ;; so concurrent :join-room cancellation cannot interrupt Delay.realize.
        @eph-hz
        (f store)
        (finally
          (when-let [q (rs/eph-event-queue store)]
            (work-queue/shutdown q))
          (when-let [q (rs/eph-update-queue store)]
            (work-queue/shutdown q))
          (when (realized? eph-hz)
            (eph/shutdown-hz eph-hz)))))))

(defn- open-authed-session! [store app-id]
  (let [sess-id (random-uuid)
        socket {:id sess-id
                :ws-conn (a/chan 100)
                :receive-q nil
                :pending-handlers (session/create-pending-handlers)}]
    (session/on-open store socket)
    (rs/assoc-session! store sess-id
                       :session/auth {:app {:id app-id}
                                      :user nil
                                      :admin? false})
    socket))

(deftest remove-session-interrupt-does-not-leave-ghost
  (testing "interrupting remove-session! before Hazelcast enqueue leaves zero ghosts after leave-by-session-id!"
    (with-ephemeral-env
      (fn [store]
        (let [app-id (random-uuid)
              orig-enqueue eph/enqueue-room-map-update
              ghosts (atom 0)
              leaked-local (atom 0)]
          (dotimes [i 100]
            (let [{sess-id :id} (open-authed-session! store app-id)
                  room-id (str "room-interrupt-" i)
                  interrupt-once? (atom true)]
              (eph/join-room! store app-id sess-id nil room-id {:trial i})
              (is (contains? (eph/get-room-data app-id room-id) sess-id))

              ;; Simulate a thread interrupt arriving right as remove-session!
              ;; enters enqueue-room-map-update (the window between local
              ;; room-maps cleanup and Hazelcast queue submission).
              (with-redefs [eph/enqueue-room-map-update
                            (fn [& args]
                              (when (compare-and-set! interrupt-once? true false)
                                (.interrupt (Thread/currentThread)))
                              (apply orig-enqueue args))]
                (let [leave-fut (future
                                  (try
                                    (eph/remove-session! store app-id room-id sess-id)
                                    (catch InterruptedException _ :interrupted)
                                    (finally
                                      (Thread/interrupted))))]
                  (deref leave-fut 5000 :timeout)))

              ;; Close path runs leave-by-session-id! on a clean thread.
              (rs/remove-session! store app-id sess-id)
              (eph/leave-by-session-id! store app-id sess-id)

              (when (contains? (eph/get-room-data app-id room-id) sess-id)
                (swap! ghosts inc))
              (when (or (eph/in-room? app-id room-id sess-id)
                        (contains? (:sessions @eph/room-maps) sess-id))
                (swap! leaked-local inc))))

          (is (= 0 @ghosts) "no ghost sessions should remain in Hazelcast across 100 trials")
          (is (= 0 @leaked-local) "no local room-maps entries should remain across 100 trials"))))))

(deftest leave-room-and-immediate-on-close-leaves-no-ghost
  (testing "concurrent :leave-room handler and session/on-close leave zero ghosts across 100 trials"
    (with-ephemeral-env
      (fn [store]
        (let [app-id (random-uuid)
              orig-enqueue eph/enqueue-room-map-update
              ghosts (atom 0)
              leaked-local (atom 0)
              cancelled-leaves (atom 0)]
          (dotimes [i 100]
            (let [{sess-id :id :as socket} (open-authed-session! store app-id)
                  room-id (str "room-leave-close-" i)
                  leave-at-enqueue (promise)
                  release-leave (promise)
                  gate-leave? (atom true)]
              (eph/join-room! store app-id sess-id nil room-id {:trial i})
              (is (contains? (eph/get-room-data app-id room-id) sess-id))

              (with-redefs [tracer/*silence-exceptions?* (atom true)
                            eph/enqueue-room-map-update
                            (fn [& args]
                              (if (compare-and-set! gate-leave? true false)
                                (do
                                  (deliver leave-at-enqueue true)
                                  (try
                                    (deref release-leave 5000 :timeout)
                                    (catch InterruptedException e
                                      (swap! cancelled-leaves inc)
                                      (throw e)))
                                  (apply orig-enqueue args))
                                (apply orig-enqueue args)))]
                (let [leave-fut (future
                                  (session/handle-receive store
                                                          (rs/session store sess-id)
                                                          {:op :leave-room
                                                           :room-id room-id}
                                                          {}))]
                  (is (true? (deref leave-at-enqueue 5000 :timeout)))
                  (let [close-fut (future (session/on-close store socket))]
                    ;; Wait until on-close has passed pending-handlers and retracted the session,
                    ;; then allow the in-flight leave-room handler to proceed.
                    (loop [attempts 0]
                      (when (and (some? (rs/session store sess-id))
                                 (< attempts 200))
                        (Thread/sleep 2)
                        (recur (inc attempts))))
                    (deliver release-leave true)
                    (is (not= :timeout (deref close-fut 5000 :timeout)))
                    (is (not= :timeout (deref leave-fut 5000 :timeout))))))

              (when (contains? (eph/get-room-data app-id room-id) sess-id)
                (swap! ghosts inc))
              (when (or (eph/in-room? app-id room-id sess-id)
                        (contains? (:sessions @eph/room-maps) sess-id))
                (swap! leaked-local inc))))

          (is (= 0 @ghosts) "no ghost sessions should remain in Hazelcast across 100 trials")
          (is (= 0 @leaked-local) "no local room-maps entries should remain across 100 trials")
          (is (= 0 @cancelled-leaves) "on-close should not interrupt in-flight :leave-room handlers"))))))

(deftest concurrent-join-room-and-on-close-does-not-resurrect-ghost
  (testing "on-close completing while join-room! is paused before Hazelcast enqueue never resurrects a ghost (100 trials)"
    (with-ephemeral-env
      (fn [store]
        (let [app-id (random-uuid)
              orig-enqueue eph/enqueue-room-map-update
              ghosts (atom 0)
              leaked-local (atom 0)]
          (dotimes [i 100]
            (let [{sess-id :id :as socket} (open-authed-session! store app-id)
                  room-id (str "room-join-close-" i)
                  join-at-enqueue (promise)
                  release-join (promise)]
              (with-redefs [eph/enqueue-room-map-update
                            (fn [s rk action & more]
                              (if (instance? JoinRoomMergeV3 action)
                                (do
                                  (deliver join-at-enqueue true)
                                  (deref release-join 5000 :timeout)
                                  (apply orig-enqueue s rk action more))
                                (apply orig-enqueue s rk action more)))]
                (let [join-fut (future
                                 (eph/join-room! store app-id sess-id nil room-id {:trial i}))]
                  ;; Wait until join-room! has passed register-session! and reached enqueue.
                  (is (true? (deref join-at-enqueue 5000 :timeout)))
                  ;; Close completes completely before join-room! resumes.
                  (session/on-close store socket)
                  (deliver release-join true)
                  (is (not= :timeout (deref join-fut 5000 :timeout)))))

              (when (contains? (eph/get-room-data app-id room-id) sess-id)
                (swap! ghosts inc))
              (when (or (eph/in-room? app-id room-id sess-id)
                        (contains? (:sessions @eph/room-maps) sess-id))
                (swap! leaked-local inc))))

          (is (= 0 @ghosts) "closed session must never be resurrected in Hazelcast")
          (is (= 0 @leaked-local) "closed session must never remain in local room-maps")))))

  (testing "uncoordinated concurrent handle-receive :join-room and session/on-close leave zero ghosts (50 trials)"
    (with-ephemeral-env
      (fn [store]
        (let [app-id (random-uuid)
              ghosts (atom 0)
              leaked-local (atom 0)]
          (with-redefs [tracer/*silence-exceptions?* (atom true)
                        app-model/assert-read-allowed! (constantly nil)
                        join-room-logger/log-join-room! (constantly nil)]
            (dotimes [i 50]
              (let [{sess-id :id :as socket} (open-authed-session! store app-id)
                    sess-snapshot (into {} (rs/session store sess-id))
                    room-id (str "room-join-race-" i)
                    start-latch (CountDownLatch. 1)
                    join-fut (future
                               (.await start-latch 5 TimeUnit/SECONDS)
                               (session/handle-receive store
                                                       sess-snapshot
                                                       {:op :join-room
                                                        :room-id room-id
                                                        :data {:trial i}}
                                                       {}))
                    close-fut (future
                                (.await start-latch 5 TimeUnit/SECONDS)
                                (session/on-close store socket))]
                (.countDown start-latch)
                (is (not= :timeout (deref join-fut 5000 :timeout)))
                (is (not= :timeout (deref close-fut 5000 :timeout)))

                (when (contains? (eph/get-room-data app-id room-id) sess-id)
                  (swap! ghosts inc))
                (when (or (eph/in-room? app-id room-id sess-id)
                          (contains? (:sessions @eph/room-maps) sess-id))
                  (swap! leaked-local inc)))))

          (is (= 0 @ghosts) "no ghost sessions after concurrent :join-room + on-close")
          (is (= 0 @leaked-local) "no local room-maps leaks after concurrent :join-room + on-close")))))

  (testing "join-room! and set-presence! after on-close do not insert a closed session"
    (with-ephemeral-env
      (fn [store]
        (let [app-id (random-uuid)
              room-id "room-already-closed"
              {sess-id :id :as socket} (open-authed-session! store app-id)]
          (session/on-close store socket)
          (eph/join-room! store app-id sess-id nil room-id {:late true})
          (eph/set-presence! store app-id sess-id room-id {:late true})
          (is (not (contains? (eph/get-room-data app-id room-id) sess-id)))
          (is (not (eph/in-room? app-id room-id sess-id)))
          (is (not (contains? (:sessions @eph/room-maps) sess-id))))))))

(deftest orphan-session-sweep-interval-validation
  (is (= 60000 (config/get-orphan-session-sweep-interval-ms nil)))
  (is (= 60000 (config/get-orphan-session-sweep-interval-ms "")))
  (is (= 5000 (config/get-orphan-session-sweep-interval-ms "5000")))
  (is (= 60000 (config/get-orphan-session-sweep-interval-ms "bad")))
  (is (= 60000 (config/get-orphan-session-sweep-interval-ms "100")))
  (is (= 60000 (config/get-orphan-session-sweep-interval-ms "9999999"))))
