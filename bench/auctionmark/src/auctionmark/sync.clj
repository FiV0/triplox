(ns auctionmark.sync
  "Bounded live-query experiment. Subscription results are checked against standard
  queries when primed and at the end of the run. Freshness is the time until the
  last subscription reaches a probed transaction's tx-key."
  (:refer-clojure :exclude [run!])
  (:require [auctionmark.live :as live]
            [clojure.data.json :as json]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.tools.cli :as cli]
            [xyz.triplox.api :as tc])
  (:import [java.time Instant]
           [java.util Random]
           [java.util.concurrent ExecutorService Executors]))

;; ---------------------------------------------------------------------------
;; Options

(def options
  [[nil "--host HOST" "Triplox host" :default "localhost"]
   [nil "--port PORT" "Triplox port" :default 5477 :parse-fn parse-long]
   [nil "--users N" "Fixture users" :default 200 :parse-fn parse-long]
   [nil "--items N" "Fixture items" :default 1000 :parse-fn parse-long]
   [nil "--subscriptions N" "Live queries, five per user" :default 1000 :parse-fn parse-long]
   [nil "--seed N" "Workload seed" :default 42 :parse-fn parse-long]
   [nil "--rate N" "Target committed transactions/second" :default 5.0 :parse-fn parse-double]
   [nil "--warmup SECONDS" "Writes before measurement" :default 10.0 :parse-fn parse-double]
   [nil "--duration SECONDS" "Measured writes" :default 300.0 :parse-fn parse-double]
   [nil "--probe-ms MS" "Interval between catch-up probes" :default 500 :parse-fn parse-long]
   [nil "--output PATH" "JSON report" :default "sync-report.json"]
   ["-h" "--help"]])

(defn validate-options [opts]
  (let [{:keys [users items subscriptions warmup]} opts
        positive? #(and (number? %) (Double/isFinite (double %)) (pos? %))]
    (when-not (and (every? positive? (map opts [:port :users :items :subscriptions :rate :duration :probe-ms]))
                   (number? warmup)
                   (Double/isFinite (double warmup))
                   (<= 0 warmup)
                   (<= users items)
                   (<= subscriptions (* 5 users)))
      (throw (ex-info "Invalid options: need items >= users >= subscriptions/5" {:options opts})))
    opts))

;; ---------------------------------------------------------------------------
;; Subscriptions

(defn error! [tracker error]
  (swap! tracker update :errors conj error))

(defn- ms-since [start-ns]
  (/ (- (System/nanoTime) start-ns) 1e6))

(defn consume!
  "Apply deltas as they arrive and publish each result with the tx-id it reaches."
  [{:keys [sub progress id]} tracker running]
  (try
    (loop [rows (:rows @progress)]
      (when @running
        (let [delta (tc/take! sub 100)]
          (cond
            (= ::tc/timeout delta) (recur rows)
            (nil? delta) (throw (ex-info "Subscription ended" {:query-id id}))

            ;; Empty deltas count too: they move the subscription's tx-key past
            ;; batches that leave the result unchanged.
            :else (let [rows (live/apply-delta rows delta)]
                    (reset! progress {:rows rows :tx-id (:tx-id (tc/tx-key sub))})
                    (recur rows))))))
    (catch Exception e
      (when @running
        (error! tracker {:error :consumer-failed
                         :query-id id
                         :message (.getMessage e)})))))

(defn- prime!
  "Return the subscription's initial result and tx-id."
  [{:keys [id]} sub]
  (let [delta (tc/take! sub 10000)]
    (when (or (nil? delta) (= ::tc/timeout delta))
      (throw (ex-info "Priming timed out" {:query-id id})))
    {:rows (live/apply-delta {} delta) :tx-id (:tx-id (tc/tx-key sub))}))

(defn- verify-priming!
  "Check the initial result against a standard query at the registration tx-key."
  [conn {:keys [id query]} sub rows]
  (let [tx-key (tc/registration-tx-key sub)]
    (when-not (= (frequencies (tc/q (tc/db conn tx-key) query)) rows)
      (throw (ex-info "Incorrect priming result" {:query-id id :tx-key tx-key})))))

(defn- open-subscription!
  "Subscribe, prime and verify one query, then start its consumer. Closes the
  subscription if priming or verification fails. Only subscribing and priming are timed."
  [conn descriptor tracker running]
  (let [start (System/nanoTime)
        sub (tc/subscribe conn (:query descriptor))
        [primed initialization-ms] (try (let [primed (prime! descriptor sub)
                                              initialization-ms (ms-since start)]
                                          (verify-priming! conn descriptor sub (:rows primed))
                                          [primed initialization-ms])
                                        (catch Exception e (.close sub) (throw e)))
        entry (assoc descriptor
                     :sub sub
                     :progress (atom primed)
                     :initialization-ms initialization-ms)]
    (assoc entry :consumer
           (-> (Thread/ofVirtual)
               (.name (str (gensym "consumer-")))
               (.start  #(consume! entry tracker running))))))

(defn open-subscriptions!
  "Open the subscriptions one at a time. Returns those opened before the first failure,
  which is recorded in the tracker."
  [conn descriptors tracker running]
  (reduce (fn [entries descriptor]
            (try
              (conj entries (open-subscription! conn descriptor tracker running))
              (catch Exception e
                (error! tracker {:error :run-aborted :message (.getMessage e)})
                (reduced entries))))
          []
          descriptors))

(defn- stop-consumers!
  "Stop consuming deltas, so each subscription's rows stay at its tx-key."
  [entries running]
  (reset! running false)
  (doseq [{:keys [consumer]} entries :when consumer]
    (.join ^Thread consumer 2000)))

(defn close-subscriptions! [entries running]
  (reset! running false)
  (doseq [{:keys [sub]} entries]
    (.close sub))
  (stop-consumers! entries running))

(defn- caught-up? [entries tx-id]
  (every? #(<= tx-id (:tx-id @(:progress %))) entries))

(defn- await-catch-up!
  "Poll every millisecond until every subscription has reached tx-id, however long that
  takes. Returns false only if the consumers stop or a subscription fails first, since
  then the subscriptions may never reach tx-id."
  [entries tx-id tracker running]
  (loop []
    (cond
      (caught-up? entries tx-id) true
      (or (not @running) (seq (:errors @tracker))) false
      :else (do (Thread/sleep 1) (recur)))))

;; ---------------------------------------------------------------------------
;; Workload

(defn pause-until! [deadline]
  (let [ms (/ (- deadline (System/nanoTime)) 1e6)]
    (when (pos? ms)
      (Thread/sleep (long (Math/ceil ms))))))

(defn check-errors! [tracker]
  (when (seq (:errors @tracker))
    (throw (ex-info "Subscription error" {}))))

(defn- jittered-interval-ns
  "Time to the next transaction at the target rate, with +-10% jitter."
  [rate ^Random rng]
  (long (* (/ 1e9 rate) (+ 0.9 (* 0.2 (.nextDouble rng))))))

(defn- probe!
  "Record how long after its submission the last subscription reached the transaction."
  [entries tracker running {:keys [tx-id start-ns]}]
  (when (await-catch-up! entries tx-id tracker running)
    (swap! tracker update :catch-up-ms conj (ms-since start-ns))))

(defn- paced
  "Wrap transact so successive writes are spaced at the target rate."
  [transact rate ^Random rng]
  (let [next-due (volatile! (System/nanoTime))]
    (fn [conn tx]
      (pause-until! @next-due)
      (vreset! next-due (+ (max @next-due (System/nanoTime)) (jittered-interval-ns rate rng)))
      (transact conn tx))))

(defn tracked-transact
  "A transact fn that counts writes and probes one transaction every probe-ms.
  Procedures call it on the workload thread only."
  [{:keys [entries tracker running ^ExecutorService probes opts]}]
  (let [next-probe (volatile! (System/nanoTime))]
    (fn [conn tx]
      (let [start (System/nanoTime)
            {:keys [tx-id] :as result} (live/transact! conn tx)]
        (swap! tracker #(-> %
                            (assoc :last-tx-id tx-id :last-tx-start-ns start)
                            (update :transactions inc)))
        (when (<= @next-probe start)
          (vreset! next-probe (+ start (* 1000000 (:probe-ms opts))))
          (.execute probes #(probe! entries tracker running {:tx-id tx-id :start-ns start})))
        result))))

(defn- run-phase!
  "Run random mutations through transact for seconds. Returns how many procedures had
  nothing to write."
  [conn state rng transact seconds tracker]
  (let [end (+ (System/nanoTime) (long (* 1e9 seconds)))
        wrote? (volatile! false)
        state (assoc state
                     :transact-fn (fn [conn tx]
                                    (vreset! wrote? true)
                                    (transact conn tx)))]
    (loop [skipped 0]
      (if (< (System/nanoTime) end)
        (do (vreset! wrote? false)
            (live/mutate! conn rng state)
            (check-errors! tracker)
            ;; Procedures with nothing to do (e.g. no waiting items) don't write.
            (if @wrote?
              (recur skipped)
              (do (Thread/sleep 10)
                  (recur (inc skipped)))))
        skipped))))

(defn- run-workload!
  "Warm up with untracked writes, then run the measured period through the tracked
  transactor. Both run at the target rate."
  [conn state {:keys [tracker opts] :as ctx}]
  (let [rng (Random. (:seed opts))
        pacing-rng (Random. (inc (:seed opts)))
        pace #(paced % (:rate opts) pacing-rng)]
    (run-phase! conn state rng (pace live/transact!) (:warmup opts) tracker)
    (let [skipped (run-phase! conn state rng (pace (tracked-transact ctx)) (:duration opts) tracker)]
      (swap! tracker assoc :skipped skipped))))

(defn- drain!
  "Wait for every subscription to reach the last transaction and record how long after
  its submission the last subscription got there."
  [entries tracker running]
  (let [{:keys [last-tx-id last-tx-start-ns]} @tracker]
    (when (and last-tx-id (await-catch-up! entries last-tx-id tracker running))
      (swap! tracker assoc :final-catch-up-ms (ms-since last-tx-start-ns)))))

(defn verify-final!
  "Stop the consumers, then check each subscription's client-side result against a
  standard query at the tx-key the subscription has reached."
  [conn entries tracker running]
  (stop-consumers! entries running)
  (doseq [{:keys [id sub query progress]} entries]
    (let [tx-key (tc/tx-key sub)]
      (when-not (= (frequencies (tc/q (tc/db conn tx-key) query))
                   (:rows @progress))
        (error! tracker {:error :final-result-mismatch
                         :query-id id
                         :tx-key tx-key})))))

;; ---------------------------------------------------------------------------
;; Run

(defn percentiles [samples]
  (let [values (vec (sort samples))
        n (count values)
        at (fn [p] (when (pos? n) (nth values (dec (long (Math/ceil (* p n)))))))]
    {:count n
     :p50 (at 0.50)
     :p95 (at 0.95)
     :p99 (at 0.99)
     :max (last values)}))

(defn- failed-checks [entries metrics opts]
  (cond-> []
    (not= (:subscriptions opts) (count entries))
    (conj :initialization)

    (seq (:errors metrics))
    (conj :correctness-or-runtime)

    (zero? (get-in metrics [:catch-up-ms :count]))
    (conj :no-probes)

    (< (:transactions-per-second metrics) (* 0.9 (:rate opts)))
    (conj :write-rate)))

(defn run-benchmark!
  "Open the subscriptions, write through warmup and the measured period, then verify."
  [conn state opts]
  (let [descriptors (live/queries (:users opts) (:items opts) (:subscriptions opts))
        tracker (atom {:last-tx-id nil :transactions 0 :skipped 0 :catch-up-ms [] :errors []})
        running (atom true)
        entries (open-subscriptions! conn descriptors tracker running)
        all-opened? (= (count descriptors) (count entries))]
    ;; Closing the executor waits for the probes, which give up once the consumers stop.
    (with-open [probes (Executors/newVirtualThreadPerTaskExecutor)]
      (try
        (when all-opened?
          (run-workload! conn state {:entries entries
                                     :tracker tracker
                                     :running running
                                     :probes probes
                                     :opts opts})
          (drain! entries tracker running)
          (verify-final! conn entries tracker running))
        (catch Exception e
          (error! tracker {:error :run-aborted :message (.getMessage e)}))
        (finally
          (close-subscriptions! entries running))))
    (let [{:keys [transactions skipped catch-up-ms final-catch-up-ms errors]} @tracker
          metrics {:committed-transactions transactions
                   :transactions-per-second (/ transactions (:duration opts))
                   :catch-up-ms (percentiles catch-up-ms)
                   :final-catch-up-ms final-catch-up-ms
                   :errors errors}
          failures (failed-checks entries metrics opts)]
      (merge metrics
             {:subscriptions (:subscriptions opts)
              :unique-queries (count (set (map :query descriptors)))
              :passed? (empty? failures)
              :failed-checks failures
              ;; Subscriptions open one at a time, so the sum is the total time spent opening them.
              :initialization-ms (when all-opened? (reduce + 0 (map :initialization-ms entries)))
              :per-query-initialization-ms (percentiles (map :initialization-ms entries))
              ;; Row count of each subscription's result when the run ends.
              :result-size (percentiles (map #(reduce + 0 (vals (:rows @(:progress %)))) entries))
              :skipped-operations skipped
              ;; Share of measured procedure runs that committed a transaction.
              :write-ratio (let [total (+ transactions skipped)]
                             (when (pos? total) (double (/ transactions total))))}))))

;; ---------------------------------------------------------------------------
;; Entry point

(defn- print-result [result]
  (println (format "%4d subscriptions  %.2f tx/s  %d/%d writes (%.1f%%)  catch-up p95=%s max=%s ms (%d probes)  final catch-up=%s ms  %s"
                   (:subscriptions result)
                   (:transactions-per-second result)
                   (:committed-transactions result)
                   (+ (:committed-transactions result) (:skipped-operations result))
                   (* 100.0 (or (:write-ratio result) 0.0))
                   (get-in result [:catch-up-ms :p95])
                   (get-in result [:catch-up-ms :max])
                   (get-in result [:catch-up-ms :count])
                   (:final-catch-up-ms result)
                   (if (:passed? result) "PASS" "FAIL")))
  (when (seq (:failed-checks result))
    (println "Failed checks:" (:failed-checks result))))

(defn run!
  "Load the fixture into a fresh database and run the benchmark once."
  [opts]
  (let [report {:created-at (str (Instant/now))
                :options opts
                :revision (str/trim (:out (shell/sh "git" "rev-parse" "HEAD")))
                :environment (some-> (System/getenv "AUCTIONMARK_ENVIRONMENT") (json/read-str :key-fn keyword))}]
    (with-open [conn (tc/connect (:host opts) (:port opts))]
      (let [result (run-benchmark! conn (live/load-fixture! conn opts) opts)]
        (print-result result)
        (merge report result)))))

(defn -main [& args]
  (let [{:keys [options errors summary]} (cli/parse-opts args options)]
    (if (:help options)
      (println summary)
      (let [report (try
                     (when (seq errors)
                       (throw (ex-info (str/join "; " errors) {})))
                     (run! (validate-options options))
                     (catch Exception e
                       {:passed? false :error (.getMessage e) :options options}))]
        (spit (:output options) (json/write-str report :escape-slash false))
        (println "Report:" (:output options))
        (when-let [error (:error report)]
          (binding [*out* *err*] (println error)))
        (shutdown-agents)
        (System/exit (if (:passed? report) 0 1))))))
