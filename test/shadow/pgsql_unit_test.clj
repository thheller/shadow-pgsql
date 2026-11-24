(ns shadow.pgsql-unit-test
  (:require [clojure.test :refer [deftest is testing]]
            [shadow.pgsql :as sql])
  (:import [shadow.pgsql ColumnInfo Connection ConnectionState Database DatabaseConfig ProtocolFrame IO TypeRegistry]
           [shadow.pgsql.types Types]
           [clojure.lang PersistentArrayMap]))

(deftest test-naming-helpers
  (is (= "foo-bar-baz" (sql/with-dashes "foo_bar_baz")))
  (is (= "foo_bar_baz" (sql/with-underscores "foo-bar-baz"))))

(deftest test-row-map-builder-handles-duplicate-columns
  (let [db {:column-naming (shadow.pgsql.DefaultNaming.)}
        factory (sql/row->map db)]
    ;; <= 8 unique columns -> PersistentArrayMap
    (let [cols (into-array ColumnInfo
                           [(ColumnInfo. "a_col" 0 0 Types/OID_INT4 4 -1)
                            (ColumnInfo. "b_col" 0 0 Types/OID_INT4 4 -1)])
          rb (.create factory cols)
          row (-> (.init rb)
                  (#(.add rb % (aget cols 0) 0 1))
                  (#(.add rb % (aget cols 1) 1 2))
                  (#(.complete rb %)))]
      (is (instance? PersistentArrayMap row))
      (is (= {:a-col 1 :b-col 2} row)))

    ;; <= 8 columns with duplicate column names -> valid deduplicated map (no duplicate keys!)
    (let [cols (into-array ColumnInfo
                           [(ColumnInfo. "id" 0 0 Types/OID_INT4 4 -1)
                            (ColumnInfo. "id" 0 0 Types/OID_INT4 4 -1)])
          rb (.create factory cols)
          row (-> (.init rb)
                  (#(.add rb % (aget cols 0) 0 1))
                  (#(.add rb % (aget cols 1) 1 2))
                  (#(.complete rb %)))]
      (is (= 1 (count row)))
      (is (= [:id] (keys row)))
      (is (= {:id 2} row)))))

(deftest test-keyword-types-reject-empty-string
  (is (thrown? clojure.lang.ExceptionInfo
               (.decodeString sql/keyword-type nil nil "")))
  (is (thrown? clojure.lang.ExceptionInfo
               (.decodeString sql/legacy-keyword-type nil nil "")))
  (is (= :foo/bar (.decodeString sql/keyword-type nil nil ":foo/bar")))
  (is (= :foo/bar (.decodeString sql/legacy-keyword-type nil nil "foo/bar"))))

(deftest test-array-readers-support-null
  (let [res (.decodeString sql/text-vec-type nil nil "{a,NULL,b}")]
    (is (= ["a" nil "b"] res)))
  (let [res (.decodeString (sql/set-type sql/text-type false) nil nil "{a,NULL,b}")]
    (is (= #{"a" nil "b"} res))))

(deftest test-create-insert-sql-options-and-returning
  (let [db {:types TypeRegistry/DEFAULT
            :column-naming (shadow.pgsql.DefaultNaming.)
            :table-naming (shadow.pgsql.DefaultNaming.)}]
    ;; :row / :result keys work in addition to :row-builder / :result-builder
    (let [{:keys [sql]} (sql/create-insert-sql db {:table :items
                                                   :columns [:a]
                                                   :returning [:id]
                                                   :row sql/row->one-column
                                                   :result sql/result->one-row})]
      (is (= sql/row->one-column (.create (.getRowBuilder sql) (make-array ColumnInfo 0)))))

    ;; :returning as a list/seq (not just vector) sets a valid merge-fn
    (let [{:keys [merge-fn]} (sql/create-insert-sql db {:table :items
                                                        :columns [:a]
                                                        :returning '(:id)})]
      (is (fn? merge-fn))
      (is (= {:a 1 :id 42} (merge-fn {:a 1} {:id 42}))))))

(sql/defquery sample-comment-query
  "-- comment must not eat SELECT\nSELECT 'two  spaces', $1"
  :params [sql/int4-type])

(deftest test-defquery-preserves-comments-and-whitespace
  (let [s (:sql (:stmt sample-comment-query))]
    (is (.contains s "-- comment must not eat SELECT\nSELECT 'two  spaces', $1"))))

(defn- make-mock-connection [^IO io]
  (let [db (Database. (doto (DatabaseConfig. "localhost" 5432)
                        (.setUser "u")
                        (.noSchema)))
        ctor (doto (.getDeclaredConstructor Connection (into-array Class [Database IO]))
               (.setAccessible true))
        ^Connection con (.newInstance ctor (object-array [db io]))
        state-field (doto (.getDeclaredField Connection "state") (.setAccessible true))
        tx-field (doto (.getDeclaredField Connection "txState") (.setAccessible true))]
    (.set state-field con ConnectionState/READY)
    (.set tx-field con shadow.pgsql.TransactionStatus/IDLE)
    con))

(deftest test-with-transaction-preserves-original-exception-when-rollback-fails
  (let [orig (RuntimeException. "query exploded")
        rb-err (java.io.IOException. "socket dead")
        send-count (atom 0)
        frames (java.util.ArrayDeque.
                 [(reify ProtocolFrame
                    (getType [_] \C)
                    (getSize [_] 6)
                    (getBuffer [_] (java.nio.ByteBuffer/wrap (.getBytes "BEGIN\0" "UTF-8"))))
                  (reify ProtocolFrame
                    (getType [_] \Z)
                    (getSize [_] 1)
                    (getBuffer [_] (java.nio.ByteBuffer/wrap (byte-array [(byte \T)]))))])
        io (reify IO
             (nextFrame [_]
               (or (.poll frames) (throw (java.io.EOFException.))))
             (send [_ buf]
               (let [n (swap! send-count inc)]
                 (.position buf (.limit buf))
                 ;; 1st send is BEGIN, 2nd send is ROLLBACK
                 (when (= n 2)
                   (throw rb-err))))
             (close [_]))
        con (make-mock-connection io)
        fake-db (reify sql/ConnectionScope
                  (-get-connection [_] con)
                  (-with-connection [_ task-fn] (task-fn con)))]
    (try
      (sql/with-transaction fake-db
        (throw orig))
      (is false "should have thrown orig")
      (catch RuntimeException caught
        (is (identical? orig caught))
        (is (= [rb-err] (vec (.getSuppressed caught))))))))

(deftest test-update-rejects-empty-data
  (let [db {:table-naming (shadow.pgsql.DefaultNaming.)
            :column-naming (shadow.pgsql.DefaultNaming.)
            :types TypeRegistry/DEFAULT}]
    (is (thrown? clojure.lang.ExceptionInfo
                 (sql/update! db :items {} "id = $1" [1])))))
