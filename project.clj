(defproject thheller/shadow-pgsql "0.14.0"
  :description "PostgreSQL Client for Java and Clojure"
  :url "http://github.com/thheller/shadow-pgsql"
  :license {:name "Eclipse Public License"
            :url "http://www.eclipse.org/legal/epl-v10.html"}

  :repositories
  {"clojars" {:url "https://clojars.org/repo"
              :sign-releases false}}

  :javac-options
  ["--release" "21"]

  :dependencies
  [[org.apache.commons/commons-pool2 "2.2"]
   [io.dropwizard.metrics5/metrics-core "5.0.8"]]

  :java-source-paths ["src/java"]
  :source-paths ["src/clj"]

  :profiles
  {:dev
   {:source-paths
    ["src/dev"
     "src/benchmark"]
    :dependencies
    [[org.clojure/clojure "1.8.0"]
     [org.clojure/tools.namespace "0.2.4"]
     [junit/junit "4.12"]]}

   :benchmark
   {:source-paths ["src/benchmark"]
    :java-source-paths ["src/benchmark"]
    :dependencies
    [[org.clojure/clojure "1.8.0"]
     [criterium "0.4.3"]]}})
