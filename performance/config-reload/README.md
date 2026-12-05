# Configuration reload work benchmark

Run with JDK 17 and Maven from the repository root. Install the reactor artifacts first so that
classpath resolution works with a fresh Maven cache:

```sh
mvn -pl core -am -DskipTests -DskipITs install
mvn -pl core dependency:build-classpath -Dmdep.includeScope=test \
  -Dmdep.outputFile=target/config-reload-classpath.txt
CLASSPATH="core/target/test-classes:core/target/classes"
CLASSPATH="$CLASSPATH:$(cat core/target/config-reload-classpath.txt)"
java -ea -Xms256m -Xmx256m -cp "$CLASSPATH" \
  com.datastax.oss.driver.internal.core.config.typesafe.ConfigReloadBenchmark 100 100
```

The first argument is the number of scheduled ticks; the second is the number of configuration
profiles. An optional third argument sets the sample count (default 2). Samples alternate disabled
and enabled measurement order and print that order alongside the raw results. Run the same
source on the base and fixed production classes in fresh JVMs. Disable logging for timing
comparisons with your usual Logback configuration.

The harness captures the actual production `scheduleAtFixedRate` callback and runs each tick on
the admin executor without waiting for the five-minute interval. Each counted supplier invocation
uses the production `fromString` supplier: cache invalidation, parsing, reference fallback merging
and resolution. Production reload comparison also runs. Initial loading is counted separately and
excluded from supplier timing. A reloadable warmup precedes disabled and enabled measurements.
The enabled measurement is a control for unchanged reload behavior.

With 100 ticks and 100 profiles, six base samples each scheduled one task and made 100 background
supplier calls for a disabled loader. Supplier work is reported for each executed sample. The fixed
loader schedules no task and makes no background calls; its supplier time is `not-executed`.
The reloadable control still schedules one task and makes 100 calls in both versions.

These are deterministic work counts and local supplier timings. They measure avoided background
configuration work, not request throughput, real timer latency or a whole-session speedup. Default
scheduling normally spreads these 100 ticks over 500 minutes for one initialized loader.
