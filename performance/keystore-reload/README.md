# Keystore reload check benchmark

This standalone harness calls the production `ReloadingKeyManagerFactory.reload()` operation on
an unchanged valid JKS file after a successful initial reload. It includes reading the file,
SHA-256 hashing, synchronization and the unchanged-content comparison. Keystore construction and
initial loading are outside the timed region. No Cassandra or Scylla server is required.

Build the revision to measure with JDK 17, then obtain its dependency classpath:

```shell
export JAVA_HOME=/path/to/jdk-17
export PATH="$JAVA_HOME/bin:$PATH"
mvn -B -pl core -am install -DskipTests
mvn -B -pl core dependency:build-classpath -Dmdep.outputFile=/tmp/reload-dependencies.txt
performance/keystore-reload/run.sh core/target/classes \
  /tmp/reload-dependencies.txt 1024 /tmp/reload-run
```

Run the same harness against separately compiled baseline and patched classes. Use 32, 1024 and
8192 certificate entries. Each process warms up for one second and reports five half-second
samples; run three fresh JVMs per revision and size, alternating revision order between pairs.
The script disables logging and fixes heap size at 256 MiB. Keep generated output outside Git.

The file remains unchanged throughout timing and normally resides in the filesystem cache. This
isolates recurring background checks, including cached reads; it does not measure cold storage,
changed-file parsing, TLS handshakes, scheduler delay or application request throughput. Timing
includes loop and clock overhead, and results depend on filesystem, JDK, CPU and SHA extensions.
The factory's existing tests exercise changed and unchanged stores and reload failures separately.

The harness assumes reloads succeed. Because `reload()` catches exceptions and timing disables
logging, failed reads are not detected by the harness and invalidate the measurements.
