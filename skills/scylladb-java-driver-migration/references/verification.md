# Verification

How to check a 3.x to 4.x migration before calling it done. A migration that compiles can still fail
at startup, write nulls differently, drop a consistency level, or lose shard-aware routing. Run
every section below, and report to the user what was checked and what was not.

## 1. Build Checks

1. The project compiles with the 4.x artifacts and with the Java version from
   [coordinates-and-build](coordinates-and-build.md#java-version).
2. The driver-imports grep and the build-files grep from SKILL.md return nothing, apart from
   exclusions added for item 3. The Guava grep may still match if the build declares Guava directly;
   see [coordinates-and-build](coordinates-and-build.md#guava).
3. The resolved dependency tree has no 3.x driver and no upstream 4.x driver:

```bash
# Maven
mvn dependency:tree | grep -E 'scylla-driver|cassandra-driver|com\.datastax\.oss:java-driver|org\.apache\.cassandra:java-driver'
# Gradle (single-project build)
./gradlew dependencies --configuration runtimeClasspath | grep -E 'scylla-driver|cassandra-driver|com\.datastax\.oss:java-driver|org\.apache\.cassandra:java-driver'
# Gradle (multi-project build, once per subproject)
./gradlew :<project>:dependencies --configuration runtimeClasspath | grep -E 'scylla-driver|cassandra-driver|com\.datastax\.oss:java-driver|org\.apache\.cassandra:java-driver'
```

In a multi-project Gradle build, `./gradlew dependencies` at the root inspects only the root
project, not its subprojects. List the subprojects with `./gradlew projects` and run the
per-subproject command for each one that uses the driver.

Check that the Maven or Gradle command itself succeeded first: a failed build also makes `grep`
print nothing. Then the output must be empty. A hit means another dependency pulls in a driver;
exclude it there, or tell the user if that library itself needs 3.x.

When the 4.x code is in a new module next to the 3.x code, items 2 and 3 cover only that module. Run
the greps on its directory. For the tree, run
`mvn -pl <module-dir> -am dependency:tree -DoutputFile=target/dependency-tree.txt` from the build
root, then the grep on `<module-dir>/target/dependency-tree.txt` alone: Maven also writes a tree for
each module the new one depends on. With Gradle, pipe
`./gradlew :<project>:dependencies --configuration runtimeClasspath` into the grep.

4. The project's own tests pass. Do not delete or skip a failing test to make the build green; a
   failure after migration usually points to one of the behavior changes in the Rules section of
   SKILL.md.

## 2. Run Against ScyllaDB

Unit tests with mocked sessions do not exercise codecs, the mapper, or routing. Run the application,
or its integration tests, against a real ScyllaDB node: a test environment the user names, or a
local node in Docker. The checks below write and overwrite rows, so never run them against a
production or shared cluster unless the user explicitly confirms. To start a local node:

```bash
docker run --name scylla -d -p 127.0.0.1:9042:9042 scylladb/scylla --smp 2 --memory 2G --overprovisioned 1
docker exec scylla nodetool status   # wait until the node shows UN
```

- The local datacenter of this container is `datacenter1`. Use it for `withLocalDatacenter` or
  `basic.load-balancing-policy.local-datacenter` in the test configuration only; keep the user's
  production value.
- `-p 127.0.0.1:9042:9042` publishes CQL on loopback only, so other hosts cannot reach the test
  node. Connect to `127.0.0.1:9042`.
- `--smp 2` gives the node two shards, so the shard-awareness check below has something to see.
- When done, ask the user before you remove the container with `docker rm -f scylla`.

## 3. Behavior Checks

For each entity or table the code touches, write one row through the migrated code, read it back
through the migrated code, and check it with `cqlsh` (`docker exec -it scylla cqlsh`). `cqlsh` alone
does not exercise the 4.x codecs or mapper. Compare with what the 3.x code would have written.

| Check | What a failure looks like |
| --- | --- |
| Every `timestamp`, `date`, and `time` column is written and read | `CodecNotFoundException` at runtime; see [types-and-codecs](types-and-codecs.md) |
| Columns with enum or JSON codecs are written and read | `CodecNotFoundException` for the custom type |
| Mapped entities write to the existing column names | DAO creation fails with `has missing columns: [first_name]`; see [object-mapper](object-mapper.md) |
| Save an entity with a non-null field, then save it again with that field `null` | The column keeps its old value instead of becoming null, or the reverse |
| Statements that set a consistency level, page size, or timeout | The setting is silently ignored; see [statements-and-results](statements-and-results.md) |
| Queries that page through many rows | Only the first page comes back in async code |

To confirm that a statement option survived the port, print it from the statement the driver
actually ran:

```java
ResultSet rs = session.execute(stmt);
Statement<?> ran = (Statement<?>) rs.getExecutionInfo().getRequest();
System.out.println(ran.getConsistencyLevel()); // null: the profile default applies
```

## 4. Shard-Aware Routing

The 4.x `com.scylladb` driver routes each request to the right shard. Code that uses only the common
API also runs on the upstream driver, without shard awareness, so check it explicitly. The check
uses `getShardingInfo()`, which exists only in the ScyllaDB driver; if it does not compile, the
build resolved an upstream driver.

```java
for (Node node : session.getMetadata().getNodes().values()) {
  NodeShardingInfo sharding = node.getShardingInfo();
  System.out.printf("%s shards=%s connections=%d%n", node.getEndPoint(),
      sharding == null ? "none" : sharding.getShardsCount(), node.getOpenConnections());
}
```

- With the default pool size, a node started with N shards shows `shards=N` and N connections, and
  the node that holds the control connection one more: `shards=2` and 3 connections for the
  `--smp 2` container above. Right after the session starts, a pool can still be filling: if a count
  is short, read it again in the same session for up to a minute, and report it if it stays short.
  Nodes outside the local datacenter are ignored by default, have no pool, and show
  `shards=none connections=0`; skip them.
- Shard-aware routing needs a routing key on each request. A bound statement from a prepared
  statement computes one from its partition key; a `SimpleStatement` or a
  `session.execute(String, ...)` call has none, so the driver cannot pick a replica or shard for it.
  For the application's main queries, check that `getRoutingKey()` or `getRoutingToken()` is not
  `null`, and that the request has a keyspace: `getKeyspace()`, `getRoutingKeyspace()`, or the
  session's. For tables that use tablets, also check that `getRoutingTable()` is not `null`, or the
  driver cannot route to the tablet's replicas. Prefer prepared statements on hot paths: a bound
  statement gets a routing key only when every partition key column is a bind marker with `=`
  (`pk1 = ? AND pk2 = ?`) and each is bound to a non-null value. A literal in a key column
  (`pk1 = 1 AND pk2 = ?`) or `IN` on a key column leaves it without one, so keep the checks above
  rather than relying on the query's shape.
- `getShardingInfo()` is `null` before the node's pool is created, so run the check after the first
  query. `shards=none` after that means the driver got no sharding information from the node.

## 5. Before Reporting Done

Tell the user:

- which checks ran, and which could not run (for example, no access to their cluster);
- every behavior change you kept or decided on: request timeout, mapper naming strategy, null saving
  strategy, and any `ALLOW FILTERING` query you flagged;
- which settings moved from code to `application.conf`, so they are deployed with the application.
