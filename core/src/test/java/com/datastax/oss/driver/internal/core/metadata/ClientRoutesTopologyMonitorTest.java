/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datastax.oss.driver.internal.core.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import com.datastax.oss.driver.api.core.config.ClientRouteProxy;
import com.datastax.oss.driver.api.core.config.ClientRoutesConfig;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.metadata.EndPoint;
import com.datastax.oss.driver.internal.core.adminrequest.AdminResult;
import com.datastax.oss.driver.internal.core.adminrequest.AdminRow;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.clientroutes.ClientRouteRecord;
import com.datastax.oss.driver.internal.core.context.EventBus;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.control.ControlConnection;
import com.datastax.oss.driver.internal.core.util.concurrent.CompletableFutures;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.MalformedInputException;
import java.time.Duration;
import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;
import org.slf4j.LoggerFactory;

@RunWith(MockitoJUnitRunner.class)
public class ClientRoutesTopologyMonitorTest {

  @Mock private InternalDriverContext context;
  @Mock private ControlConnection controlConnection;
  @Mock private DriverConfig driverConfig;
  @Mock private DriverExecutionProfile defaultProfile;
  @Mock private Appender<ILoggingEvent> appender;

  private TestableClientRoutesTopologyMonitor handler;
  private Logger logger;
  private Level initialLogLevel;

  /**
   * Subclass exposing package-private {@code resolvedRoutesCache} so tests can inject test data,
   * and overriding {@link #runAdminQuery} to capture the client-routes query without touching the
   * network. Other query paths inherited from {@code DefaultTopologyMonitor} are not intercepted.
   */
  @SuppressWarnings("NewClassNamingConvention")
  static class TestableClientRoutesTopologyMonitor extends ClientRoutesTopologyMonitor {
    final List<String> capturedQueries = new ArrayList<>();
    final AtomicInteger activeQueries = new AtomicInteger();
    final AtomicInteger maxActiveQueries = new AtomicInteger();
    final AtomicInteger removeRouteCalls = new AtomicInteger();

    private static final AdminResult EMPTY_RESULT = AdminResultTestHelper.mockResult();

    volatile AdminResult nextQueryResult = EMPTY_RESULT;
    volatile boolean failNextQuery = false;
    volatile boolean throwOnNextQuery = false;

    /**
     * Answers a query from its text instead of returning a fixed result, so a test can model the
     * server rather than the driver: a row comes back only when the query actually asks for the
     * connection that holds it. Takes precedence over {@link #nextQueryResult} when set.
     */
    volatile Function<String, AdminResult> resultForQuery = null;

    TestableClientRoutesTopologyMonitor(InternalDriverContext ctx, ClientRoutesConfig cfg) {
      super(ctx, cfg);
    }

    void setRoutes(Map<UUID, ClientRouteRecord> routes) {
      setResolvedRoutes(routes);
    }

    Map<UUID, ClientRouteRecord> getRoutes() {
      return getResolvedRoutes();
    }

    void mergeRoutesForTest(Map<UUID, ClientRouteRecord> incoming) {
      mergeRoutes(incoming);
    }

    void removeRouteForTest(UUID hostId) {
      removeRoute(hostId);
    }

    void removeRoutesForTest(Set<UUID> hostIds) {
      removeRoutes(hostIds);
    }

    @Override
    void removeRoute(UUID hostId) {
      removeRouteCalls.incrementAndGet();
      super.removeRoute(hostId);
    }

    void setNextQueryResult(AdminResult result) {
      this.nextQueryResult = result;
    }

    String lastCapturedQuery() {
      return capturedQueries.get(capturedQueries.size() - 1);
    }

    CompletionStage<AdminResult> trackQuery(CompletionStage<AdminResult> result) {
      int active = activeQueries.incrementAndGet();
      maxActiveQueries.accumulateAndGet(active, Math::max);
      return result.whenComplete((ignored, error) -> activeQueries.decrementAndGet());
    }

    @Override
    @NonNull
    protected CompletionStage<AdminResult> runAdminQuery(
        @NonNull DriverChannel channel, @NonNull String queryString, @NonNull Duration timeout) {
      capturedQueries.add(queryString);
      if (throwOnNextQuery) {
        // Fails *synchronously*, rather than returning a failed stage
        throw new IllegalStateException("simulated synchronous failure");
      }
      if (failNextQuery) {
        CompletableFuture<AdminResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("simulated failure"));
        return failed;
      }
      Function<String, AdminResult> answer = resultForQuery;
      if (answer != null) {
        return CompletableFuture.completedFuture(answer.apply(queryString));
      }
      return CompletableFuture.completedFuture(nextQueryResult);
    }
  }

  private EventBus eventBus;
  private String connectionId;

  @Before
  public void setup() {
    eventBus = new EventBus("test");
    connectionId = UUID.randomUUID().toString();

    when(context.getSessionName()).thenReturn("test-session");
    when(context.getEventBus()).thenReturn(eventBus);
    when(context.getControlConnection()).thenReturn(controlConnection);
    when(context.getConfig()).thenReturn(driverConfig);
    when(driverConfig.getDefaultProfile()).thenReturn(defaultProfile);
    when(defaultProfile.getDuration(DefaultDriverOption.CONTROL_CONNECTION_TIMEOUT))
        .thenReturn(Duration.ofSeconds(5));
    when(defaultProfile.getBoolean(DefaultDriverOption.RECONNECT_ON_INIT)).thenReturn(false);
    when(context.getSslEngineFactory()).thenReturn(Optional.empty());
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connectionId, "host1"))
            .build();
    handler = new TestableClientRoutesTopologyMonitor(context, config);

    logger = (Logger) LoggerFactory.getLogger(ClientRoutesTopologyMonitor.class);
    initialLogLevel = logger.getLevel();
    // This class is chatty at DEBUG; INFO keeps the captured events to the ones worth asserting on.
    logger.setLevel(Level.INFO);
    logger.addAppender(appender);
  }

  @After
  public void teardown() {
    logger.detachAppender(appender);
    logger.setLevel(initialLogLevel);
  }

  /**
   * The messages logged at {@code level} so far. Captures into a fresh {@link ArgumentCaptor} each
   * call, since a shared one accumulates across verifications and would report every event twice on
   * the second call.
   */
  private List<String> loggedAt(Level level) {
    ArgumentCaptor<ILoggingEvent> captor = ArgumentCaptor.forClass(ILoggingEvent.class);
    verify(appender, atLeast(0)).doAppend(captor.capture());
    List<String> messages = new ArrayList<>();
    for (ILoggingEvent event : captor.getAllValues()) {
      if (event.getLevel() == level) {
        messages.add(event.getFormattedMessage());
      }
    }
    return messages;
  }

  /**
   * Stubs the control connection for init and calls {@link
   * TestableClientRoutesTopologyMonitor#init()}. Only tests that exercise the reconnect / event
   * path need this; tests that manipulate the routes cache directly should not call it.
   */
  private void initHandler() {
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    handler.init();
  }

  /**
   * Mocks a {@code system.client_routes} row. Stubs are lenient because callers use only the
   * columns their scenario reaches, and the class runs under the strict {@link MockitoJUnitRunner}.
   * A null {@code hostId}, {@code address}, {@code port} or {@code connectionId} makes the
   * corresponding {@code isNull()} answer true, which is what {@link AdminRow} answers for an
   * absent column as well as for an unset cell.
   */
  private static AdminRow mockRouteRow(
      UUID hostId, String address, String portColumn, Integer port, String connectionId) {
    AdminRow row = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(row.isNull("host_id")).thenReturn(hostId == null);
    Mockito.lenient().when(row.getUuid("host_id")).thenReturn(hostId);
    Mockito.lenient().when(row.isNull("address")).thenReturn(address == null);
    Mockito.lenient().when(row.getString("address")).thenReturn(address);
    Mockito.lenient().when(row.isNull(portColumn)).thenReturn(port == null);
    Mockito.lenient().when(row.getInteger(portColumn)).thenReturn(port);
    Mockito.lenient().when(row.isNull("connection_id")).thenReturn(connectionId == null);
    Mockito.lenient().when(row.getString("connection_id")).thenReturn(connectionId);
    return row;
  }

  /** Shorthand for the non-SSL case with no {@code connection_id}. */
  private static AdminRow mockRouteRow(UUID hostId, String address, Integer port) {
    return mockRouteRow(hostId, address, "port", port, null);
  }

  // ---- resolve() -------------------------------------------------------

  @Test
  public void should_return_null_for_unknown_host_id() throws UnknownHostException {
    assertThat(handler.resolve(UUID.randomUUID())).isNull();
  }

  @Test
  public void should_resolve_known_host_id() throws UnknownHostException {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    InetSocketAddress result = handler.resolve(hostId);

    assertThat(result).isNotNull();
    assertThat(result.getPort()).isEqualTo(9042);
  }

  @Test
  public void should_throw_after_close() {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    handler.close();

    assertThatThrownBy(() -> handler.resolve(hostId))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("closed");
  }

  @Test
  public void should_throw_for_unresolvable_hostname() {
    UUID hostId = UUID.randomUUID();
    // Use a hostname guaranteed not to resolve
    handler.setRoutes(
        ImmutableMap.of(
            hostId, new ClientRouteRecord(hostId, "this.host.does.not.exist.invalid", 9042)));

    assertThatThrownBy(() -> handler.resolve(hostId)).isInstanceOf(UnknownHostException.class);
  }

  @Test
  public void should_refresh_updates_routes() throws UnknownHostException {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();

    handler.setRoutes(ImmutableMap.of(hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042)));
    assertThat(handler.resolve(hostId1)).isNotNull();
    assertThat(handler.resolve(hostId2)).isNull();

    // Simulate a refresh that swaps in a different set of routes
    handler.setRoutes(ImmutableMap.of(hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042)));

    assertThat(handler.resolve(hostId1)).isNull();
    assertThat(handler.resolve(hostId2)).isNotNull();
  }

  // ---- Merge behavior tests -----------------------------------------------

  @Test
  public void should_preserve_existing_routes_on_merge() throws UnknownHostException {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();
    UUID hostId3 = UUID.randomUUID();

    // Initial routes: hostId1 and hostId2
    handler.setRoutes(
        ImmutableMap.of(
            hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042),
            hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042)));

    // Verify initial state
    assertThat(handler.resolve(hostId1).getPort()).isEqualTo(9042);
    assertThat(handler.resolve(hostId2).getPort()).isEqualTo(9042);
    assertThat(handler.resolve(hostId3)).isNull();

    // Simulate a targeted merge that adds hostId3
    Map<UUID, ClientRouteRecord> incoming = new HashMap<>();
    incoming.put(hostId3, new ClientRouteRecord(hostId3, "127.0.0.3", 9043));
    handler.mergeRoutesForTest(incoming);

    // All three hosts should now be resolvable
    assertThat(handler.resolve(hostId1).getPort()).isEqualTo(9042);
    assertThat(handler.resolve(hostId2).getPort()).isEqualTo(9042);
    assertThat(handler.resolve(hostId3).getPort()).isEqualTo(9043);
  }

  @Test
  public void should_update_existing_route_on_merge() throws UnknownHostException {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();

    // Initial routes
    handler.setRoutes(
        ImmutableMap.of(
            hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042),
            hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042)));

    // Verify initial port
    assertThat(handler.resolve(hostId1).getPort()).isEqualTo(9042);
    assertThat(handler.resolve(hostId2).getPort()).isEqualTo(9042);

    // Simulate a targeted update that changes hostId1's port
    Map<UUID, ClientRouteRecord> incoming = new HashMap<>();
    incoming.put(hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9999));
    handler.mergeRoutesForTest(incoming);

    // hostId1 should have new port, hostId2 should be unchanged
    assertThat(handler.resolve(hostId1).getPort()).isEqualTo(9999);
    assertThat(handler.resolve(hostId2).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_keep_snapshot_for_empty_and_equal_merges() {
    UUID hostId = UUID.randomUUID();
    ClientRouteRecord original = new ClientRouteRecord(hostId, "127.0.0.1", 9042);
    handler.setRoutes(ImmutableMap.of(hostId, original));
    Map<UUID, ClientRouteRecord> snapshot = handler.getRoutes();

    handler.mergeRoutesForTest(Collections.emptyMap());
    assertThat(handler.getRoutes()).isSameAs(snapshot);
    handler.mergeRoutesForTest(
        ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    assertThat(handler.getRoutes()).isSameAs(snapshot);
    assertThat(handler.getRoutes().get(hostId)).isSameAs(original);
  }

  @Test
  public void should_not_traverse_cached_entries_for_empty_merge() throws Exception {
    assertNoCacheTraversal(false);
  }

  @Test
  public void should_not_traverse_cached_entries_for_equal_merge() throws Exception {
    assertNoCacheTraversal(true);
  }

  @SuppressWarnings("unchecked")
  private void assertNoCacheTraversal(boolean equal) throws Exception {
    Field field = ClientRoutesTopologyMonitor.class.getDeclaredField("resolvedRoutesCache");
    field.setAccessible(true);
    AtomicReference<Map<UUID, ClientRouteRecord>> cache =
        (AtomicReference<Map<UUID, ClientRouteRecord>>) field.get(handler);
    UUID hostId = UUID.randomUUID();
    AtomicInteger traversals = new AtomicInteger();
    Map<UUID, ClientRouteRecord> snapshot =
        new HashMap<UUID, ClientRouteRecord>() {
          @Override
          public Set<Entry<UUID, ClientRouteRecord>> entrySet() {
            traversals.incrementAndGet();
            return super.entrySet();
          }
        };
    snapshot.put(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042));
    cache.set(Collections.unmodifiableMap(snapshot));

    handler.mergeRoutesForTest(
        equal
            ? ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042))
            : Collections.emptyMap());
    assertThat(traversals).hasValue(0);
  }

  @Test
  public void should_retain_equal_records_when_publishing_changed_merge() {
    UUID unchangedHost = UUID.randomUUID();
    UUID changedHost = UUID.randomUUID();
    ClientRouteRecord original = new ClientRouteRecord(unchangedHost, "127.0.0.1", 9042);
    ClientRouteRecord previous = new ClientRouteRecord(changedHost, "127.0.0.2", 9042);
    ClientRouteRecord replacement = new ClientRouteRecord(changedHost, "127.0.0.2", 9142);
    handler.setRoutes(ImmutableMap.of(unchangedHost, original, changedHost, previous));
    Map<UUID, ClientRouteRecord> snapshot = handler.getRoutes();

    handler.mergeRoutesForTest(
        ImmutableMap.of(
            unchangedHost,
            new ClientRouteRecord(unchangedHost, "127.0.0.1", 9042),
            changedHost,
            replacement));

    assertThat(handler.getRoutes().get(unchangedHost)).isSameAs(original);
    assertThat(handler.getRoutes().get(changedHost)).isSameAs(replacement);
    assertThat(snapshot.get(changedHost)).isSameAs(previous);
    assertThatThrownBy(() -> handler.getRoutes().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void should_preserve_null_mapping_equality_and_insert_absent_null_mapping() {
    UUID existingHost = UUID.randomUUID();
    UUID absentHost = UUID.randomUUID();
    handler.setRoutes(Collections.singletonMap(existingHost, null));
    Map<UUID, ClientRouteRecord> snapshot = handler.getRoutes();

    handler.mergeRoutesForTest(Collections.singletonMap(existingHost, null));
    assertThat(handler.getRoutes()).isSameAs(snapshot);
    handler.mergeRoutesForTest(Collections.singletonMap(absentHost, null));

    assertThat(handler.getRoutes()).containsKeys(existingHost, absentHost);
    assertThat(handler.getRoutes().get(absentHost)).isNull();
    assertThat(snapshot).doesNotContainKey(absentHost);
  }

  @Test
  public void should_merge_candidate_with_concurrent_winner() {
    UUID oldHost = UUID.randomUUID();
    UUID newHost = UUID.randomUUID();
    UUID winnerHost = UUID.randomUUID();
    ClientRouteRecord original = new ClientRouteRecord(oldHost, "127.0.0.1", 9042);
    ClientRouteRecord added = new ClientRouteRecord(newHost, "127.0.0.2", 9042);
    ClientRouteRecord winnerOnly = new ClientRouteRecord(winnerHost, "127.0.0.3", 9042);
    handler.setRoutes(ImmutableMap.of(oldHost, original));
    Map<UUID, ClientRouteRecord> incoming =
        new AbstractMap<UUID, ClientRouteRecord>() {
          @Override
          public Set<Entry<UUID, ClientRouteRecord>> entrySet() {
            handler.setRoutes(
                ImmutableMap.of(
                    oldHost,
                    new ClientRouteRecord(oldHost, "127.0.0.1", 9999),
                    winnerHost,
                    winnerOnly));
            return Collections.singletonMap(newHost, added).entrySet();
          }
        };

    handler.mergeRoutesForTest(incoming);

    assertThat(handler.getRoutes())
        .containsEntry(newHost, added)
        .containsEntry(winnerHost, winnerOnly);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void should_stop_after_ten_merge_collisions() throws Exception {
    Field field = ClientRoutesTopologyMonitor.class.getDeclaredField("resolvedRoutesCache");
    field.setAccessible(true);
    AtomicReference<Map<UUID, ClientRouteRecord>> cache =
        (AtomicReference<Map<UUID, ClientRouteRecord>>) field.get(handler);
    UUID hostId = UUID.randomUUID();
    AtomicInteger copies = new AtomicInteger();
    class CollidingMap extends HashMap<UUID, ClientRouteRecord> {
      CollidingMap() {
        put(new UUID(0, 0), new ClientRouteRecord(new UUID(0, 0), "127.0.0.2", 9042));
      }

      @Override
      public Set<Entry<UUID, ClientRouteRecord>> entrySet() {
        copies.incrementAndGet();
        cache.set(new CollidingMap());
        return super.entrySet();
      }
    }
    cache.set(new CollidingMap());

    handler.mergeRoutesForTest(
        ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    assertThat(copies).hasValue(10);
    assertThat(handler.getRoutes()).doesNotContainKey(hostId);
    assertThat(loggedAt(Level.WARN)).anyMatch(message -> message.contains("after 10 CAS attempts"));
  }

  @Test
  public void should_return_configured_connection_ids() {
    // The handler was created with one endpoint in setup()
    ClientRoutesConfig cfg = handler.getClientRoutesConfig();
    assertThat(cfg.getEndpoints()).hasSize(1);
    assertThat(cfg.getEndpoints().get(0).getConnectionId()).isNotNull();
  }

  // ---- Reconnect re-query tests -------------------------------------------

  @Test
  public void should_query_routes_on_init() {
    // init() pre-loads routes; verify one query was issued
    initHandler();

    assertThat(handler.capturedQueries).hasSize(1);
    String query = handler.capturedQueries.get(0);
    assertThat(query)
        .startsWith(
            "SELECT host_id, address, port, tls_port, connection_id FROM system.client_routes");
  }

  @Test
  public void should_requery_routes_on_refresh() {
    // init() issues the first query; refresh() should issue another
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    // Simulate reconnect-triggered refresh (called by ControlConnection.onSuccessfulReconnect)
    handler.refresh();

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
  }

  @Test
  public void should_issue_full_scan_query_on_refresh() {
    initHandler();

    handler.refresh();

    // refresh() triggers queryClientRoutesAndCache(null, null) — a full scan scoped to the
    // configured connection IDs, with ALLOW FILTERING (no host_id filter)
    assertThat(handler.lastCapturedQuery())
        .contains("WHERE connection_id IN (")
        .contains(connectionId)
        .contains("ALLOW FILTERING")
        .doesNotContain("host_id IN");
  }

  @Test
  public void should_issue_targeted_query_on_client_routes_change_event_with_both_ids() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    String hostId = UUID.randomUUID().toString();
    ClientRoutesUpdateEvent event =
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.singletonList(hostId));
    eventBus.fire(event);

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
    // Both partition key components provided → no ALLOW FILTERING
    assertThat(handler.lastCapturedQuery())
        .contains("WHERE connection_id IN (")
        .contains("AND host_id IN (")
        .doesNotContain("ALLOW FILTERING");
  }

  @Test
  public void should_not_requery_routes_on_refresh_after_close() throws Exception {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    handler.close();

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // close() sets the closed flag — refresh is a no-op
    assertThat(handler.capturedQueries).hasSize(queriesAfterInit);
  }

  @Test
  public void should_not_requery_routes_on_change_event_after_close() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    handler.close();

    String hostId = UUID.randomUUID().toString();
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.singletonList(hostId)));

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit);
  }

  @Test
  public void should_requery_routes_on_multiple_refreshes() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    handler.refresh();
    handler.refresh();
    handler.refresh();

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 3);
  }

  // ---- Query building edge cases ------------------------------------------

  @Test
  public void should_issue_connection_ids_only_query_on_change_event_with_no_host_ids() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    ClientRoutesUpdateEvent event =
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.emptyList());
    eventBus.fire(event);

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
    assertThat(handler.lastCapturedQuery())
        .contains("WHERE connection_id IN (")
        .contains("ALLOW FILTERING")
        .doesNotContain("host_id IN");
  }

  @Test
  public void should_fall_back_to_configured_connection_ids_on_empty_change_event() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    ClientRoutesUpdateEvent event =
        new ClientRoutesUpdateEvent("UPDATED", Collections.emptyList(), Collections.emptyList());
    eventBus.fire(event);

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
    assertThat(handler.lastCapturedQuery())
        .contains(connectionId)
        .contains("ALLOW FILTERING")
        .doesNotContain("host_id IN");
  }

  // ---- CQL injection prevention tests ------------------------------------

  @Test
  public void should_escape_single_quotes_in_connection_ids() {
    String maliciousId = "id') OR 1=1 --";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(maliciousId, "host1"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();

    // Single quotes in the connection ID must be escaped (doubled)
    assertThat(h.lastCapturedQuery()).contains("'id'') OR 1=1 --'");
  }

  @Test
  public void should_release_the_refresh_slot_when_a_host_id_is_malformed() {
    // The host IDs come off the wire unvalidated, and building the query is what rejects a
    // malformed one. Thrown past the in-flight slot, that rejection left the slot held forever:
    // every later refresh returned a sentinel nothing would complete, and so did the node list
    // refresh the control connection chains onto it on every reconnect.
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList("not-a-uuid; DROP TABLE foo")));

    // The refresh is dropped -- the ID is still rejected, and nothing reaches the server.
    assertThat(handler.capturedQueries).hasSize(queriesAfterInit);
    assertThat(loggedAt(Level.WARN)).filteredOn(m -> m.contains("Invalid host ID")).hasSize(1);

    // ...but the monitor is still usable, which is the part the throw used to cost.
    String hostId = UUID.randomUUID().toString();
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.singletonList(hostId)));

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
    assertThat(handler.lastCapturedQuery()).contains(hostId);
  }

  @Test
  public void should_accept_valid_uuid_host_ids() {
    initHandler();
    int queriesAfterInit = handler.capturedQueries.size();

    String hostId = UUID.randomUUID().toString();
    ClientRoutesUpdateEvent event =
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.singletonList(hostId));
    eventBus.fire(event);

    assertThat(handler.capturedQueries).hasSize(queriesAfterInit + 1);
    assertThat(handler.lastCapturedQuery()).contains("host_id IN (" + hostId + ")");
  }

  // ---- Refresh queue tests --------------------------------------------------

  /**
   * Creates a handler whose first post-init query blocks on a delayed future. Subsequent queries
   * (from queue drains) complete immediately with the provided empty result.
   */
  private TestableClientRoutesTopologyMonitor createDelayedHandler(
      CompletableFuture<AdminResult> delayedFuture, AdminResult emptyResult) {
    return createDelayedHandler(
        delayedFuture,
        emptyResult,
        new AtomicReference<>(CompletableFuture.completedFuture(emptyResult)));
  }

  private TestableClientRoutesTopologyMonitor createDelayedHandler(
      CompletableFuture<AdminResult> delayedFuture,
      AdminResult emptyResult,
      AtomicReference<CompletionStage<AdminResult>> followingQuery) {
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connectionId, "host1"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config) {
          volatile boolean initDone = false;
          volatile boolean firstPostInitDone = false;

          @Override
          @NonNull
          protected CompletionStage<AdminResult> runAdminQuery(
              @NonNull DriverChannel channel,
              @NonNull String queryString,
              @NonNull Duration timeout) {
            capturedQueries.add(queryString);
            if (!initDone) {
              initDone = true;
              return trackQuery(CompletableFuture.completedFuture(emptyResult));
            }
            if (!firstPostInitDone) {
              firstPostInitDone = true;
              return trackQuery(delayedFuture);
            }
            return trackQuery(followingQuery.get());
          }
        };

    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();
    return h;
  }

  @SuppressWarnings("unchecked")
  private AtomicReference<Object> spyRefreshSlot(ClientRoutesTopologyMonitor monitor)
      throws Exception {
    Field field = ClientRoutesTopologyMonitor.class.getDeclaredField("inFlightRefresh");
    field.setAccessible(true);
    AtomicReference<Object> slot = Mockito.spy((AtomicReference<Object>) field.get(monitor));
    field.set(monitor, slot);
    return slot;
  }

  private CompletionStage<Void> refreshWithBoundedCaller(ClientRoutesTopologyMonitor monitor)
      throws Exception {
    FutureTask<CompletionStage<Void>> refresh = new FutureTask<>(monitor::refresh);
    Thread caller = new Thread(refresh, "client-routes-bounded-caller");
    try {
      caller.start();
      // Bound repeated backoff regressions, rather than a single race's scheduling latency.
      CompletionStage<Void> result = refresh.get(5, TimeUnit.SECONDS);
      caller.join(5000);
      assertThat(caller.isAlive()).isFalse();
      return result;
    } finally {
      caller.interrupt();
      caller.join(5000);
      assertThat(caller.isAlive()).isFalse();
    }
  }

  @Test
  public void should_retry_after_refresh_releases_slot_before_read() throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty);
    CompletableFuture<Void> returned = new CompletableFuture<>();
    CountDownLatch release = new CountDownLatch(1);
    CompletableFuture<Void> released = new CompletableFuture<>();
    Thread completer =
        new Thread(
            () -> {
              try {
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                delayed.complete(empty);
                released.complete(null);
              } catch (Throwable error) {
                released.completeExceptionally(error);
              }
            },
            "client-routes-completer");
    Thread caller =
        new Thread(
            () -> {
              try {
                h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
                returned.complete(null);
              } catch (Throwable error) {
                returned.completeExceptionally(error);
              }
            },
            "client-routes-caller");
    try {
      h.refresh();
      int queries = h.capturedQueries.size();
      AtomicReference<Object> slot = spyRefreshSlot(h);
      AtomicBoolean releaseOnce = new AtomicBoolean(true);
      Mockito.doAnswer(
              invocation -> {
                boolean acquired = (Boolean) invocation.callRealMethod();
                if (!acquired && releaseOnce.compareAndSet(true, false)) {
                  // Complete on another thread after the real failed CAS, before the slot read.
                  release.countDown();
                  released.get(5, TimeUnit.SECONDS);
                }
                return acquired;
              })
          .when(slot)
          .compareAndSet(Mockito.isNull(), Mockito.any());
      completer.start();
      caller.start();
      returned.get(5, TimeUnit.SECONDS);
      caller.join(5000);
      completer.join(5000);
      assertThat(caller.isAlive()).isFalse();
      assertThat(completer.isAlive()).isFalse();
      assertThat(releaseOnce).isFalse();
      Mockito.verify(slot, Mockito.times(2)).compareAndSet(Mockito.isNull(), Mockito.any());
      assertThat(h.capturedQueries).hasSize(queries + 1);
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
      assertThat(h.activeQueries.get()).isZero();
    } finally {
      release.countDown();
      caller.interrupt();
      completer.interrupt();
      caller.join(5000);
      completer.join(5000);
      h.close();
      assertThat(caller.isAlive()).isFalse();
      assertThat(completer.isAlive()).isFalse();
    }
  }

  @Test
  public void should_abandon_released_slot_retry_without_clearing_interrupt() throws Exception {
    initHandler();
    AtomicReference<Object> slot = spyRefreshSlot(handler);
    Mockito.doReturn(false).when(slot).compareAndSet(Mockito.isNull(), Mockito.any());
    int queries = handler.capturedQueries.size();
    try {
      Thread.currentThread().interrupt();
      assertThat(handler.refresh().toCompletableFuture()).isCompleted();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(handler.capturedQueries).hasSize(queries);
      Mockito.verify(slot).compareAndSet(Mockito.isNull(), Mockito.any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void should_bound_released_slot_retries_and_leave_monitor_usable() throws Exception {
    initHandler();
    AtomicReference<Object> slot = spyRefreshSlot(handler);
    Mockito.doReturn(false).when(slot).compareAndSet(Mockito.isNull(), Mockito.any());
    int queries = handler.capturedQueries.size();
    assertThat(refreshWithBoundedCaller(handler).toCompletableFuture()).isCompleted();
    assertThat(handler.capturedQueries).hasSize(queries);
    Mockito.verify(slot, Mockito.times(30)).compareAndSet(Mockito.isNull(), Mockito.any());
    assertThat(loggedAt(Level.WARN))
        .anyMatch(message -> message.contains("CAS contention after 30 attempts"));
    Mockito.doCallRealMethod().when(slot).compareAndSet(Mockito.isNull(), Mockito.any());
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.capturedQueries).hasSize(queries + 1);
  }

  @Test
  public void should_coalesce_occupied_slot_even_when_caller_is_interrupted() throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty);
    try {
      h.refresh();
      int queries = h.capturedQueries.size();
      Thread.currentThread().interrupt();
      CompletionStage<Void> queued = h.refresh();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(queued.toCompletableFuture()).isNotDone();
      assertThat(h.capturedQueries).hasSize(queries);
      Thread.interrupted();
      delayed.complete(empty);
      queued.toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertThat(h.capturedQueries).hasSize(queries + 1);
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
    } finally {
      Thread.interrupted();
      delayed.complete(empty);
      h.close();
    }
  }

  @Test
  public void should_return_current_refresh_after_exhausting_released_slot_retries()
      throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty);
    try {
      h.refresh();
      AtomicReference<Object> slot = spyRefreshSlot(h);
      AtomicInteger reads = new AtomicInteger();
      Mockito.doReturn(false).when(slot).compareAndSet(Mockito.isNull(), Mockito.any());
      Mockito.doAnswer(
              invocation -> reads.incrementAndGet() <= 30 ? null : invocation.callRealMethod())
          .when(slot)
          .get();
      CompletionStage<Void> observed = refreshWithBoundedCaller(h);
      assertThat(observed.toCompletableFuture()).isNotDone();
      Mockito.verify(slot, Mockito.times(30)).compareAndSet(Mockito.isNull(), Mockito.any());
      Mockito.reset(slot);
      delayed.complete(empty);
      observed.toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
    } finally {
      delayed.complete(empty);
      h.close();
    }
  }

  @Test
  public void should_run_refresh_enqueued_after_in_flight_completion() throws Exception {
    assertLateEnqueueIsDrained(false, false);
  }

  @Test
  public void should_run_refresh_enqueued_after_in_flight_failure() throws Exception {
    assertLateEnqueueIsDrained(true, false);
  }

  @Test
  public void should_discard_late_enqueue_after_close() throws Exception {
    assertLateEnqueueIsDrained(false, true);
  }

  private void assertLateEnqueueIsDrained(boolean fail, boolean close) throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    CompletableFuture<AdminResult> rescued = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    AtomicReference<CompletionStage<AdminResult>> followingQuery =
        new AtomicReference<>(CompletableFuture.completedFuture(empty));
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty, followingQuery);
    try {
      int initialQueries = h.capturedQueries.size();
      h.refresh();

      CountDownLatch coalescing = new CountDownLatch(1);
      CountDownLatch resume = new CountDownLatch(1);
      AtomicBoolean pause = new AtomicBoolean();
      String hostId = UUID.randomUUID().toString();
      List<String> hostIds =
          new AbstractList<String>() {
            @Override
            public String get(int index) {
              return Collections.singletonList(hostId).get(index);
            }

            @Override
            public int size() {
              return 1;
            }

            @Override
            public boolean isEmpty() {
              if (pause.compareAndSet(true, false)) {
                coalescing.countDown();
                try {
                  assertThat(resume.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              }
              return false;
            }
          };
      ClientRoutesUpdateEvent event = Mockito.mock(ClientRoutesUpdateEvent.class);
      when(event.getConnectionIds()).thenReturn(Collections.singletonList(connectionId));
      when(event.getHostIds()).thenReturn(hostIds);
      eventBus.fire(event);

      // Pause inside coalescing, after the caller captured the in-flight sentinel but before its
      // queue update can succeed. Unless closed, the real drainer takes the old request and
      // completes both queries.
      pause.set(true);
      CompletableFuture<Void> caller = CompletableFuture.runAsync(() -> h.refresh());
      try {
        assertThat(coalescing.await(5, TimeUnit.SECONDS)).isTrue();
        if (close) {
          h.close();
        }
        if (fail) {
          delayed.completeExceptionally(new IllegalStateException("simulated query failure"));
        } else {
          delayed.complete(empty);
        }
        assertThat(h.capturedQueries).hasSize(initialQueries + (close ? 1 : 2));
        followingQuery.set(rescued);
      } finally {
        resume.countDown();
        caller.get(5, TimeUnit.SECONDS);
      }
      // Resuming the failed atomic update enqueues after the old sentinel already completed. No
      // unrelated refresh is fired to rescue it; unless closed, the handoff starts a query that
      // stays pending.
      assertThat(h.capturedQueries).hasSize(initialQueries + (close ? 1 : 3));
      if (!close) {
        assertThat(h.activeQueries.get()).isEqualTo(1);
        h.refresh();
        assertThat(h.capturedQueries).hasSize(initialQueries + 3);
        assertThat(h.activeQueries.get()).isEqualTo(1);
        followingQuery.set(CompletableFuture.completedFuture(empty));
        rescued.complete(empty);
        assertThat(h.capturedQueries).hasSize(initialQueries + 4);
        assertThat(h.activeQueries.get()).isZero();
      }
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
    } finally {
      h.close();
    }
  }

  @Test
  public void should_drain_refresh_reentered_from_completion_before_next_query_starts()
      throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    CompletableFuture<AdminResult> drained = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    AtomicReference<CompletionStage<AdminResult>> followingQuery = new AtomicReference<>(drained);
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty, followingQuery);
    try {
      int initialQueries = h.capturedQueries.size();
      CompletionStage<Void> first = h.refresh();
      h.refresh();
      CompletableFuture<Void> reentered = first.thenRun(() -> h.refresh()).toCompletableFuture();

      delayed.complete(empty);
      reentered.get(5, TimeUnit.SECONDS);
      assertThat(h.capturedQueries).hasSize(initialQueries + 2);
      assertThat(h.activeQueries.get()).isEqualTo(1);
      h.refresh();
      assertThat(h.capturedQueries).hasSize(initialQueries + 2);
      followingQuery.set(CompletableFuture.completedFuture(empty));
      drained.complete(empty);
      assertThat(h.capturedQueries).hasSize(initialQueries + 3);
      h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertThat(h.capturedQueries).hasSize(initialQueries + 4);
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
    } finally {
      h.close();
    }
  }

  @Test
  public void should_keep_refresh_ownership_when_caller_cancels() throws Exception {
    assertCallerCannotCompleteRefresh(caller -> assertThat(caller.cancel(false)).isTrue());
  }

  @Test
  public void should_keep_refresh_ownership_when_caller_completes() throws Exception {
    assertCallerCannotCompleteRefresh(caller -> assertThat(caller.complete(null)).isTrue());
  }

  @Test
  public void should_keep_refresh_ownership_when_caller_completes_exceptionally() throws Exception {
    assertCallerCannotCompleteRefresh(
        caller ->
            assertThat(caller.completeExceptionally(new IllegalStateException("caller failure")))
                .isTrue());
  }

  private void assertCallerCannotCompleteRefresh(Consumer<CompletableFuture<Void>> completeCaller)
      throws Exception {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty);
    try {
      int initialQueries = h.capturedQueries.size();
      CompletableFuture<Void> caller = h.refresh().toCompletableFuture();
      completeCaller.accept(caller);
      CompletionStage<Void> queued = h.refresh();
      assertThat(queued.toCompletableFuture().isDone()).isFalse();
      assertThat(h.capturedQueries).hasSize(initialQueries + 1);
      assertThat(h.activeQueries.get()).isEqualTo(1);
      delayed.complete(empty);
      queued.toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertThat(h.capturedQueries).hasSize(initialQueries + 2);
      assertThat(h.activeQueries.get()).isZero();
      assertThat(h.maxActiveQueries.get()).isEqualTo(1);
    } finally {
      h.close();
    }
  }

  @Test
  public void should_register_one_rescue_callback_for_a_burst_of_events() {
    CompletableFuture<AdminResult> delayed = new CompletableFuture<>();
    AdminResult empty = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayed, empty);
    try {
      int initialQueries = h.capturedQueries.size();
      h.refresh();
      int callerCallbacks = h.getInFlightRefreshDependentCount();
      ClientRoutesUpdateEvent event = Mockito.mock(ClientRoutesUpdateEvent.class);
      when(event.getConnectionIds()).thenReturn(Collections.emptyList());
      when(event.getHostIds()).thenReturn(Collections.emptyList());
      eventBus.fire(event);
      int callbacks = h.getInFlightRefreshDependentCount();
      assertThat(callbacks).isEqualTo(callerCallbacks + 1);
      for (int i = 0; i < 1000; i++) {
        eventBus.fire(event);
      }
      assertThat(h.getInFlightRefreshDependentCount()).isEqualTo(callbacks);
      assertThat(h.capturedQueries).hasSize(initialQueries + 1);
      delayed.complete(empty);
      assertThat(h.capturedQueries).hasSize(initialQueries + 2);
    } finally {
      h.close();
    }
  }

  @Test
  public void should_queue_and_drain_concurrent_refresh_requests() throws Exception {
    CompletableFuture<AdminResult> delayedFuture = new CompletableFuture<>();
    AdminResult emptyResult = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayedFuture, emptyResult);
    int queriesAfterInit = h.capturedQueries.size();

    // Fire two refresh requests while the first is still in-flight
    h.refresh();
    h.refresh();

    // Only one query issued so far; the second is queued
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    // Complete the in-flight query — the queued request should drain and fire a second query
    delayedFuture.complete(emptyResult);
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 2);
  }

  @Test
  public void should_coalesce_two_full_refreshes_into_one() throws Exception {
    CompletableFuture<AdminResult> delayedFuture = new CompletableFuture<>();
    AdminResult emptyResult = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayedFuture, emptyResult);
    int queriesAfterInit = h.capturedQueries.size();

    // Three full refreshes while the first is in-flight
    h.refresh();
    h.refresh();
    h.refresh();

    // Only one query in-flight; the other two coalesce into a single queued request
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    delayedFuture.complete(emptyResult);

    // Drain fires exactly one more query (not two)
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 2);
  }

  @Test
  public void should_coalesce_targeted_refreshes_and_merge_host_ids() throws Exception {
    CompletableFuture<AdminResult> delayedFuture = new CompletableFuture<>();
    AdminResult emptyResult = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayedFuture, emptyResult);
    int queriesAfterInit = h.capturedQueries.size();

    // Start a full refresh (blocks on delayedFuture)
    h.refresh();
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    // Queue two targeted events with different host IDs
    String hostIdA = UUID.randomUUID().toString();
    String hostIdB = UUID.randomUUID().toString();
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostIdA)));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostIdB)));

    // Still one query in-flight; two events coalesced into one queued request
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    delayedFuture.complete(emptyResult);

    // Drain fires one query containing both host IDs
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 2);
    String drainedQuery = h.lastCapturedQuery();
    assertThat(drainedQuery).contains("host_id IN (");
    assertThat(drainedQuery).contains(hostIdA);
    assertThat(drainedQuery).contains(hostIdB);
  }

  @Test
  public void should_upgrade_queued_targeted_to_full_when_full_arrives() throws Exception {
    CompletableFuture<AdminResult> delayedFuture = new CompletableFuture<>();
    AdminResult emptyResult = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayedFuture, emptyResult);
    int queriesAfterInit = h.capturedQueries.size();

    // Start a targeted refresh (blocks on delayedFuture)
    String hostId = UUID.randomUUID().toString();
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED", Collections.singletonList(connectionId), Collections.singletonList(hostId)));
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    // Queue a full refresh — should upgrade the queued request
    h.refresh();

    delayedFuture.complete(emptyResult);

    // The drained query should be a full refresh (no host_id filter, has ALLOW FILTERING)
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 2);
    String drainedQuery = h.lastCapturedQuery();
    assertThat(drainedQuery).doesNotContain("host_id IN");
    assertThat(drainedQuery).contains("ALLOW FILTERING");
  }

  @Test
  public void should_not_drain_queued_refresh_after_close() throws Exception {
    CompletableFuture<AdminResult> delayedFuture = new CompletableFuture<>();
    AdminResult emptyResult = AdminResultTestHelper.mockResult();
    TestableClientRoutesTopologyMonitor h = createDelayedHandler(delayedFuture, emptyResult);
    int queriesAfterInit = h.capturedQueries.size();

    // Start a refresh (blocks on delayedFuture), then queue another
    h.refresh();
    h.refresh();
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);

    // Close before the in-flight refresh completes
    h.close();
    delayedFuture.complete(emptyResult);

    // Queued request should NOT drain — only the original in-flight query ran
    assertThat(h.capturedQueries).hasSize(queriesAfterInit + 1);
  }

  // ---- Concurrent mergeRoutes CAS retry test --------------------------------

  @Test
  public void should_handle_concurrent_merge_routes() throws Exception {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();
    UUID hostId3 = UUID.randomUUID();

    handler.setRoutes(ImmutableMap.of(hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042)));

    // CyclicBarrier forces both threads to reach the merge call at roughly the same time,
    // maximising the chance of actual CAS contention on the routes cache.
    CyclicBarrier barrier = new CyclicBarrier(2);

    // Run two concurrent merges
    Thread t1 =
        new Thread(
            () -> {
              try {
                barrier.await();
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
              Map<UUID, ClientRouteRecord> incoming = new HashMap<>();
              incoming.put(hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042));
              handler.mergeRoutesForTest(incoming);
            });
    Thread t2 =
        new Thread(
            () -> {
              try {
                barrier.await();
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
              Map<UUID, ClientRouteRecord> incoming = new HashMap<>();
              incoming.put(hostId3, new ClientRouteRecord(hostId3, "127.0.0.3", 9042));
              handler.mergeRoutesForTest(incoming);
            });

    t1.start();
    t2.start();
    t1.join(5000);
    t2.join(5000);

    // All three hosts should be present regardless of CAS retry ordering
    assertThat(handler.getRoutes()).containsKeys(hostId1, hostId2, hostId3);
  }

  // ---- Null control connection channel ------------------------------------

  @Test
  public void should_not_throw_when_control_connection_channel_is_null() throws Exception {
    // controlConnection.channel() is not stubbed in setup(), so it returns null by default
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // No exception; routes cache unchanged (still empty)
    assertThat(handler.getRoutes()).isEmpty();
  }

  // ---- connectionAddr override tests ---------------------------------------

  @Test
  public void should_apply_connection_addr_override_when_connection_id_matches() throws Exception {
    String connId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    // The address column is populated deliberately: the test means "the override beats a
    // populated column", not "the override fills in for a missing one".
    AdminRow row = mockRouteRow(hostId, "original.example.com", "port", 9042, connId);

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsKey(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("override.example.com");
  }

  @Test
  public void should_not_apply_override_when_connection_id_does_not_match() throws Exception {
    String configConnId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(configConnId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    AdminRow row = mockRouteRow(hostId, "original.example.com", "port", 9042, "conn-2");

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsKey(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("original.example.com");
  }

  @Test
  public void should_not_apply_override_when_connection_id_absent() throws Exception {
    String configConnId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(configConnId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    AdminRow row = mockRouteRow(hostId, "original.example.com", 9042);

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsKey(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("original.example.com");
  }

  @Test
  public void should_selectively_apply_override_to_matching_routes_only() throws Exception {
    String connId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId1 = UUID.randomUUID();
    AdminRow matchingRow = mockRouteRow(hostId1, "original-1.example.com", "port", 9042, connId);

    UUID hostId2 = UUID.randomUUID();
    AdminRow nonMatchingRow =
        mockRouteRow(hostId2, "original-2.example.com", "port", 9042, "conn-other");

    h.setNextQueryResult(AdminResultTestHelper.mockResult(matchingRow, nonMatchingRow));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes().get(hostId1).getHostname()).isEqualTo("override.example.com");
    assertThat(h.getRoutes().get(hostId2).getHostname()).isEqualTo("original-2.example.com");
  }

  // ---- Row parsing tests --------------------------------------------------

  @Test
  public void should_skip_rows_with_null_required_fields_and_still_process_valid_rows()
      throws Exception {
    UUID validHostId = UUID.randomUUID();

    AdminRow nullRow = Mockito.mock(AdminRow.class);
    when(nullRow.isNull("host_id")).thenReturn(true);

    AdminRow validRow = mockRouteRow(validHostId, "127.0.0.1", 9042);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(nullRow, validRow));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(validHostId);
    assertThat(handler.getRoutes().get(validHostId).getHostname()).isEqualTo("127.0.0.1");
  }

  @Test
  public void should_use_regular_port_when_ssl_disabled() throws Exception {
    // Default handler has SSL disabled — should pick the regular port column
    UUID hostId = UUID.randomUUID();

    AdminRow row = mockRouteRow(hostId, "127.0.0.1", 9042);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsKey(hostId);
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_use_tls_port_when_ssl_enabled() throws Exception {
    // Recreate handler with SSL enabled
    when(context.getSslEngineFactory())
        .thenReturn(
            Optional.of(Mockito.mock(com.datastax.oss.driver.api.core.ssl.SslEngineFactory.class)));
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(UUID.randomUUID().toString(), "host1"))
            .build();
    TestableClientRoutesTopologyMonitor sslHandler =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();

    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.isNull("host_id")).thenReturn(false);
    when(row.isNull("address")).thenReturn(false);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.getString("address")).thenReturn("127.0.0.1");
    when(row.isNull("tls_port")).thenReturn(false);
    when(row.getInteger("tls_port")).thenReturn(9142);
    when(row.isNull("connection_id")).thenReturn(true);

    sslHandler.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    sslHandler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(sslHandler.getRoutes()).containsKey(hostId);
    assertThat(sslHandler.getRoutes().get(hostId).getPort()).isEqualTo(9142);
  }

  @Test
  public void should_skip_route_when_ssl_enabled_but_tls_port_absent() throws Exception {
    // Recreate handler with SSL enabled
    when(context.getSslEngineFactory())
        .thenReturn(
            Optional.of(Mockito.mock(com.datastax.oss.driver.api.core.ssl.SslEngineFactory.class)));
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(UUID.randomUUID().toString(), "host1"))
            .build();
    TestableClientRoutesTopologyMonitor sslHandler =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();

    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.isNull("host_id")).thenReturn(false);
    when(row.isNull("address")).thenReturn(false);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.getString("address")).thenReturn("127.0.0.1");
    // tls_port is null (default Mockito behavior for isNull) → route should be skipped

    sslHandler.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    sslHandler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // tls_port absent with SSL enabled → route must be skipped
    assertThat(sslHandler.getRoutes()).doesNotContainKey(hostId);
  }

  @Test
  public void should_skip_route_when_port_is_null() throws Exception {
    UUID hostId = UUID.randomUUID();

    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.isNull("host_id")).thenReturn(false);
    when(row.isNull("address")).thenReturn(false);
    when(row.isNull("port")).thenReturn(true);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.getString("address")).thenReturn("127.0.0.1");

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // port is null → route must be skipped
    assertThat(handler.getRoutes()).doesNotContainKey(hostId);
  }

  @Test
  public void should_skip_zero_port_row_without_losing_the_refresh() throws Exception {
    // Port 0 passes the null check, but ClientRouteRecord's constructor rejects it. Unguarded,
    // that IllegalArgumentException escapes the row loop and the whole refresh is discarded, so
    // the assertion that matters is that the good row survives.
    UUID badHostId = UUID.randomUUID();
    UUID goodHostId = UUID.randomUUID();

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(badHostId, "127.0.0.1", 0), mockRouteRow(goodHostId, "127.0.0.2", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(goodHostId);
    assertThat(handler.getRoutes().get(goodHostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_skip_empty_address_row_without_losing_the_refresh() throws Exception {
    // The sibling of the zero-port case: isNull("address") is false for an empty string, and
    // ClientRouteRecord's constructor rejects it from inside the row loop. No override is
    // configured for this row, so the empty address is also the effective one.
    UUID badHostId = UUID.randomUUID();
    UUID goodHostId = UUID.randomUUID();

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(badHostId, "", 9042), mockRouteRow(goodHostId, "127.0.0.2", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(goodHostId);
    assertThat(handler.getRoutes().get(goodHostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_cache_route_when_override_replaces_empty_address() throws Exception {
    // An empty address column is only unusable if nothing replaces it. ClientRouteProxy documents
    // the configured address as overriding the table's, and forbids a blank override, so the
    // effective address here is always valid -- validating before the override would drop a row
    // that is perfectly routable.
    String connId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    h.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "", "port", 9042, connId)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("override.example.com");
  }

  @Test
  public void should_skip_row_when_host_id_cell_is_malformed() throws Exception {
    // A non-null host_id blob of the wrong length makes UuidCodec.decode throw before any column
    // guard can inspect the value. Nothing about that exception is specific to the columns the
    // loop validates, so only a general per-row catch keeps the rest of the batch.
    UUID goodHostId = UUID.randomUUID();

    AdminRow badRow = mockRouteRow(UUID.randomUUID(), "127.0.0.1", 9042);
    Mockito.doThrow(
            new IllegalArgumentException(
                "Unexpected number of bytes for a UUID, expected 16, got 4"))
        .when(badRow)
        .getUuid("host_id");

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(badRow, mockRouteRow(goodHostId, "127.0.0.2", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(goodHostId);
  }

  @Test
  public void should_skip_row_when_tls_port_is_out_of_range() throws Exception {
    when(context.getSslEngineFactory())
        .thenReturn(
            Optional.of(Mockito.mock(com.datastax.oss.driver.api.core.ssl.SslEngineFactory.class)));
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(UUID.randomUUID().toString(), "host1"))
            .build();
    TestableClientRoutesTopologyMonitor sslHandler =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID badHostId = UUID.randomUUID();
    UUID goodHostId = UUID.randomUUID();

    sslHandler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(badHostId, "127.0.0.1", "tls_port", 0, null),
            mockRouteRow(goodHostId, "127.0.0.2", "tls_port", 9142, null)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    sslHandler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(sslHandler.getRoutes()).containsOnlyKeys(goodHostId);
    assertThat(sslHandler.getRoutes().get(goodHostId).getPort()).isEqualTo(9142);
  }

  @Test
  public void should_keep_cached_route_when_targeted_refresh_returns_unusable_row()
      throws Exception {
    // A targeted refresh removes the host IDs the event named but the query did not return,
    // reading their absence as a server-side delete. A row that came back and was skipped is not
    // a delete: evicting it would drop a working route back to the node's private address, which
    // is unreachable in the very deployment client routes exist for.
    UUID hostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "127.0.0.2", 0)));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.1");
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_keep_route_named_by_an_unusable_row_but_evict_the_absent_one()
      throws Exception {
    // No usable row is not the same as no row: the consecutive-empty guard clears the cache after
    // MAX_CONSECUTIVE_EMPTY_RESULTS (3) empty results, on the theory that the routes were removed
    // server-side, and a table of malformed rows must not reach it. Keeping the *whole* cache is
    // not the answer either -- a host the result never named is genuinely gone, whether or not the
    // rows it did name were usable.
    UUID namedHostId = UUID.randomUUID();
    UUID absentHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(
            namedHostId,
            new ClientRouteRecord(namedHostId, "127.0.0.1", 9042),
            absentHostId,
            new ClientRouteRecord(absentHostId, "127.0.0.2", 9042)));

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(namedHostId, "127.0.0.3", 0)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    for (int i = 0; i < 4; i++) {
      handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    assertThat(handler.getRoutes()).containsOnlyKeys(namedHostId);
    assertThat(handler.getRoutes().get(namedHostId).getHostname()).isEqualTo("127.0.0.1");
  }

  @Test
  public void should_keep_all_cached_routes_when_no_row_names_a_readable_host_id()
      throws Exception {
    // The extreme of the provable-absence rule: not a single row named a host_id the driver could
    // read, so the pass learned nothing about which hosts still exist. It must evict nothing, and
    // must not count towards the consecutive-empty guard either -- that would clear the cache on
    // the third such pass and strand every node on its private address.
    UUID cachedHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(cachedHostId, new ClientRouteRecord(cachedHostId, "127.0.0.1", 9042)));

    AdminRow malformedRow = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(malformedRow.isNull("host_id")).thenReturn(false);
    Mockito.doThrow(
            new IllegalArgumentException(
                "Unexpected number of bytes for a UUID, expected 16, got 4"))
        .when(malformedRow)
        .getUuid("host_id");

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(malformedRow, mockRouteRow(null, "127.0.0.2", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    for (int i = 0; i < 4; i++) {
      handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    assertThat(handler.getRoutes()).containsOnlyKeys(cachedHostId);
    assertThat(handler.getRoutes().get(cachedHostId).getHostname()).isEqualTo("127.0.0.1");
  }

  @Test
  public void should_keep_cached_route_when_targeted_refresh_row_has_no_address() throws Exception {
    // The sibling of the case above, for the one skip that used to happen before the row's
    // host_id had been read: an absent address column. The host still has to count as present in
    // the result, or the removal sweep reads it as a server-side delete.
    UUID hostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.1");
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_keep_cached_route_when_targeted_refresh_row_has_unreadable_host_id()
      throws Exception {
    // A row whose identity the driver cannot read is still a row: something came back for one of
    // the host IDs this event named, and there is no telling which. So no event ID can be shown
    // to be absent, and the removal sweep must evict nothing -- otherwise a single malformed
    // host_id cell drops a working route back to the node's unreachable private address.
    UUID hostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    AdminRow unreadableRow = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(unreadableRow.isNull("host_id")).thenReturn(false);
    Mockito.doThrow(
            new IllegalArgumentException(
                "Unexpected number of bytes for a UUID, expected 16, got 4"))
        .when(unreadableRow)
        .getUuid("host_id");

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(unreadableRow));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.1");
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_keep_rebuilt_route_when_a_row_had_an_unreadable_host_id_and_cache_was_empty()
      throws Exception {
    // Evicting nothing is only half the rule: the sweep reads the keep-set as the complete list
    // of host IDs it may not remove, so the routes this pass just rebuilt have to be in it too.
    // With an unattributable row in the pass the set is the cached keys, and an empty cache made
    // that empty -- so hostId was merged by mergeRoutes and removed again by the sweep below it,
    // in one pass. The pass that discovers a host is exactly the pass with no cache entry for it.
    UUID hostId = UUID.randomUUID();
    initHandler();
    assertThat(handler.getRoutes()).isEmpty();

    AdminRow unreadableRow = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(unreadableRow.isNull("host_id")).thenReturn(true);

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "127.0.0.9", 9043), unreadableRow));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(hostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.9");
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9043);
  }

  @Test
  public void should_keep_both_a_rebuilt_and_a_carried_over_route_when_a_row_was_unreadable()
      throws Exception {
    // The same defect without an empty cache: what decides it is whether the rebuilt host is
    // already cached, not whether anything is. The cache holds only carriedHostId, so the keep-set
    // was {carriedHostId} and the sweep removed the freshly rebuilt rebuiltHostId. Both belong:
    // one because the pass rebuilt it, one because the unattributable row leaves its absence
    // unproven.
    UUID rebuiltHostId = UUID.randomUUID();
    UUID carriedHostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(
        ImmutableMap.of(carriedHostId, new ClientRouteRecord(carriedHostId, "127.0.0.1", 9042)));

    AdminRow unreadableRow = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(unreadableRow.isNull("host_id")).thenReturn(true);

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(rebuiltHostId, "127.0.0.9", 9043), unreadableRow));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            java.util.Arrays.asList(rebuiltHostId.toString(), carriedHostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(rebuiltHostId, carriedHostId);
    assertThat(handler.getRoutes().get(rebuiltHostId).getHostname()).isEqualTo("127.0.0.9");
    assertThat(handler.getRoutes().get(rebuiltHostId).getPort()).isEqualTo(9043);
    assertThat(handler.getRoutes().get(carriedHostId).getHostname()).isEqualTo("127.0.0.1");
  }

  @Test
  public void should_keep_cached_route_absent_from_a_refresh_that_saw_an_unreadable_row()
      throws Exception {
    // The same rule on the full-refresh writer, in the mixed case: some rows were readable, so
    // the presence set is non-empty -- but it is incomplete, because the unreadable row could
    // have been absentHostId's. Absence from an incomplete set is not a delete, so B survives.
    // should_keep_route_named_by_an_unusable_row_but_evict_the_absent_one is the counterweight:
    // once every row names a readable host_id, the absent one does get evicted.
    UUID goodHostId = UUID.randomUUID();
    UUID absentHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(
            goodHostId,
            new ClientRouteRecord(goodHostId, "127.0.0.1", 9042),
            absentHostId,
            new ClientRouteRecord(absentHostId, "127.0.0.2", 9042)));

    AdminRow unreadableRow = Mockito.mock(AdminRow.class);
    Mockito.lenient().when(unreadableRow.isNull("host_id")).thenReturn(true);

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(goodHostId, "127.0.0.9", 9043), unreadableRow));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(goodHostId, absentHostId);
    assertThat(handler.getRoutes().get(goodHostId).getHostname()).isEqualTo("127.0.0.9");
    assertThat(handler.getRoutes().get(goodHostId).getPort()).isEqualTo(9043);
    assertThat(handler.getRoutes().get(absentHostId).getHostname()).isEqualTo("127.0.0.2");
  }

  @Test
  public void should_apply_override_when_table_address_cell_is_malformed() throws Exception {
    // ClientRouteProxy documents connection_addr as replacing the table's address column outright
    // for a matching connection_id, and does not qualify that on the column being decodable. The
    // text codec rejects malformed UTF-8 with an IllegalArgumentException, so reading the column
    // before resolving the override would let a cell the driver is about to discard cost the
    // route. Sibling of should_cache_route_when_override_replaces_absent_address.
    String connId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.isNull("host_id")).thenReturn(false);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.isNull("port")).thenReturn(false);
    when(row.getInteger("port")).thenReturn(9042);
    when(row.isNull("connection_id")).thenReturn(false);
    when(row.getString("connection_id")).thenReturn(connId);
    // Both stubs are lenient because a passing run never reaches them -- that is the assertion.
    // The doThrow is the trap: if effectiveAddress read the column before resolving the override,
    // it would fire, the row would be skipped, and the route below would be missing.
    Mockito.lenient().when(row.isNull("address")).thenReturn(false);
    Mockito.lenient()
        .doThrow(new IllegalArgumentException(new MalformedInputException(1)))
        .when(row)
        .getString("address");

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("override.example.com");
  }

  @Test
  public void should_keep_cached_route_for_unusable_row_on_full_refresh() throws Exception {
    // A full refresh replaces the cache outright because a host missing from the result was
    // deleted server-side. A host whose row came back unusable is not missing, and one good row
    // in the same pass must not carry its eviction:
    // should_replace_non_empty_cache_with_non_empty_query_result pins the other half of the rule.
    // This holds because one connection ID is configured, so host_id is the whole route identity;
    // the multi-endpoint tests at the end of this class pin what happens when it is not.
    UUID unusableHostId = UUID.randomUUID();
    UUID goodHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(unusableHostId, new ClientRouteRecord(unusableHostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(unusableHostId, "127.0.0.2", 0),
            mockRouteRow(goodHostId, "127.0.0.3", 9043)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(unusableHostId, goodHostId);
    assertThat(handler.getRoutes().get(unusableHostId).getHostname()).isEqualTo("127.0.0.1");
    assertThat(handler.getRoutes().get(unusableHostId).getPort()).isEqualTo(9042);
    assertThat(handler.getRoutes().get(goodHostId).getPort()).isEqualTo(9043);
  }

  @Test
  public void should_prefer_usable_row_over_cached_route_for_same_host() throws Exception {
    // Carrying a cached record over for an unusable row must never shadow a usable row for the
    // same host: system.client_routes is keyed (connection_id, host_id), so with several proxies
    // one host_id can appear more than once in a single result.
    UUID hostId = UUID.randomUUID();
    UUID otherHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(
            hostId,
            new ClientRouteRecord(hostId, "127.0.0.1", 9042),
            otherHostId,
            new ClientRouteRecord(otherHostId, "127.0.0.2", 9042)));

    // Two rows for hostId -- one usable, one not -- plus an unusable row for otherHostId, so the
    // carry-over runs and has to leave the freshly-read record for hostId alone.
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(hostId, "127.0.0.9", 9042),
            mockRouteRow(hostId, "", 9042),
            mockRouteRow(otherHostId, "127.0.0.8", 0)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId, otherHostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.9");
    assertThat(handler.getRoutes().get(otherHostId).getHostname()).isEqualTo("127.0.0.2");
  }

  @Test
  public void should_cache_route_when_override_replaces_absent_address() throws Exception {
    // The sibling of should_cache_route_when_override_replaces_empty_address. ClientRouteProxy
    // documents the configured address as replacing the table's column for a matching
    // connection_id, without qualification, so an absent column and an empty one have to reach
    // the same route -- the override is what the driver connects to either way.
    String connId = "conn-1";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId, "override.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    h.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, "port", 9042, connId)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("override.example.com");
    assertThat(h.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  // ---- Empty-result cache guard tests ------------------------------------

  @Test
  public void should_not_replace_non_empty_cache_with_empty_query_result() throws Exception {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    // Simulate a full refresh that returns 0 rows (e.g. routes not visible on the queried node)
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // Cache must be preserved — the empty result should not wipe valid routes
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_replace_empty_cache_with_empty_query_result() throws Exception {
    assertThat(handler.getRoutes()).isEmpty();

    // Full refresh with 0 rows when cache is also empty — no-op
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).isEmpty();
  }

  @Test
  public void should_replace_non_empty_cache_with_non_empty_query_result() throws Exception {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042)));

    // Full refresh returns a different route set
    AdminRow newRow = mockRouteRow(hostId2, "127.0.0.2", 9043);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(newRow));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // Cache should be fully replaced with the new results
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId2);
    assertThat(handler.getRoutes().get(hostId2).getPort()).isEqualTo(9043);
  }

  // ---- error handling in queryAndResolveRoutes() --------------------------

  @Test
  public void should_not_propagate_exception_when_query_fails() throws Exception {
    handler.failNextQuery = true;
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    // The stage must complete normally (no exception) even though the query failed.
    CompletionStage<Void> stage = handler.refresh();
    stage.toCompletableFuture().get(5, TimeUnit.SECONDS);

    // The routes cache must remain untouched (still empty).
    assertThat(handler.getRoutes()).isEmpty();
  }

  // ---- buildNodeEndPoint fallback -----------------------------------------

  @Test
  public void should_build_default_endpoint_when_host_id_is_null() {
    // row.getUuid("host_id") returns null, triggering the hostId == null
    // branch in buildNodeEndPoint which delegates to super.buildNodeEndPoint().
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.getUuid("host_id")).thenReturn(null);
    when(row.contains("peer")).thenReturn(false); // local-node row → super returns localEndPoint
    EndPoint localEndPoint = Mockito.mock(EndPoint.class);

    EndPoint result = handler.buildNodeEndPoint(row, null, localEndPoint);

    // hostId == null branch → super.buildNodeEndPoint() is called → returns localEndPoint
    assertThat(result).isNotInstanceOf(ClientRoutesEndPoint.class);
    assertThat(result).isSameAs(localEndPoint);
  }

  @Test
  public void should_build_client_routes_endpoint_when_host_id_non_null() {
    // Even with empty routes cache, a ClientRoutesEndPoint is created so it can
    // resolve to PrivateLink address once the cache is populated.
    assertThat(handler.getRoutes()).isEmpty();

    UUID hostId = UUID.randomUUID();
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.contains("peer")).thenReturn(false);
    EndPoint localEndPoint = Mockito.mock(EndPoint.class);

    EndPoint result = handler.buildNodeEndPoint(row, null, localEndPoint);

    assertThat(result).isInstanceOf(ClientRoutesEndPoint.class);
    assertThat(((ClientRoutesEndPoint) result).getHostId()).isEqualTo(hostId);
  }

  // ---- Route removal tests --------------------------------------------------

  @Test
  public void should_remove_route_from_cache() throws UnknownHostException {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();

    handler.setRoutes(
        ImmutableMap.of(
            hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042),
            hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042)));

    assertThat(handler.resolve(hostId1)).isNotNull();
    assertThat(handler.resolve(hostId2)).isNotNull();

    handler.removeRouteForTest(hostId1);

    assertThat(handler.resolve(hostId1)).isNull();
    assertThat(handler.resolve(hostId2)).isNotNull();
  }

  @Test
  public void should_remove_stale_route_on_targeted_refresh() throws Exception {
    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();

    // Pre-populate cache with two routes
    handler.setRoutes(
        ImmutableMap.of(
            hostId1, new ClientRouteRecord(hostId1, "127.0.0.1", 9042),
            hostId2, new ClientRouteRecord(hostId2, "127.0.0.2", 9042)));
    assertThat(handler.getRoutes()).containsKeys(hostId1, hostId2);

    // Simulate a targeted refresh (CLIENT_ROUTES_CHANGE event) that mentions both host IDs,
    // but the query result only returns hostId1 (hostId2 was decommissioned server-side).
    AdminRow row = mockRouteRow(hostId1, "127.0.0.1", 9042);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(row));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    handler.init();

    // Fire a targeted event mentioning both host IDs
    ClientRoutesUpdateEvent event =
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            java.util.Arrays.asList(hostId1.toString(), hostId2.toString()));
    eventBus.fire(event);

    // hostId1 should still be present, hostId2 should have been removed
    assertThat(handler.getRoutes()).containsKey(hostId1);
    assertThat(handler.getRoutes()).doesNotContainKey(hostId2);
  }

  @Test
  public void should_remove_several_stale_routes_on_targeted_refresh() throws Exception {
    UUID kept = UUID.randomUUID();
    UUID stale1 = UUID.randomUUID();
    UUID stale2 = UUID.randomUUID();
    UUID untouched = UUID.randomUUID();
    // The event names three hosts, but only one comes back: the other two were deleted
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(kept, "127.0.0.1", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    handler.init();
    // Seed the cache after init(), whose full refresh would otherwise replace it
    handler.setRoutes(
        ImmutableMap.of(
            kept, new ClientRouteRecord(kept, "127.0.0.1", 9042),
            stale1, new ClientRouteRecord(stale1, "127.0.0.2", 9042),
            stale2, new ClientRouteRecord(stale2, "127.0.0.3", 9042),
            untouched, new ClientRouteRecord(untouched, "127.0.0.4", 9042)));

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            java.util.Arrays.asList(kept.toString(), stale1.toString(), stale2.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(kept, untouched);
    // removeRoute() copies the whole cache on every call, so the bulk path must not go through it
    assertThat(handler.removeRouteCalls).hasValue(0);
  }

  @Test
  public void should_resolve_to_fallback_when_no_route_for_host_id() {
    // Simulates a node that is not accessed via PrivateLink (no route in cache for its host_id).
    // resolve() must return the regular endpoint address (the fallback), not throw.
    UUID hostId = UUID.randomUUID();
    InetSocketAddress fallbackAddress = new InetSocketAddress("127.0.0.99", 9999);
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.contains("peer")).thenReturn(false);
    EndPoint localEndPoint = Mockito.mock(EndPoint.class);
    when(localEndPoint.resolve()).thenReturn(fallbackAddress);

    EndPoint endpoint = handler.buildNodeEndPoint(row, null, localEndPoint);
    assertThat(endpoint).isInstanceOf(ClientRoutesEndPoint.class);

    // Cache is empty (no PrivateLink route) → resolves to the regular endpoint address
    SocketAddress resolved = ((ClientRoutesEndPoint) endpoint).resolve();
    assertThat(resolved).isEqualTo(fallbackAddress);
    Mockito.verify(localEndPoint).resolve();
  }

  // ---- savePort() --------------------------------------------------------

  @Test
  public void port_should_be_set_from_config_in_constructor() {
    DriverChannel channel = Mockito.mock(DriverChannel.class);
    handler.savePort(channel);

    // Port is set from ClientRoutesConfig in the constructor (default 9042), savePort is a no-op.
    assertThat(handler.port).isEqualTo(9042);
  }

  @Test
  public void savePort_should_skip_when_port_already_set() {
    handler.port = 12345;

    DriverChannel channel = Mockito.mock(DriverChannel.class);
    handler.savePort(channel);

    // Port remains unchanged
    assertThat(handler.port).isEqualTo(12345);
  }

  // ---- Multi-endpoint tests -----------------------------------------------

  @Test
  public void should_use_in_clause_with_multiple_connection_ids() {
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();

    String query = h.lastCapturedQuery();
    assertThat(query)
        .contains("WHERE connection_id IN (")
        .contains("'" + connId1 + "'")
        .contains("'" + connId2 + "'")
        .contains("ALLOW FILTERING");
  }

  @Test
  public void should_query_every_configured_connection_id_when_an_event_names_only_some() {
    // Scylla broadcasts every changed key, so an event names other clients' proxies too, and an
    // unconfigured one must never reach the query: its rows would install a route through a
    // proxy this client is not configured to use.
    //
    // The configured IDs the event leaves out are the opposite case. Scoping the query to the
    // event's subset made the refresh evict on partial evidence: a cached record names no
    // connection, so a host missing from a conn-1-only result was read as deleted even when its
    // route had been built from conn-2, which the pass never asked about. The query covers every
    // configured ID so that absence means absence.
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    String unconfiguredConnId = "conn-unconfigured";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();

    UUID hostId = UUID.randomUUID();
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            java.util.Arrays.asList(connId1, unconfiguredConnId),
            Collections.singletonList(hostId.toString())));

    assertThat(h.lastCapturedQuery())
        .contains("'" + connId1 + "'")
        .contains("'" + connId2 + "'")
        .doesNotContain(unconfiguredConnId)
        .contains("host_id IN (" + hostId + ")");
  }

  @Test
  public void should_ignore_an_event_that_names_no_configured_connection_id() {
    // An event naming connections, none of them ours, proves no route this session caches
    // changed, so there is nothing to ask the server. Querying anyway was not merely wasted --
    // scoped to a connection we do not serve it comes back empty, and the sweep then read that
    // emptiness as a delete and evicted a working route. Distinct from an event naming no
    // connection at all, which carries no scope and still falls back to the configured IDs
    // (should_fall_back_to_configured_connection_ids_on_empty_change_event).
    UUID hostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    int queriesBefore = handler.capturedQueries.size();

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList("conn-not-configured"),
            Collections.singletonList(hostId.toString())));

    assertThat(handler.capturedQueries).hasSize(queriesBefore);
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.1");
  }

  @Test
  public void should_apply_correct_override_per_connection_id_with_multiple_endpoints()
      throws Exception {
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId1 = UUID.randomUUID();
    AdminRow row1 = mockRouteRow(hostId1, "10.0.0.1", "port", 9042, connId1);

    UUID hostId2 = UUID.randomUUID();
    AdminRow row2 = mockRouteRow(hostId2, "10.0.0.2", "port", 9042, connId2);

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row1, row2));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).hasSize(2);
    assertThat(h.getRoutes().get(hostId1).getHostname()).isEqualTo("nlb1.example.com");
    assertThat(h.getRoutes().get(hostId2).getHostname()).isEqualTo("nlb2.example.com");
  }

  @Test
  public void should_merge_routes_from_multiple_connection_ids_correctly() throws Exception {
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    String connId3 = "conn-3";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .addEndpoint(new ClientRouteProxy(connId3, "nlb3.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();
    UUID hostId3 = UUID.randomUUID();

    AdminRow row1 = mockRouteRow(hostId1, "10.0.0.1", "port", 9042, connId1);

    AdminRow row2 = mockRouteRow(hostId2, "10.0.0.2", "port", 9043, connId2);

    AdminRow row3 = mockRouteRow(hostId3, "10.0.0.3", "port", 9044, connId3);

    h.setNextQueryResult(AdminResultTestHelper.mockResult(row1, row2, row3));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).hasSize(3);
    assertThat(h.getRoutes().get(hostId1).getHostname()).isEqualTo("nlb1.example.com");
    assertThat(h.getRoutes().get(hostId1).getPort()).isEqualTo(9042);
    assertThat(h.getRoutes().get(hostId2).getHostname()).isEqualTo("nlb2.example.com");
    assertThat(h.getRoutes().get(hostId2).getPort()).isEqualTo(9043);
    assertThat(h.getRoutes().get(hostId3).getHostname()).isEqualTo("nlb3.example.com");
    assertThat(h.getRoutes().get(hostId3).getPort()).isEqualTo(9044);

    // Verify query uses IN clause with all three connection IDs
    String query = h.lastCapturedQuery();
    assertThat(query)
        .contains("WHERE connection_id IN (")
        .contains("'" + connId1 + "'")
        .contains("'" + connId2 + "'")
        .contains("'" + connId3 + "'");
  }

  @Test
  public void should_keep_cached_route_for_unusable_row_with_several_connection_ids()
      throws Exception {
    // system.client_routes is keyed (connection_id, host_id) while the cache is keyed on host_id
    // alone, so with two connection IDs configured "the cached entry for this host" and "the row
    // for this host that failed" need not be the same route. That ambiguity is real, but it
    // belongs to the cache key (#1063) and is not a reason to evict: the row came back, so a route
    // for this host still exists, and dropping the cached one would strand the node on an address
    // that does not work in the deployment client routes exist for. The rule is therefore the same
    // as should_keep_cached_route_for_unusable_row_on_full_refresh, whatever the connection-ID
    // count; recordCarryOvers is what stops the staleness being silent.
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId = UUID.randomUUID();
    h.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "nlb1.example.com", 9042)));

    h.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "10.0.0.1", "port", 0, connId2)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("nlb1.example.com");
    assertThat(h.getRoutes().get(hostId).getPort()).isEqualTo(9042);
    assertThat(h.getCarryOverCounts()).containsEntry(hostId, 1);
  }

  @Test
  public void should_keep_a_route_cached_from_a_connection_the_event_did_not_name()
      throws Exception {
    // A cached record names no connection, so a refresh may only call a host absent once it has
    // asked every connection that host's route could have come from. Here the event names conn-1
    // and the route was built from conn-2: scoped to the event's own IDs the query never saw
    // conn-2's rows, the host looked deleted, and the sweep dropped a working node to its
    // unreachable private address on evidence about a different connection. The query covers
    // every configured ID, so conn-2's row arrives and rebuilds the route instead.
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    // init() before the seed, so its own full refresh cannot overwrite it.
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();

    UUID hostId = UUID.randomUUID();
    h.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "10.0.0.9", 9042)));

    // The server holds this host's route under conn-2 only, so it comes back exactly when the
    // query asks about conn-2 -- which is what makes this test fail if the scope narrows again.
    h.resultForQuery =
        query ->
            query.contains("'" + connId2 + "'")
                ? AdminResultTestHelper.mockResult(
                    mockRouteRow(hostId, "10.0.0.2", "port", 9042, connId2))
                : AdminResultTestHelper.mockResult();

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connId1),
            Collections.singletonList(hostId.toString())));

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("10.0.0.2");
  }

  @Test
  public void should_keep_targeted_host_with_unusable_row_with_several_connection_ids()
      throws Exception {
    // The same rule on the other cache writer. The removal sweep evicts a host ID the event named
    // only when the refresh can prove the server deleted it, and an unusable row proves the
    // opposite -- the row exists. So the host stays, exactly as in
    // should_keep_cached_route_when_targeted_refresh_returns_unusable_row, and the connection-ID
    // count does not enter into it.
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    // init() before the seed: its own full refresh (against the default empty result) would
    // otherwise run after it, and the empty-result guard would be the thing under test.
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    h.init();

    UUID hostId = UUID.randomUUID();
    h.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "nlb1.example.com", 9042)));
    h.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "10.0.0.1", "port", 0, connId2)));

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connId2),
            Collections.singletonList(hostId.toString())));

    assertThat(h.getRoutes()).containsOnlyKeys(hostId);
    assertThat(h.getRoutes().get(hostId).getHostname()).isEqualTo("nlb1.example.com");
  }

  @Test
  public void should_keep_cached_routes_for_unreadable_host_id_with_several_connection_ids()
      throws Exception {
    // A row whose host_id the driver cannot read makes absence from the result stop being proof of
    // a delete, so the whole cache is kept -- see
    // should_keep_all_cached_routes_when_no_row_names_a_readable_host_id, which is the same
    // assertion with one connection ID. This pass learned nothing at all about which hosts exist,
    // and evicting on no evidence is what the rule forbids.
    String connId1 = "conn-1";
    String connId2 = "conn-2";
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connId1, "nlb1.example.com"))
            .addEndpoint(new ClientRouteProxy(connId2, "nlb2.example.com"))
            .build();
    TestableClientRoutesTopologyMonitor h =
        new TestableClientRoutesTopologyMonitor(context, config);

    UUID hostId1 = UUID.randomUUID();
    UUID hostId2 = UUID.randomUUID();
    h.setRoutes(
        ImmutableMap.of(
            hostId1, new ClientRouteRecord(hostId1, "nlb1.example.com", 9042),
            hostId2, new ClientRouteRecord(hostId2, "nlb2.example.com", 9042)));

    AdminRow unreadableRow = Mockito.mock(AdminRow.class);
    when(unreadableRow.isNull("host_id")).thenReturn(true);

    h.setNextQueryResult(AdminResultTestHelper.mockResult(unreadableRow));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    h.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(h.getRoutes()).containsOnlyKeys(hostId1, hostId2);
  }

  // ---- unconfirmed carry-over bookkeeping -------------------------------

  @Test
  public void should_keep_a_cached_route_for_a_permanently_unusable_row() throws Exception {
    // Retention is deliberately unbounded. The row keeps coming back, so the server still holds a
    // route for this host and the driver simply cannot read its current value; the cached one
    // stays the best answer available. Evicting after N passes would trade a stale route that
    // fails fast on connect for a node stranded on its private address, unreachable here and
    // permanent until the table changes. What the count buys is the ERROR at
    // CARRY_OVERS_BEFORE_ESCALATION, so this is reported rather than silently served.
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    for (int i = 0; i < 4; i++) {
      handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
      assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    }

    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.1");
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
    // Past the threshold, so the escalation path ran on the last two passes.
    assertThat(handler.getCarryOverCounts()).containsEntry(hostId, 4);
  }

  @Test
  public void should_reset_the_carry_over_count_when_a_route_is_rebuilt() throws Exception {
    // A rebuilt route is a confirmed route: the count has to start again, or a host that goes
    // unreadable once every few refreshes would eventually be reported as permanently unconfirmed.
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getCarryOverCounts()).containsEntry(hostId, 2);

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "127.0.0.9", 9043)));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getCarryOverCounts()).doesNotContainKey(hostId);
    assertThat(handler.getRoutes().get(hostId).getHostname()).isEqualTo("127.0.0.9");
  }

  @Test
  public void should_forget_the_carry_over_count_for_an_evicted_host() throws Exception {
    // The count map is keyed by host and must never outgrow the cache it annotates, so a host the
    // refresh evicts has to take its entry with it.
    UUID carriedHostId = UUID.randomUUID();
    UUID freshHostId = UUID.randomUUID();
    handler.setRoutes(
        ImmutableMap.of(carriedHostId, new ClientRouteRecord(carriedHostId, "127.0.0.1", 9042)));

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(carriedHostId, null, 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getCarryOverCounts()).containsEntry(carriedHostId, 1);

    // A clean pass that does not mention the host at all: absent, therefore provably deleted.
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(freshHostId, "127.0.0.3", 9044)));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(freshHostId);
    assertThat(handler.getCarryOverCounts()).isEmpty();
  }

  @Test
  public void should_escalate_when_a_route_is_carried_over_past_the_threshold() throws Exception {
    // Retention here is deliberate and unbounded -- the row came back, so the route exists and
    // dropping it would strand the node on an unreachable address. What retention must not do is
    // stay quiet, so once a route has gone unconfirmed CARRY_OVERS_BEFORE_ESCALATION times the
    // driver says so, with the count, and says only what it established: these were not rebuilt.
    // It cannot name the rows to blame, because one unattributable row makes every cached route
    // keepable, so a host whose row was genuinely absent lands in the list beside one whose row
    // was unreadable.
    UUID hostId = UUID.randomUUID();
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // Below the threshold the per-row WARN is the whole report.
    assertThat(loggedAt(Level.ERROR)).isEmpty();

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getCarryOverCounts()).containsEntry(hostId, 3);
    List<String> errors = loggedAt(Level.ERROR);
    assertThat(errors).hasSize(1);
    assertThat(errors.get(0))
        .contains("did not rebuild")
        .contains(hostId + "=3")
        .contains("could not be read or attributed to a host")
        .contains("unreadable connection_id, host_id, address or port")
        .doesNotContain("returns a row for each");
  }

  @Test
  public void should_not_re_escalate_a_host_outside_a_targeted_refresh() throws Exception {
    // Counts survive a refresh that did not ask about their host, but surviving is not news. A
    // host already at the threshold would otherwise be re-reported by every unrelated targeted
    // refresh, for as long as it stayed cached, so the report is built from the hosts this pass
    // advanced rather than from the finished map.
    UUID carriedHostId = UUID.randomUUID();
    UUID rebuiltHostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(
        ImmutableMap.of(
            carriedHostId, new ClientRouteRecord(carriedHostId, "10.0.0.8", 9042),
            rebuiltHostId, new ClientRouteRecord(rebuiltHostId, "10.0.0.9", 9042)));

    // Every full refresh rebuilds one host and cannot rebuild the other.
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(
            mockRouteRow(carriedHostId, null, 9042),
            mockRouteRow(rebuiltHostId, "10.0.0.1", 9042)));
    for (int i = 0; i < 3; i++) {
      handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
    assertThat(handler.getCarryOverCounts()).containsEntry(carriedHostId, 3);
    assertThat(loggedAt(Level.ERROR)).hasSize(1);
    int errorsBeforeEvent = loggedAt(Level.ERROR).size();

    // A targeted refresh for the other host learns nothing about the carried one.
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(rebuiltHostId, "10.0.0.1", 9042)));
    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(rebuiltHostId.toString())));

    assertThat(loggedAt(Level.ERROR)).hasSize(errorsBeforeEvent);
    assertThat(handler.getCarryOverCounts()).containsEntry(carriedHostId, 3);
  }

  @Test
  public void should_not_count_a_carry_over_for_a_host_outside_a_targeted_refresh()
      throws Exception {
    // A targeted refresh only asks about the hosts the event named. Not rebuilding one it never
    // queried says nothing about that host, so its count must not advance -- otherwise a busy
    // stream of targeted events would report every untouched route as unconfirmed.
    UUID queriedHostId = UUID.randomUUID();
    UUID untouchedHostId = UUID.randomUUID();
    initHandler();
    handler.setRoutes(
        ImmutableMap.of(
            queriedHostId, new ClientRouteRecord(queriedHostId, "127.0.0.1", 9042),
            untouchedHostId, new ClientRouteRecord(untouchedHostId, "127.0.0.2", 9042)));

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(queriedHostId, null, 9042)));

    eventBus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(queriedHostId.toString())));

    assertThat(handler.getRoutes()).containsOnlyKeys(queriedHostId, untouchedHostId);
    assertThat(handler.getCarryOverCounts()).containsEntry(queriedHostId, 1);
    assertThat(handler.getCarryOverCounts()).doesNotContainKey(untouchedHostId);
  }

  @Test
  public void should_reconcile_targeted_history_with_rebuilt_and_removed_routes() throws Exception {
    UUID queriedHost = new UUID(0, 1);
    UUID preservedHost = new UUID(0, 2);
    UUID rebuiltHost = new UUID(0, 3);
    UUID evictedHost = new UUID(0, 4);
    UUID untrackedHost = new UUID(0, 5);
    UUID absentQueriedHost = new UUID(0, 6);
    Map<UUID, ClientRouteRecord> installed = new HashMap<>();
    for (UUID host : Arrays.asList(queriedHost, preservedHost, rebuiltHost, evictedHost)) {
      installed.put(host, new ClientRouteRecord(host, "127.0.0.1", 9042));
    }
    handler.recordCarryOvers(installed, Collections.emptyMap(), null);
    Map<UUID, Integer> snapshot = handler.getCarryOverCounts();
    installed.remove(evictedHost);
    installed.put(untrackedHost, new ClientRouteRecord(untrackedHost, "127.0.0.1", 9042));
    for (int i = 10; i < 20; i++) {
      UUID host = new UUID(0, i);
      installed.put(host, new ClientRouteRecord(host, "127.0.0.1", 9042));
    }

    handler.recordCarryOvers(
        installed,
        Collections.singletonMap(rebuiltHost, installed.get(rebuiltHost)),
        new HashSet<>(Arrays.asList(queriedHost, absentQueriedHost)));

    assertThat(handler.getCarryOverCounts())
        .hasSize(2)
        .containsEntry(queriedHost, 2)
        .containsEntry(preservedHost, 1);
    assertThat(snapshot).hasSize(4).containsEntry(queriedHost, 1);
    assertThatThrownBy(() -> handler.getCarryOverCounts().put(untrackedHost, 1))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThat(loggedAt(Level.ERROR)).isEmpty();
  }

  @Test
  public void should_preserve_history_semantics_when_targeted_candidates_are_dense()
      throws Exception {
    UUID queriedHost = new UUID(0, 1);
    UUID preservedHost = new UUID(0, 2);
    UUID evictedHost = new UUID(0, 3);
    UUID rebuiltHost = new UUID(0, 4);
    Map<UUID, ClientRouteRecord> installed = new HashMap<>();
    for (UUID host : Arrays.asList(queriedHost, preservedHost, evictedHost, rebuiltHost)) {
      installed.put(host, new ClientRouteRecord(host, "127.0.0.1", 9042));
    }
    handler.recordCarryOvers(installed, Collections.emptyMap(), null);
    installed.remove(evictedHost);

    handler.recordCarryOvers(
        installed,
        Collections.singletonMap(rebuiltHost, installed.get(rebuiltHost)),
        Collections.singleton(queriedHost));

    assertThat(handler.getCarryOverCounts())
        .hasSize(2)
        .containsEntry(queriedHost, 2)
        .containsEntry(preservedHost, 1);
  }

  @Test
  public void should_count_all_unconfirmed_installed_routes_on_a_full_refresh() throws Exception {
    UUID trackedHost = new UUID(0, 1);
    UUID newlyInstalledHost = new UUID(0, 2);
    UUID rebuiltHost = new UUID(0, 3);
    Map<UUID, ClientRouteRecord> installed = new HashMap<>();
    installed.put(trackedHost, new ClientRouteRecord(trackedHost, "127.0.0.1", 9042));
    handler.recordCarryOvers(installed, Collections.emptyMap(), null);
    installed.put(newlyInstalledHost, new ClientRouteRecord(newlyInstalledHost, "127.0.0.2", 9042));
    installed.put(rebuiltHost, new ClientRouteRecord(rebuiltHost, "127.0.0.3", 9042));

    handler.recordCarryOvers(
        installed, Collections.singletonMap(rebuiltHost, installed.get(rebuiltHost)), null);

    assertThat(handler.getCarryOverCounts())
        .hasSize(2)
        .containsEntry(trackedHost, 2)
        .containsEntry(newlyInstalledHost, 1);
  }

  @Test
  public void should_report_only_advanced_hosts_at_the_threshold_with_sparse_history() {
    when(defaultProfile.isDefined(DefaultDriverOption.REPEATED_LOG_INTERVAL)).thenReturn(true);
    when(defaultProfile.getDuration(DefaultDriverOption.REPEATED_LOG_INTERVAL))
        .thenReturn(Duration.ZERO);
    UUID queriedHost = new UUID(0, 1);
    UUID preservedHost = new UUID(0, 2);
    Map<UUID, ClientRouteRecord> installed = new HashMap<>();
    for (UUID host : Arrays.asList(queriedHost, preservedHost)) {
      installed.put(host, new ClientRouteRecord(host, "127.0.0.1", 9042));
    }
    handler.recordCarryOvers(installed, Collections.emptyMap(), null);
    handler.recordCarryOvers(installed, Collections.emptyMap(), null);
    for (int i = 10; i < 20; i++) {
      UUID host = new UUID(0, i);
      installed.put(host, new ClientRouteRecord(host, "127.0.0.1", 9042));
    }
    handler.recordCarryOvers(
        installed, Collections.emptyMap(), Collections.singleton(preservedHost));
    assertThat(handler.getCarryOverCounts())
        .hasSize(2)
        .containsEntry(queriedHost, 2)
        .containsEntry(preservedHost, 3);
    int errorsBeforeRefresh = loggedAt(Level.ERROR).size();

    handler.recordCarryOvers(installed, Collections.emptyMap(), Collections.singleton(queriedHost));

    assertThat(handler.getCarryOverCounts())
        .hasSize(2)
        .containsEntry(queriedHost, 3)
        .containsEntry(preservedHost, 3);
    List<String> errors = loggedAt(Level.ERROR);
    assertThat(errors).hasSize(errorsBeforeRefresh + 1);
    assertThat(errors.get(errorsBeforeRefresh))
        .contains(queriedHost + "=3")
        .doesNotContain(preservedHost.toString());
  }

  @Test
  public void should_not_let_an_unusable_pass_advance_the_consecutive_empty_guard()
      throws Exception {
    // The consecutive-empty guard exists for the eventual-consistency race, which returns zero
    // rows. Before row-level tolerance the guard keyed on newRoutes.isEmpty(), so a pass whose
    // rows all failed to parse counted as empty and cleared the cache on the third one -- while
    // logging that the query had returned no rows, which was untrue. Keying it on rowCount keeps
    // the counter for the race it was written for: rows that came back and could not be read are
    // carried over and reported instead, and they reset the counter like any other non-empty pass.
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.setNextQueryResult(AdminResultTestHelper.mockResult());
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // Third pass returns a row, so it is not an empty result however unusable it turns out to be.
    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult());
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    assertThat(handler.getRoutes().get(hostId).getPort()).isEqualTo(9042);
  }

  @Test
  public void should_forget_carry_over_counts_when_empty_results_clear_the_cache()
      throws Exception {
    // The counts are keyed on hosts the cache holds, and recordCarryOvers is what forgets one.
    // The empty-result backstop clears the cache without going through it, so the counts have to
    // be cleared here or they outlive the routes they describe.
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.setNextQueryResult(AdminResultTestHelper.mockResult(mockRouteRow(hostId, null, 9042)));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getCarryOverCounts()).containsEntry(hostId, 1);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult());
    for (int i = 0; i < 3; i++) {
      handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    assertThat(handler.getRoutes()).isEmpty();
    assertThat(handler.getCarryOverCounts()).isEmpty();
  }

  @Test
  public void should_report_that_a_cold_start_installed_no_route() throws Exception {
    // Nothing read and nothing cached is the worst outcome there is -- every node falls back to
    // the address it broadcasts, which client routes exist to avoid -- and the keep rule's usual
    // wording reports it as having kept all zero of them.
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(null, "10.0.0.1", 9042)));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).isEmpty();
    List<String> errors = loggedAt(Level.ERROR);
    assertThat(errors).hasSize(1);
    assertThat(errors.get(0))
        .contains("no route was cached, so this refresh installs none")
        .contains("falls back to the address it broadcasts")
        .doesNotContain("keeping all");
  }

  // ---- init() / closeAsync() lifecycle ------------------------------------

  /**
   * An {@link EventBus} that counts unregistrations and can close a monitor mid-registration.
   * {@code fire()} is not overridden — it dispatches through the real {@link EventBus}.
   */
  static class CountingEventBus extends EventBus {
    final AtomicInteger unregisterCalls = new AtomicInteger();
    /** Unregistrations that removed a listener, i.e. were passed the key register() returned. */
    final AtomicInteger removals = new AtomicInteger();
    /** The key passed to each unregister() call, in order, so tests can compare them. */
    final List<Object> unregisteredKeys = new CopyOnWriteArrayList<>();

    volatile Runnable onRegister;
    volatile Consumer<?> lastListener;

    CountingEventBus() {
      super("test-counting");
    }

    @Override
    public <EventT> Object register(Class<EventT> eventClass, Consumer<EventT> listener) {
      Object key = super.register(eventClass, listener);
      lastListener = listener;
      Runnable hook = onRegister;
      if (hook != null) {
        hook.run();
      }
      return key;
    }

    @Override
    public <EventT> boolean unregister(Object key, Class<EventT> eventClass) {
      unregisterCalls.incrementAndGet();
      unregisteredKeys.add(key);
      boolean removed = super.unregister(key, eventClass);
      if (removed) {
        removals.incrementAndGet();
      }
      return removed;
    }
  }

  private TestableClientRoutesTopologyMonitor handlerOn(CountingEventBus bus) {
    when(context.getEventBus()).thenReturn(bus);
    ClientRoutesConfig config =
        ClientRoutesConfig.builder()
            .addEndpoint(new ClientRouteProxy(connectionId, "host1"))
            .build();
    return new TestableClientRoutesTopologyMonitor(context, config);
  }

  @Test
  public void should_not_initialize_when_already_closed() throws Exception {
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor closedHandler = handlerOn(bus);
    closedHandler.closeAsync();

    closedHandler.init().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // No listener registered and no query issued
    assertThat(bus.lastListener).isNull();
    assertThat(closedHandler.capturedQueries).isEmpty();
  }

  @Test
  public void should_unregister_listener_when_init_races_close() throws Exception {
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor racedHandler = handlerOn(bus);
    // Close the monitor the instant its listener is registered, so init() observes closed == true
    // only *after* it has already registered
    bus.onRegister = racedHandler::closeAsync;

    racedHandler.init().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // The listener that init() just added must be taken back out, and no query may run
    assertThat(bus.removals.get()).isEqualTo(1);
    assertThat(racedHandler.capturedQueries).isEmpty();
  }

  @Test
  public void should_unregister_listener_when_init_fails() {
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor failingHandler = handlerOn(bus);
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFutures.failedFuture(new IllegalStateException("no control node")));

    CompletionStage<Void> stage = failingHandler.init();

    // The failure propagates, and the listener is not left dangling on the bus
    assertThatThrownBy(() -> stage.toCompletableFuture().get(5, TimeUnit.SECONDS))
        .hasRootCauseInstanceOf(IllegalStateException.class);
    assertThat(bus.removals.get()).isEqualTo(1);
  }

  @Test
  public void should_not_unregister_when_closed_before_init() {
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor neverInitialized = handlerOn(bus);

    neverInitialized.closeAsync();

    // Nothing was ever registered, so there is no key to unregister. Counts calls, not removals:
    // a call with a null key removes nothing and would otherwise go unnoticed
    assertThat(bus.unregisterCalls.get()).isZero();
  }

  @Test
  public void should_unregister_listener_from_bus_on_close() throws Exception {
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor closingHandler = handlerOn(bus);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    closingHandler.init().toCompletableFuture().get(5, TimeUnit.SECONDS);
    int queriesAfterInit = closingHandler.capturedQueries.size();

    closingHandler.closeAsync();

    // closeAsync() really removed the listener from the bus, not just flipped a guard
    assertThat(bus.removals.get()).isEqualTo(1);

    // Fire through the real bus: since the listener is unregistered, this reaches nobody,
    // regardless of the closed guard on onClientRoutesUpdateEvent (covered separately below).
    bus.fire(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(UUID.randomUUID().toString())));

    assertThat(closingHandler.capturedQueries).hasSize(queriesAfterInit);
  }

  @Test
  public void should_ignore_route_update_event_delivered_after_close() throws Exception {
    // Simulates the race the closed guard exists for: an event already in dispatch — delivered
    // straight to the captured listener, bypassing the bus's own unregistration — arrives after
    // close(). EventBus.fire() runs listeners on the calling thread, so this can happen for real
    // if a fire() is in flight when close() flips the flag.
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor closingHandler = handlerOn(bus);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    closingHandler.init().toCompletableFuture().get(5, TimeUnit.SECONDS);
    int queriesAfterInit = closingHandler.capturedQueries.size();
    @SuppressWarnings("unchecked")
    Consumer<ClientRoutesUpdateEvent> listener =
        (Consumer<ClientRoutesUpdateEvent>) bus.lastListener;

    closingHandler.closeAsync();

    listener.accept(
        new ClientRoutesUpdateEvent(
            "UPDATED",
            Collections.singletonList(connectionId),
            Collections.singletonList(UUID.randomUUID().toString())));

    // The closed guard in onClientRoutesUpdateEvent short-circuits, so no requery happens
    assertThat(closingHandler.capturedQueries).hasSize(queriesAfterInit);
  }

  @Test
  public void should_unregister_again_with_the_same_stale_key_when_closed_twice() throws Exception {
    // Pins today's behavior: clientRoutesUpdateKey is never cleared after the first
    // unregister(), so a second closeAsync() call unregisters again with the same stale key.
    // Harmless because EventBus.unregister() on an absent key just returns false.
    // See https://github.com/scylladb/java-driver/issues/1095.
    CountingEventBus bus = new CountingEventBus();
    TestableClientRoutesTopologyMonitor closingHandler = handlerOn(bus);
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));
    when(controlConnection.init(anyBoolean(), anyBoolean(), anyBoolean()))
        .thenReturn(CompletableFuture.completedFuture(null));
    closingHandler.init().toCompletableFuture().get(5, TimeUnit.SECONDS);

    closingHandler.closeAsync();
    closingHandler.closeAsync();

    assertThat(bus.unregisterCalls.get()).isEqualTo(2);
    assertThat(bus.unregisteredKeys).hasSize(2);
    // Same stale key both times: the field is never reset to null after the first unregister()
    assertThat(bus.unregisteredKeys.get(0)).isSameAs(bus.unregisteredKeys.get(1));
    // Only the first call actually finds and removes the listener
    assertThat(bus.removals.get()).isEqualTo(1);
  }

  // ---- consecutive empty results ------------------------------------------

  @Test
  public void should_clear_stale_routes_after_three_consecutive_empty_results() throws Exception {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    // The first two empty results are treated as eventual consistency and leave the cache alone
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);

    // The third consecutive empty result means the routes really are gone server-side
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertThat(handler.getRoutes()).isEmpty();
  }

  @Test
  public void should_reset_empty_result_counter_when_routes_come_back() throws Exception {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    // Two empties, then a non-empty result, then two more empties
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    handler.setNextQueryResult(
        AdminResultTestHelper.mockResult(mockRouteRow(hostId, "127.0.0.1", 9042)));
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    handler.setNextQueryResult(AdminResultTestHelper.mockResult());
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // The counter restarted at the non-empty result, so we are only two empties in
    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
  }

  // ---- synchronous failure of the admin query ------------------------------

  @Test
  public void should_not_propagate_exception_when_query_throws_synchronously() throws Exception {
    UUID hostId = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(hostId, new ClientRouteRecord(hostId, "127.0.0.1", 9042)));
    handler.throwOnNextQuery = true;
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    // A synchronous throw is caught, so the stage still completes and the cache survives
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.getRoutes()).containsOnlyKeys(hostId);
  }

  @Test
  public void should_release_refresh_slot_when_query_throws_synchronously() throws Exception {
    handler.throwOnNextQuery = true;
    when(controlConnection.channel()).thenReturn(Mockito.mock(DriverChannel.class));

    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // The in-flight slot was released, so a later refresh can still run
    handler.throwOnNextQuery = false;
    handler.refresh().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertThat(handler.capturedQueries).hasSize(2);
  }

  // ---- buildNodeEndPoint broadcast-address fallback ------------------------

  @Test
  public void should_fall_back_to_broadcast_address_column() throws Exception {
    UUID hostId = UUID.randomUUID();
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.contains("peer")).thenReturn(false);
    when(row.getInetAddress("broadcast_address"))
        .thenReturn(InetAddress.getByAddress(new byte[] {10, 0, 0, 2}));

    // A control-node row can carry no broadcast RPC address at all, so the column is consulted next
    EndPoint result = handler.buildNodeEndPoint(row, null, Mockito.mock(EndPoint.class));

    assertThat(result.asMetricPrefix()).isEqualTo("10_0_0_2_" + hostId);
  }

  @Test
  public void should_prefer_broadcast_rpc_address_over_row_columns() throws Exception {
    UUID hostId = UUID.randomUUID();
    AdminRow row = Mockito.mock(AdminRow.class);
    when(row.getUuid("host_id")).thenReturn(hostId);
    when(row.contains("peer")).thenReturn(false);

    EndPoint result =
        handler.buildNodeEndPoint(
            row,
            new InetSocketAddress(InetAddress.getByAddress(new byte[] {10, 0, 0, 1}), 9042),
            Mockito.mock(EndPoint.class));

    // Neither row column is consulted when the socket address already resolves
    assertThat(result.asMetricPrefix()).isEqualTo("10_0_0_1_" + hostId);
    Mockito.verify(row, Mockito.never()).getInetAddress("broadcast_address");
    Mockito.verify(row, Mockito.never()).getInetAddress("peer");
  }

  // ---- removeRoute() edge cases -------------------------------------------

  @Test
  @SuppressWarnings("unchecked")
  public void should_remove_several_routes_with_one_publish() throws Exception {
    Field field = ClientRoutesTopologyMonitor.class.getDeclaredField("resolvedRoutesCache");
    field.setAccessible(true);
    AtomicReference<Map<UUID, ClientRouteRecord>> cache =
        (AtomicReference<Map<UUID, ClientRouteRecord>>) field.get(handler);
    UUID a = UUID.randomUUID();
    UUID b = UUID.randomUUID();
    UUID c = UUID.randomUUID();
    UUID absent = UUID.randomUUID();
    List<Object> lookups = new ArrayList<>();
    AtomicInteger copies = new AtomicInteger();
    Map<UUID, ClientRouteRecord> snapshot =
        new HashMap<UUID, ClientRouteRecord>() {
          @Override
          public boolean containsKey(Object key) {
            lookups.add(key);
            return super.containsKey(key);
          }

          @Override
          public Set<Entry<UUID, ClientRouteRecord>> entrySet() {
            copies.incrementAndGet();
            return super.entrySet();
          }
        };
    snapshot.put(a, new ClientRouteRecord(a, "127.0.0.1", 9042));
    snapshot.put(b, new ClientRouteRecord(b, "127.0.0.2", 9042));
    snapshot.put(c, new ClientRouteRecord(c, "127.0.0.3", 9042));
    cache.set(Collections.unmodifiableMap(snapshot));

    handler.removeRoutesForTest(new LinkedHashSet<>(java.util.Arrays.asList(a, b, absent)));

    Map<UUID, ClientRouteRecord> after = handler.getRoutes();
    assertThat(after).containsOnlyKeys(c);
    assertThat(handler.removeRouteCalls).hasValue(0);
    // Every host is looked up in the original map, which is copied once. Publishing after each host
    // would look up the later ones in a map that was published in between.
    assertThat(lookups).containsExactly(a, b, absent);
    assertThat(copies).hasValue(1);
    assertThatThrownBy(() -> after.remove(c)).isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void should_keep_cache_identity_when_no_route_to_remove_is_cached() {
    UUID present = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(present, new ClientRouteRecord(present, "127.0.0.1", 9042)));
    Map<UUID, ClientRouteRecord> before = handler.getRoutes();

    handler.removeRoutesForTest(
        new LinkedHashSet<>(java.util.Arrays.asList(UUID.randomUUID(), UUID.randomUUID())));
    handler.removeRoutesForTest(Collections.emptySet());

    assertThat(handler.getRoutes()).isSameAs(before);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void should_reapply_bulk_removal_to_the_winner_of_a_cas_collision() throws Exception {
    Field field = ClientRoutesTopologyMonitor.class.getDeclaredField("resolvedRoutesCache");
    field.setAccessible(true);
    AtomicReference<Map<UUID, ClientRouteRecord>> cache =
        (AtomicReference<Map<UUID, ClientRouteRecord>>) field.get(handler);
    UUID stale = UUID.randomUUID();
    UUID concurrent = UUID.randomUUID();
    ClientRouteRecord staleRecord = new ClientRouteRecord(stale, "127.0.0.1", 9042);
    ClientRouteRecord concurrentRecord = new ClientRouteRecord(concurrent, "127.0.0.2", 9042);
    AtomicBoolean collided = new AtomicBoolean();
    Map<UUID, ClientRouteRecord> snapshot =
        new HashMap<UUID, ClientRouteRecord>() {
          @Override
          public boolean containsKey(Object key) {
            // Another thread publishes a new map while this removal is building its candidate
            if (collided.compareAndSet(false, true)) {
              cache.set(ImmutableMap.of(stale, staleRecord, concurrent, concurrentRecord));
            }
            return super.containsKey(key);
          }
        };
    snapshot.put(stale, staleRecord);
    cache.set(Collections.unmodifiableMap(snapshot));

    handler.removeRoutesForTest(Collections.singleton(stale));

    // The concurrent write survives and the removal is still applied
    assertThat(collided).isTrue();
    assertThat(handler.getRoutes()).containsOnlyKeys(concurrent);
  }

  @Test
  public void should_do_nothing_when_removing_an_absent_route() {
    UUID present = UUID.randomUUID();
    handler.setRoutes(ImmutableMap.of(present, new ClientRouteRecord(present, "127.0.0.1", 9042)));
    Map<UUID, ClientRouteRecord> before = handler.getRoutes();

    handler.removeRouteForTest(UUID.randomUUID());

    // The cache is left untouched, not rebuilt
    assertThat(handler.getRoutes()).isSameAs(before);
  }
}
