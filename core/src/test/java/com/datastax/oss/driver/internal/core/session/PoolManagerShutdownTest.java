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
package com.datastax.oss.driver.internal.core.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.InvalidKeyspaceException;
import com.datastax.oss.driver.api.core.RequestThrottlingException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.metadata.Metadata;
import com.datastax.oss.driver.api.core.metadata.NodeState;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.context.EventBus;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.context.NettyOptions;
import com.datastax.oss.driver.internal.core.metadata.DefaultNode;
import com.datastax.oss.driver.internal.core.metadata.DistanceEvent;
import com.datastax.oss.driver.internal.core.metadata.MetadataManager;
import com.datastax.oss.driver.internal.core.metadata.NodeStateEvent;
import com.datastax.oss.driver.internal.core.metadata.TestNodeFactory;
import com.datastax.oss.driver.internal.core.metadata.TopologyEvent;
import com.datastax.oss.driver.internal.core.metrics.MetricsFactory;
import com.datastax.oss.driver.internal.core.metrics.SessionMetricUpdater;
import com.datastax.oss.driver.internal.core.pool.ChannelPool;
import com.datastax.oss.driver.internal.core.pool.ChannelPoolFactory;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import io.netty.channel.DefaultEventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class PoolManagerShutdownTest {
  private static final CqlIdentifier KEYSPACE = CqlIdentifier.fromInternal("ks");
  private static final CqlIdentifier NEW_KEYSPACE = CqlIdentifier.fromInternal("new_ks");

  @Parameterized.Parameters(name = "forced={0}")
  public static Collection<Object[]> parameters() {
    return Arrays.asList(new Object[] {false}, new Object[] {true});
  }

  @Parameterized.Parameter public boolean forced;

  private DefaultEventLoopGroup adminGroup;
  private EventExecutor admin;
  private PoolManager manager;
  private EventBus eventBus;
  private ChannelPoolFactory factory;
  private DriverExecutionProfile profile;
  private Metadata metadata;
  private DefaultNode node;
  private ChannelPool pool;
  private CompletableFuture<ChannelPool> initialized;
  private RequestThrottler throttler;

  @Before
  public void setup() {
    InternalDriverContext context = mock(InternalDriverContext.class);
    NettyOptions nettyOptions = mock(NettyOptions.class);
    DriverConfig config = mock(DriverConfig.class);
    MetadataManager metadataManager = mock(MetadataManager.class);
    MetricsFactory metricsFactory = mock(MetricsFactory.class);
    profile = mock(DriverExecutionProfile.class);
    metadata = mock(Metadata.class);
    factory = mock(ChannelPoolFactory.class);
    throttler = mock(RequestThrottler.class);
    eventBus = spy(new EventBus("test"));
    // This executor stays running through shutdown, as with custom shared NettyOptions.
    adminGroup = new DefaultEventLoopGroup(1);
    admin = adminGroup.next();
    when(nettyOptions.adminEventExecutorGroup()).thenReturn(adminGroup);
    when(context.getNettyOptions()).thenReturn(nettyOptions);
    when(context.getConfig()).thenReturn(config);
    when(config.getDefaultProfile()).thenReturn(profile);
    when(context.getEventBus()).thenReturn(eventBus);
    when(context.getChannelPoolFactory()).thenReturn(factory);
    when(context.getMetadataManager()).thenReturn(metadataManager);
    when(metadataManager.getMetadata()).thenReturn(metadata);
    when(metadata.getNodes()).thenReturn(Collections.emptyMap());
    when(context.getMetricsFactory()).thenReturn(metricsFactory);
    when(metricsFactory.getSessionUpdater()).thenReturn(mock(SessionMetricUpdater.class));
    when(context.getRequestThrottler()).thenReturn(throttler);
    when(profile.getDuration(DefaultDriverOption.REPREPARE_TIMEOUT))
        .thenReturn(Duration.ofSeconds(1));
    when(profile.getInt(DefaultDriverOption.REPREPARE_MAX_PARALLELISM)).thenReturn(1);
    node = mock(DefaultNode.class);
    when(node.getEndPoint()).thenReturn(TestNodeFactory.newEndPoint(1));
    when(node.getDistance()).thenReturn(NodeDistance.LOCAL);
    pool = mock(ChannelPool.class);
    when(pool.getNode()).thenReturn(node);
    when(pool.getInitialKeyspaceName()).thenReturn(KEYSPACE);
    when(pool.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
    when(pool.forceCloseAsync()).thenReturn(CompletableFuture.completedFuture(null));
    initialized = new CompletableFuture<>();
    when(factory.init(eq(node), any(), eq(NodeDistance.LOCAL), eq(context), any()))
        .thenReturn(initialized);
    manager = new PoolManager(context);
  }

  @After
  public void teardown() throws Exception {
    adminGroup.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS);
  }

  @Test(timeout = 10000)
  public void should_close_initial_pool_that_finishes_after_shutdown() throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    CompletableFuture<Void> init = manager.init(KEYSPACE).toCompletableFuture();
    drain();
    assertThat(init).isNotDone();
    shutdown();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertThat(init).isCompletedWithValue(null);
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_close_late_initial_pool_without_waiting_for_other_initial_pool()
      throws Exception {
    DefaultNode otherNode = mock(DefaultNode.class);
    when(otherNode.getDistance()).thenReturn(NodeDistance.LOCAL);
    when(metadata.getNodes())
        .thenReturn(ImmutableMap.of(new UUID(0, 0), node, new UUID(0, 1), otherNode));
    CompletableFuture<ChannelPool> otherInitialization = new CompletableFuture<>();
    when(factory.init(eq(otherNode), any(), eq(NodeDistance.LOCAL), any(), any()))
        .thenReturn(otherInitialization);
    ChannelPool otherPool = mock(ChannelPool.class);
    when(otherPool.getNode()).thenReturn(otherNode);
    when(otherPool.forceCloseAsync()).thenReturn(CompletableFuture.completedFuture(null));

    CompletableFuture<Void> init = manager.init(KEYSPACE).toCompletableFuture();
    drain();
    shutdown().get(5, TimeUnit.SECONDS);
    onAdmin(() -> initialized.complete(pool));
    drain();

    assertThat(otherInitialization).isNotDone();
    assertThat(init).isNotDone();
    assertLatePoolClosed();

    onAdmin(() -> otherInitialization.complete(otherPool));
    drain();
    assertThat(init).isCompletedWithValue(null);
    assertLatePoolClosed();
    verify(otherPool).forceCloseAsync();
    assertThat(manager.getPools()).isEmpty();
  }

  @Test(timeout = 10000)
  public void should_ignore_distance_event_recorded_before_shutdown() throws Exception {
    ignoreRecordedEventAfterShutdown(new DistanceEvent(NodeDistance.LOCAL, node));
  }

  @Test(timeout = 10000)
  public void should_ignore_state_event_recorded_before_shutdown() throws Exception {
    ignoreRecordedEventAfterShutdown(
        NodeStateEvent.changed(NodeState.FORCED_DOWN, NodeState.UP, node));
  }

  private void ignoreRecordedEventAfterShutdown(Object event) throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    CompletableFuture<Void> init = manager.init(KEYSPACE).toCompletableFuture();
    drain();
    onAdmin(() -> eventBus.fire(event));
    CompletableFuture<Void> closed = shutdown();
    onAdmin(() -> initialized.complete(pool));
    drain();
    closed.get(5, TimeUnit.SECONDS);
    assertThat(init).isCompletedWithValue(null);
    verify(factory, times(1)).init(eq(node), any(), any(), any(), any());
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_wait_for_late_initial_pool_close() throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    manager.init(KEYSPACE);
    drain();
    assertWaitsForLatePoolClose();
  }

  @Test(timeout = 10000)
  public void should_wait_for_late_recreated_pool_close() throws Exception {
    startRecreatedPool();
    assertWaitsForLatePoolClose();
  }

  private void assertWaitsForLatePoolClose() throws Exception {
    CompletableFuture<Void> poolClosed = new CompletableFuture<>();
    when(pool.forceCloseAsync()).thenReturn(poolClosed);
    CompletableFuture<Void> closed = shutdownWithInitializedPool();
    assertThat(closed).isNotDone();
    onAdmin(() -> poolClosed.complete(null));
    closed.get(5, TimeUnit.SECONDS);
    assertLatePoolClosed();
  }

  private CompletableFuture<Void> shutdownWithInitializedPool() throws Exception {
    AtomicReference<CompletableFuture<Void>> closed = new AtomicReference<>();
    onAdmin(
        () -> {
          // Queue shutdown before the initialization callback, with a completed stage.
          if (forced) {
            closed.set(manager.forceCloseAsync().toCompletableFuture());
          } else {
            admin.execute(() -> closed.set(manager.closeAsync().toCompletableFuture()));
          }
          initialized.complete(pool);
        });
    drain();
    return closed.get();
  }

  @Test(timeout = 10000)
  public void should_close_with_unresolved_initial_pool() throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    manager.init(KEYSPACE);
    drain();
    closeWithUnresolvedPool();
  }

  @Test(timeout = 10000)
  public void should_close_with_unresolved_recreated_pool() throws Exception {
    startRecreatedPool();
    closeWithUnresolvedPool();
  }

  private void closeWithUnresolvedPool() throws Exception {
    // A custom resolver or asynchronous authenticator can leave initialization pending.
    shutdown().get(5, TimeUnit.SECONDS);
    assertThat(initialized).isNotDone();
    // A shared admin executor can still deliver a late result after shutdown.
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_force_close_while_graceful_pool_close_is_pending() throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    manager.init(KEYSPACE);
    onAdmin(() -> initialized.complete(pool));
    drain();
    when(pool.closeAsync()).thenReturn(new CompletableFuture<>());
    CompletableFuture<Void> closed = manager.closeAsync().toCompletableFuture();
    drain();
    assertThat(closed).isNotDone();
    manager.forceCloseAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
    verify(pool).forceCloseAsync();
  }

  @Test(timeout = 10000)
  public void should_propagate_late_pool_close_error() throws Exception {
    startRecreatedPool();
    CompletableFuture<Void> poolClosed = new CompletableFuture<>();
    when(pool.forceCloseAsync()).thenReturn(poolClosed);
    CompletableFuture<Void> closed = shutdownWithInitializedPool();
    IllegalStateException error = new IllegalStateException("pool close failed");
    onAdmin(() -> poolClosed.completeExceptionally(error));
    drain();
    assertThat(closed).hasFailedWithThrowableThat().isSameAs(error);
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_preserve_invalid_keyspace_error_for_initial_pool_after_shutdown()
      throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    when(pool.isInvalidKeyspace()).thenReturn(true);
    CompletableFuture<Void> init = manager.init(KEYSPACE).toCompletableFuture();
    drain();
    shutdown();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertThat(init).hasFailedWithThrowableThat().isInstanceOf(InvalidKeyspaceException.class);
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_close_initial_pool_once_when_initialization_reports_invalid_keyspace()
      throws Exception {
    when(metadata.getNodes()).thenReturn(Collections.singletonMap(null, node));
    when(pool.isInvalidKeyspace()).thenReturn(true);
    CompletableFuture<Void> init = manager.init(KEYSPACE).toCompletableFuture();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertThat(init).hasFailedWithThrowableThat().isInstanceOf(InvalidKeyspaceException.class);
    manager.closeFuture().toCompletableFuture().get(5, TimeUnit.SECONDS);
    verify(pool).forceCloseAsync();
  }

  @Test(timeout = 10000)
  public void should_close_recreated_pool_that_finishes_after_shutdown() throws Exception {
    startRecreatedPool();
    shutdown();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_close_pool_when_keyspace_switch_finishes_after_shutdown() throws Exception {
    finishKeyspaceSwitchAfterShutdown(false);
  }

  @Test(timeout = 10000)
  public void should_close_pool_when_keyspace_switch_fails_after_shutdown() throws Exception {
    finishKeyspaceSwitchAfterShutdown(true);
  }

  private void finishKeyspaceSwitchAfterShutdown(boolean fail) throws Exception {
    startRecreatedPool();
    manager.setKeyspace(NEW_KEYSPACE).toCompletableFuture().get(5, TimeUnit.SECONDS);
    CompletableFuture<Void> switched = new CompletableFuture<>();
    when(pool.setKeyspace(NEW_KEYSPACE)).thenReturn(switched);
    onAdmin(() -> initialized.complete(pool));
    drain();
    verify(pool).setKeyspace(NEW_KEYSPACE);
    assertThat(manager.getPools()).isEmpty();
    shutdown();
    onAdmin(
        () -> {
          if (fail) {
            switched.completeExceptionally(new IllegalStateException("keyspace failed"));
          } else {
            switched.complete(null);
          }
        });
    drain();
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_close_pool_when_reprepare_finishes_after_shutdown() throws Exception {
    startRecreatedPool();
    when(profile.getBoolean(DefaultDriverOption.REPREPARE_ENABLED)).thenReturn(true);
    DriverChannel channel = mock(DriverChannel.class);
    when(pool.next()).thenReturn(channel);
    RepreparePayload payload =
        new RepreparePayload(
            ByteBuffer.wrap(new byte[] {1}), "SELECT * FROM t", KEYSPACE, Collections.emptyMap());
    manager.getRepreparePayloads().put(payload.id, payload);
    CompletableFuture<Throttled> registered = new CompletableFuture<>();
    doAnswer(
            invocation -> {
              registered.complete(invocation.getArgument(0));
              return null;
            })
        .when(throttler)
        .register(any());
    onAdmin(() -> initialized.complete(pool));
    Throttled request = registered.get(5, TimeUnit.SECONDS);
    assertThat(manager.getPools()).isEmpty();
    shutdown();
    onAdmin(() -> request.onThrottleFailure(new RequestThrottlingException("test rejection")));
    drain();
    verify(channel).cancelPreAcquireId();
    assertLatePoolClosed();
  }

  @Test(timeout = 10000)
  public void should_unregister_all_listeners_on_shutdown() throws Exception {
    manager.init(KEYSPACE).toCompletableFuture().get(5, TimeUnit.SECONDS);
    shutdown();
    verify(eventBus).unregister(any(), eq(DistanceEvent.class));
    verify(eventBus).unregister(any(), eq(NodeStateEvent.class));
    verify(eventBus).unregister(any(), eq(TopologyEvent.class));
    onAdmin(
        () -> {
          eventBus.fire(new DistanceEvent(NodeDistance.LOCAL, node));
          eventBus.fire(NodeStateEvent.changed(NodeState.FORCED_DOWN, NodeState.UP, node));
        });
    drain();
    verifyNoInteractions(factory);
  }

  @Test(timeout = 10000)
  public void should_ignore_keyspace_changes_after_shutdown() throws Exception {
    startRecreatedPool();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertThat(manager.getPools()).containsEntry(node, pool);
    shutdown();
    manager.setKeyspace(NEW_KEYSPACE).toCompletableFuture().get(5, TimeUnit.SECONDS);
    verify(pool, never()).setKeyspace(any());
  }

  @Test(timeout = 10000)
  public void should_publish_pool_if_shutdown_has_not_started() throws Exception {
    startRecreatedPool();
    onAdmin(() -> initialized.complete(pool));
    drain();
    assertThat(manager.getPools()).containsEntry(node, pool);
    verify(pool, never()).forceCloseAsync();
  }

  @Test(timeout = 10000)
  public void should_defer_force_close_until_event_callbacks_return() throws Exception {
    manager.init(KEYSPACE).toCompletableFuture().get(5, TimeUnit.SECONDS);
    AtomicInteger called = new AtomicInteger();
    AtomicReference<CompletableFuture<Void>> closed = new AtomicReference<>();
    eventBus.register(
        DistanceEvent.class,
        event -> {
          closed.set(manager.forceCloseAsync().toCompletableFuture());
          verify(eventBus, never()).unregister(any(), any());
          called.incrementAndGet();
        });
    eventBus.register(DistanceEvent.class, event -> called.incrementAndGet());
    onAdmin(
        () -> {
          eventBus.fire(new DistanceEvent(NodeDistance.IGNORED, node));
          assertThat(called.get()).isEqualTo(2);
          assertThat(closed.get()).isNotDone();
          verify(eventBus, never()).unregister(any(), any());
        });
    closed.get().get(5, TimeUnit.SECONDS);
    verify(eventBus).unregister(any(), eq(DistanceEvent.class));
    verify(eventBus).unregister(any(), eq(NodeStateEvent.class));
    verify(eventBus).unregister(any(), eq(TopologyEvent.class));
  }

  private void startRecreatedPool() throws Exception {
    manager.init(KEYSPACE).toCompletableFuture().get(5, TimeUnit.SECONDS);
    onAdmin(() -> eventBus.fire(new DistanceEvent(NodeDistance.LOCAL, node)));
    assertThat(initialized).isNotDone();
  }

  private CompletableFuture<Void> shutdown() throws Exception {
    CompletableFuture<Void> closed =
        (forced ? manager.forceCloseAsync() : manager.closeAsync()).toCompletableFuture();
    drain();
    return closed;
  }

  private void assertLatePoolClosed() throws Exception {
    verify(pool).forceCloseAsync();
    verify(pool, never()).closeAsync();
    assertThat(manager.getPools()).doesNotContainKey(node);
  }

  private void onAdmin(Runnable task) throws Exception {
    admin.submit(task).get(5, TimeUnit.SECONDS);
  }

  private void drain() throws Exception {
    // A keyspace/reprepare completion schedules onPoolReady on this same executor.
    onAdmin(() -> {});
    onAdmin(() -> {});
  }
}
