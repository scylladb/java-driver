/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.datastax.oss.driver.internal.core.pool;

import static com.datastax.oss.driver.Assertions.assertThat;
import static com.datastax.oss.driver.Assertions.assertThatStage;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.internal.core.channel.ChannelEvent;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.channel.DriverChannelOptions;
import com.datastax.oss.driver.internal.core.protocol.ShardingInfo;
import com.datastax.oss.driver.internal.core.util.LoggerTest;
import com.datastax.oss.driver.internal.core.util.concurrent.UncaughtExceptions;
import io.netty.channel.ChannelPromise;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

public class ChannelPoolReshardTest extends ChannelPoolTestBase {

  @Test
  public void should_rebuild_pool_when_node_comes_back_with_more_shards() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofMillis(50));
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(1);

    ShardingInfo oneShard = newShardingInfo(1);
    ShardingInfo twoShards = newShardingInfo(2);
    DriverChannel channel1 = newMockDriverChannel(1, oneShard, 0);
    DriverChannel channel2 = newMockDriverChannel(2, twoShards, 1);
    DriverChannel channel3 = newMockDriverChannel(3, twoShards, 0);
    when(channelFactory.connect(eq(node), any(DriverChannelOptions.class)))
        .thenReturn(CompletableFuture.completedFuture(channel1))
        .thenReturn(CompletableFuture.completedFuture(channel2))
        .thenReturn(CompletableFuture.completedFuture(channel3));

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();

    ((ChannelPromise) channel1.closeFuture()).setSuccess();

    verify(eventBus, VERIFY_TIMEOUT.times(3)).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));
    assertThat(pool.channels).hasSize(2);
    assertThat(pool.channels[0]).containsOnly(channel3);
    assertThat(pool.channels[1]).containsOnly(channel2);
    assertThat(node.getShardingInfo()).isSameAs(twoShards);
  }

  @Test
  public void should_close_old_channels_once_when_node_reports_fewer_shards() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofMillis(50));
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(2);

    ShardingInfo twoShards = newShardingInfo(2);
    ShardingInfo oneShard = newShardingInfo(1);
    DriverChannel channel1 = newMockDriverChannel(1, twoShards, 0);
    DriverChannel channel2 = newMockDriverChannel(2, twoShards, 1);
    DriverChannel channel3 = newMockDriverChannel(3, oneShard, 0);
    DriverChannel channel4 = newMockDriverChannel(4, oneShard, 0);
    when(channelFactory.connect(eq(node), any(DriverChannelOptions.class)))
        .thenReturn(CompletableFuture.completedFuture(channel1))
        .thenReturn(CompletableFuture.completedFuture(channel2))
        .thenReturn(CompletableFuture.completedFuture(channel3))
        .thenReturn(CompletableFuture.completedFuture(channel4));

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();

    // Only one of the two channels is lost, the other one still has the old layout
    ((ChannelPromise) channel2.closeFuture()).setSuccess();

    verify(eventBus, VERIFY_TIMEOUT.times(4)).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));
    verify(channel1, VERIFY_TIMEOUT).close();
    assertThat(pool.channels).hasSize(1);
    assertThat(pool.channels[0]).containsOnly(channel3, channel4);

    // The old channel then goes through its shutdown. It must not be counted as closed again.
    // Checking before the callbacks run passes either way; wait for both admin tasks first.
    ((ChannelPromise) channel1.closeStartedFuture()).setSuccess();
    ((ChannelPromise) channel1.closeFuture()).setSuccess();

    awaitCloseCallbacks();
    verify(eventBus, times(2)).fire(ChannelEvent.channelClosed(node));
    verify(channel3, never()).close();
    verify(channel4, never()).close();
  }

  @Test
  public void should_clamp_routing_shard_past_the_channel_array() throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(1);

    ShardingInfo oneShard = newShardingInfo(1);
    Token routingKey = mock(Token.class);
    when(oneShard.shardId(routingKey)).thenReturn(4);
    DriverChannel channel1 = newMockDriverChannel(1, oneShard, 0);
    when(channel1.preAcquireId()).thenReturn(true);
    when(channelFactory.connect(eq(node), any(DriverChannelOptions.class)))
        .thenReturn(CompletableFuture.completedFuture(channel1));

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();

    assertThat(pool.next(routingKey, null)).isSameAs(channel1);
  }

  @Test
  public void should_log_graceful_shutdown_when_close_callback_shard_is_gone() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofMillis(50));
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(2);

    ShardingInfo twoShards = newShardingInfo(2);
    ShardingInfo oneShard = newShardingInfo(1);
    // This channel stays until reshard and then names a shard past the rebuilt array.
    DriverChannel channel1 = newMockDriverChannel(1, twoShards, 1);
    DriverChannel channel2 = newMockDriverChannel(2, twoShards, 0);
    DriverChannel channel3 = newMockDriverChannel(3, oneShard, 0);
    DriverChannel channel4 = newMockDriverChannel(4, oneShard, 0);
    when(channelFactory.connect(eq(node), any(DriverChannelOptions.class)))
        .thenReturn(CompletableFuture.completedFuture(channel1))
        .thenReturn(CompletableFuture.completedFuture(channel2))
        .thenReturn(CompletableFuture.completedFuture(channel3))
        .thenReturn(CompletableFuture.completedFuture(channel4));

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();

    ((ChannelPromise) channel2.closeFuture()).setSuccess();

    verify(eventBus, VERIFY_TIMEOUT.times(4)).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));
    verify(channel1, VERIFY_TIMEOUT).close();
    assertThat(pool.channels).hasSize(1);
    assertThat(pool.channels[0]).containsOnly(channel3, channel4);

    LoggerTest.LoggerSetup poolLogs = LoggerTest.setupTestLogger(ChannelPool.class, Level.DEBUG);
    LoggerTest.LoggerSetup uncaughtLogs =
        LoggerTest.setupTestLogger(UncaughtExceptions.class, Level.WARN);
    try {
      ((ChannelPromise) channel1.closeStartedFuture()).setSuccess();
      ((ChannelPromise) channel1.closeFuture()).setSuccess();
      awaitCloseCallbacks();

      verify(poolLogs.appender, atLeastOnce()).doAppend(poolLogs.loggingEventCaptor.capture());
      assertThat(poolLogs.loggingEventCaptor.getAllValues())
          .anyMatch(
              event -> {
                String message = event.getFormattedMessage();
                return message.contains("channel1")
                    && message.contains("completed graceful shutdown");
              });
      verify(uncaughtLogs.appender, never()).doAppend(any());
      verify(eventBus, times(2)).fire(ChannelEvent.channelClosed(node));
    } finally {
      poolLogs.close();
      uncaughtLogs.close();
    }
  }

  @Test
  public void should_reshard_only_once_when_a_batch_mixes_old_and_new_layouts() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofMillis(50));
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(3);

    ShardingInfo oneShard = newShardingInfo(1);
    ShardingInfo twoShards = newShardingInfo(2);
    DriverChannel channel1 = newMockDriverChannel(1, oneShard, 0);
    // The node restarts while this batch connects: the second result already has the new layout,
    // the third still reports the old one
    DriverChannel channel2 = newMockDriverChannel(2, twoShards, 1);
    DriverChannel channel3 = newMockDriverChannel(3, oneShard, 0);
    DriverChannel channel4 = newMockDriverChannel(4, twoShards, 0);
    DriverChannel channel5 = newMockDriverChannel(5, twoShards, 0);
    DriverChannel channel6 = newMockDriverChannel(6, twoShards, 1);
    when(channelFactory.connect(eq(node), any(DriverChannelOptions.class)))
        .thenReturn(CompletableFuture.completedFuture(channel1))
        .thenReturn(CompletableFuture.completedFuture(channel2))
        .thenReturn(CompletableFuture.completedFuture(channel3))
        .thenReturn(CompletableFuture.completedFuture(channel4))
        .thenReturn(CompletableFuture.completedFuture(channel5))
        .thenReturn(CompletableFuture.completedFuture(channel6));

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();

    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));
    verify(channel3, VERIFY_TIMEOUT).close();
    verify(channel2, never()).close();
    assertThat(pool.channels).hasSize(2);
    assertThat(pool.channels[0]).containsOnly(channel4, channel5);
    assertThat(pool.channels[1]).containsOnly(channel2, channel6);
    assertThat(node.getShardingInfo()).isSameAs(twoShards);
  }

  private static ShardingInfo newShardingInfo(int shardsCount) {
    ShardingInfo shardingInfo = mock(ShardingInfo.class);
    when(shardingInfo.getShardsCount()).thenReturn(shardsCount);
    return shardingInfo;
  }

  private DriverChannel newMockDriverChannel(int id, ShardingInfo shardingInfo, int shardId) {
    DriverChannel channel = newMockDriverChannel(id);
    when(channel.getShardingInfo()).thenReturn(shardingInfo);
    when(channel.getShardId()).thenReturn(shardId);
    return channel;
  }

  private void awaitCloseCallbacks() throws InterruptedException {
    // Same two barriers as ChannelPoolResizeTest.awaitCloseCallbacks: the first waits for promise
    // listeners, the second for the pool callbacks those listeners submit.
    awaitAdminTasks();
    awaitAdminTasks();
  }

  private void awaitAdminTasks() throws InterruptedException {
    assertThat(
            context
                .getNettyOptions()
                .adminEventExecutorGroup()
                .next()
                .submit(() -> {})
                .await(10, TimeUnit.SECONDS))
        .as("admin executor barrier completed")
        .isTrue();
  }
}
