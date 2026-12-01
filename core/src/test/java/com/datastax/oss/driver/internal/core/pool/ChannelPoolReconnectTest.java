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

/*
 * Copyright (C) 2020 ScyllaDB
 *
 * Modified by ScyllaDB
 */
package com.datastax.oss.driver.internal.core.pool;

import static com.datastax.oss.driver.Assertions.assertThat;
import static com.datastax.oss.driver.Assertions.assertThatStage;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.internal.core.channel.ChannelEvent;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.channel.MockChannelFactoryHelper;
import io.netty.channel.ChannelPromise;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.mockito.InOrder;

public class ChannelPoolReconnectTest extends ChannelPoolTestBase {

  @Test
  public void should_reconnect_when_channel_closes() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofNanos(1));

    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(2);

    DriverChannel channel1 = newMockDriverChannel(1);
    DriverChannel channel2 = newMockDriverChannel(2);
    DriverChannel channel3 = newMockDriverChannel(3);
    CompletableFuture<DriverChannel> channel3Future = new CompletableFuture<>();
    MockChannelFactoryHelper factoryHelper =
        MockChannelFactoryHelper.builder(channelFactory)
            // init
            .success(node, channel1)
            .success(node, channel2)
            // reconnection
            .pending(node, channel3Future)
            .build();
    InOrder inOrder = inOrder(eventBus);

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");

    factoryHelper.waitForCalls(node, 2);

    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();
    assertThat(pool.channels[0]).containsOnly(channel1, channel2);
    inOrder.verify(eventBus, VERIFY_TIMEOUT.times(2)).fire(ChannelEvent.channelOpened(node));

    // Simulate fatal error on channel2
    ((ChannelPromise) channel2.closeFuture())
        .setFailure(new Exception("mock channel init failure"));
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelClosed(node));

    verify(reconnectionSchedule, VERIFY_TIMEOUT).nextDelay();
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStarted(node));
    factoryHelper.waitForCall(node);

    channel3Future.complete(channel3);
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));

    await().untilAsserted(() -> assertThat(pool.channels[0]).containsOnly(channel1, channel3));

    factoryHelper.verifyNoMoreCalls();
  }

  @Test
  public void should_reconnect_when_channel_starts_graceful_shutdown() throws Exception {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofNanos(1));

    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(2);

    DriverChannel channel1 = newMockDriverChannel(1);
    DriverChannel channel2 = newMockDriverChannel(2);
    DriverChannel channel3 = newMockDriverChannel(3);
    CompletableFuture<DriverChannel> channel3Future = new CompletableFuture<>();
    MockChannelFactoryHelper factoryHelper =
        MockChannelFactoryHelper.builder(channelFactory)
            // init
            .success(node, channel1)
            .success(node, channel2)
            // reconnection
            .pending(node, channel3Future)
            .build();
    InOrder inOrder = inOrder(eventBus);

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");

    factoryHelper.waitForCalls(node, 2);

    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();
    assertThat(pool.channels[0]).containsOnly(channel1, channel2);
    inOrder.verify(eventBus, VERIFY_TIMEOUT.times(2)).fire(ChannelEvent.channelOpened(node));

    // Simulate graceful shutdown on channel2
    ((ChannelPromise) channel2.closeStartedFuture()).setSuccess();
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelClosed(node));

    verify(reconnectionSchedule, VERIFY_TIMEOUT).nextDelay();
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStarted(node));
    factoryHelper.waitForCall(node);

    channel3Future.complete(channel3);
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));

    await().untilAsserted(() -> assertThat(pool.channels[0]).containsOnly(channel1, channel3));

    factoryHelper.verifyNoMoreCalls();
  }

  @Test
  public void should_discard_channels_from_an_exceptional_reconnection_attempt() throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(4);
    DriverChannel survivor = newMockDriverChannel(1);
    DriverChannel lost1 = newMockDriverChannel(2);
    DriverChannel lost2 = newMockDriverChannel(3);
    DriverChannel lost3 = newMockDriverChannel(4);
    DriverChannel added = newMockDriverChannel(5);
    DriverChannel broken = newMockDriverChannel(6);
    DriverChannel unprocessed = newMockDriverChannel(7);
    DriverChannel replacement1 = newMockDriverChannel(8);
    DriverChannel replacement2 = newMockDriverChannel(9);
    CompletableFuture<Boolean> cleanedBeforeNextAdminTask = new CompletableFuture<>();
    when(broken.getShardId())
        .thenAnswer(
            ignored -> {
              context
                  .getNettyOptions()
                  .adminEventExecutorGroup()
                  .next()
                  .execute(
                      () ->
                          cleanedBeforeNextAdminTask.complete(
                              broken.closeFuture().isSuccess()
                                  && unprocessed.closeFuture().isSuccess()));
              throw new IllegalStateException("processing failure");
            });
    for (DriverChannel channel : new DriverChannel[] {broken, unprocessed}) {
      when(channel.close())
          .thenAnswer(
              ignored -> {
                ((ChannelPromise) channel.closeFuture()).trySuccess();
                return channel.closeFuture();
              });
    }
    CompletableFuture<DriverChannel> addedFuture = new CompletableFuture<>();
    CompletableFuture<DriverChannel> brokenFuture = new CompletableFuture<>();
    CompletableFuture<DriverChannel> unprocessedFuture = new CompletableFuture<>();
    MockChannelFactoryHelper factoryHelper =
        MockChannelFactoryHelper.builder(channelFactory)
            .success(node, survivor)
            .success(node, lost1)
            .success(node, lost2)
            .success(node, lost3)
            .pending(node, addedFuture)
            .pending(node, brokenFuture)
            .pending(node, unprocessedFuture)
            .success(node, replacement1)
            .success(node, replacement2)
            .build();

    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    factoryHelper.waitForCalls(node, 4);
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get(5, TimeUnit.SECONDS);
    for (DriverChannel channel : new DriverChannel[] {lost1, lost2, lost3}) {
      ((ChannelPromise) channel.closeFuture()).setFailure(new Exception("lost channel"));
    }
    verify(eventBus, VERIFY_TIMEOUT.times(3)).fire(ChannelEvent.channelClosed(node));
    pool.reconnectNow();
    factoryHelper.waitForCalls(node, 3);
    addedFuture.complete(added);
    brokenFuture.complete(broken);
    unprocessedFuture.complete(unprocessed);

    verify(broken, VERIFY_TIMEOUT).close();
    verify(unprocessed, VERIFY_TIMEOUT).close();
    assertThat(cleanedBeforeNextAdminTask.get(5, TimeUnit.SECONDS)).isTrue();
    verify(reconnectionSchedule, VERIFY_TIMEOUT.times(2)).nextDelay();
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(pool.channels[0]).containsOnly(survivor, added));

    pool.reconnectNow();
    factoryHelper.waitForCalls(node, 2);
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(
            () ->
                assertThat(pool.channels[0])
                    .containsOnly(survivor, added, replacement1, replacement2));
    verify(added, never()).close();
    verify(added, never()).forceClose();
    verify(eventBus, VERIFY_TIMEOUT.times(7)).fire(ChannelEvent.channelOpened(node));
    factoryHelper.verifyNoMoreCalls();
  }

  @Test
  public void should_remove_channel_when_open_notification_fails() throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(2);
    DriverChannel survivor = newMockDriverChannel(1);
    DriverChannel lost = newMockDriverChannel(2);
    DriverChannel broken = newMockDriverChannel(3);
    DriverChannel replacement = newMockDriverChannel(4);
    when(broken.close())
        .thenAnswer(
            ignored -> {
              ((ChannelPromise) broken.closeFuture()).trySuccess();
              return broken.closeFuture();
            });
    CompletableFuture<DriverChannel> brokenFuture = new CompletableFuture<>();
    MockChannelFactoryHelper factoryHelper =
        MockChannelFactoryHelper.builder(channelFactory)
            .success(node, survivor)
            .success(node, lost)
            .pending(node, brokenFuture)
            .success(node, replacement)
            .build();
    AtomicBoolean failNotification = new AtomicBoolean(false);
    AtomicInteger firstConnectionCount = new AtomicInteger();
    AtomicInteger secondConnectionCount = new AtomicInteger();
    for (AtomicInteger count : new AtomicInteger[] {firstConnectionCount, secondConnectionCount}) {
      eventBus.register(
          ChannelEvent.class,
          event -> {
            if (event.type == ChannelEvent.Type.OPENED) {
              count.incrementAndGet();
              if (failNotification.getAndSet(false)) {
                throw new IllegalStateException("notification failure");
              }
            } else if (event.type == ChannelEvent.Type.CLOSED) {
              count.decrementAndGet();
            }
          });
    }
    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    factoryHelper.waitForCalls(node, 2);
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get(5, TimeUnit.SECONDS);
    failNotification.set(true);

    ((ChannelPromise) lost.closeFuture()).setFailure(new Exception("lost channel"));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelClosed(node));
    pool.reconnectNow();
    factoryHelper.waitForCall(node);
    brokenFuture.complete(broken);
    verify(broken, VERIFY_TIMEOUT).close();
    assertThat(broken.closeFuture()).isSuccess();
    verify(reconnectionSchedule, VERIFY_TIMEOUT.times(2)).nextDelay();
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(pool.channels[0]).containsOnly(survivor);
              assertThat(firstConnectionCount).hasValue(1);
              assertThat(secondConnectionCount).hasValue(1);
            });

    pool.reconnectNow();
    factoryHelper.waitForCall(node);
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(pool.channels[0]).containsOnly(survivor, replacement);
              assertThat(firstConnectionCount).hasValue(2);
              assertThat(secondConnectionCount).hasValue(2);
            });
    verify(survivor, never()).close();
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));
    factoryHelper.verifyNoMoreCalls();
  }

  @Test
  public void should_let_current_attempt_complete_when_reconnecting_now()
      throws ExecutionException, InterruptedException {
    when(reconnectionSchedule.nextDelay()).thenReturn(Duration.ofNanos(1));

    when(defaultProfile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE)).thenReturn(1);

    DriverChannel channel1 = newMockDriverChannel(1);
    DriverChannel channel2 = newMockDriverChannel(2);
    CompletableFuture<DriverChannel> channel2Future = new CompletableFuture<>();
    MockChannelFactoryHelper factoryHelper =
        MockChannelFactoryHelper.builder(channelFactory)
            // init
            .success(node, channel1)
            // reconnection
            .pending(node, channel2Future)
            .build();

    InOrder inOrder = inOrder(eventBus);

    // Initial connection
    CompletionStage<ChannelPool> poolFuture =
        ChannelPool.init(node, null, NodeDistance.LOCAL, context, "test");
    factoryHelper.waitForCalls(node, 1);
    assertThatStage(poolFuture).isSuccess();
    ChannelPool pool = poolFuture.toCompletableFuture().get();
    inOrder.verify(eventBus, VERIFY_TIMEOUT.times(1)).fire(ChannelEvent.channelOpened(node));

    // Kill channel1, reconnection begins and starts initializing channel2, but the initialization
    // is still pending (channel2Future not completed)
    ((ChannelPromise) channel1.closeStartedFuture()).setSuccess();
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelClosed(node));
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStarted(node));
    verify(reconnectionSchedule, VERIFY_TIMEOUT).nextDelay();
    factoryHelper.waitForCalls(node, 1);

    // Force a reconnection, should not try to create a new channel since we have a pending one
    pool.reconnectNow();
    TimeUnit.MILLISECONDS.sleep(200);
    factoryHelper.verifyNoMoreCalls();
    inOrder.verify(eventBus, never()).fire(any());

    // Complete the initialization of channel2, reconnection succeeds
    channel2Future.complete(channel2);
    inOrder.verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.channelOpened(node));
    verify(eventBus, VERIFY_TIMEOUT).fire(ChannelEvent.reconnectionStopped(node));

    await().untilAsserted(() -> assertThat(pool.channels[0]).containsOnly(channel2));

    factoryHelper.verifyNoMoreCalls();
  }
}
