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
package com.datastax.oss.driver.internal.core.cql;

import static com.datastax.oss.driver.Assertions.assertThat;
import static com.datastax.oss.driver.Assertions.assertThatStage;
import static com.datastax.oss.driver.internal.core.cql.CqlRequestHandlerTestBase.defaultFrameOf;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.retry.RetryPolicy;
import com.datastax.oss.driver.api.core.retry.RetryVerdict;
import com.datastax.oss.driver.api.core.servererrors.OverloadedException;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.internal.core.channel.ResponseCallback;
import com.datastax.oss.driver.internal.core.session.throttling.ConcurrencyLimitingRequestThrottler;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.request.Prepare;
import com.datastax.oss.protocol.internal.response.Error;
import com.datastax.oss.protocol.internal.response.result.ColumnSpec;
import com.datastax.oss.protocol.internal.response.result.Prepared;
import com.datastax.oss.protocol.internal.response.result.RawType;
import com.datastax.oss.protocol.internal.response.result.RowsMetadata;
import com.datastax.oss.protocol.internal.util.Bytes;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class CqlPrepareHandlerTest {

  private static final DefaultPrepareRequest PREPARE_REQUEST =
      new DefaultPrepareRequest("mock query");

  @Mock private Node node1;
  @Mock private Node node2;
  @Mock private Node node3;

  private final Map<String, ByteBuffer> payload =
      ImmutableMap.of("key1", ByteBuffer.wrap(new byte[] {1, 2, 3, 4}));

  @Before
  public void setup() {
    MockitoAnnotations.initMocks(this);
  }

  @Test
  public void should_defer_timeout_and_cancellation_until_prepare_is_enqueued() throws Exception {
    for (boolean cancel : new boolean[] {false, true}) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        when(harness.defaultProfile.getInt(
                DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
            .thenReturn(1);
        when(harness.defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
            .thenReturn(1);
        ConcurrencyLimitingRequestThrottler throttler =
            spy(new ConcurrencyLimitingRequestThrottler(harness.getContext()));
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        Throttled blocker = mock(Throttled.class);
        throttler.register(blocker);
        doAnswer(
                invocation -> {
                  CqlPrepareHandler handler = invocation.getArgument(0);
                  completePrepare(harness, handler, cancel);
                  verify(throttler, never()).signalTimeout(handler);
                  verify(throttler, never()).signalCancel(handler);
                  invocation.callRealMethod();
                  assertThat(throttler.getQueueSize()).isEqualTo(1);
                  return null;
                })
            .when(throttler)
            .register(any(CqlPrepareHandler.class));

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");

        assertThat(throttler.getQueueSize()).isZero();
        verifyPrepareRelease(throttler, handler, cancel);
        Throttled probe = mock(Throttled.class);
        throttler.register(probe);
        verify(probe, never()).onThrottleReady(anyBoolean());
        throttler.signalSuccess(blocker);
        verify(probe).onThrottleReady(true);
        throttler.signalSuccess(probe);
      }
    }
  }

  @Test
  public void should_release_timeout_and_cancellation_at_admission_before_register_returns()
      throws Exception {
    for (boolean cancel : new boolean[] {false, true}) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        RequestThrottler throttler = mock(RequestThrottler.class);
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        doAnswer(
                invocation -> {
                  CqlPrepareHandler handler = invocation.getArgument(0);
                  completePrepare(harness, handler, cancel);
                  verify(throttler, never()).signalTimeout(handler);
                  verify(throttler, never()).signalCancel(handler);
                  handler.onThrottleReady(false);
                  verifyPrepareRelease(throttler, handler, cancel);
                  return null;
                })
            .when(throttler)
            .register(any());

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
        handler.onThrottleReady(true);
        verifyPrepareRelease(throttler, handler, cancel);
      }
    }
  }

  @Test
  public void should_not_release_rejected_prepare_after_timeout_or_cancellation() throws Exception {
    for (boolean cancel : new boolean[] {false, true}) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        when(harness.defaultProfile.getInt(
                DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
            .thenReturn(1);
        when(harness.defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
            .thenReturn(0);
        ConcurrencyLimitingRequestThrottler throttler =
            spy(new ConcurrencyLimitingRequestThrottler(harness.getContext()));
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        Throttled blocker = mock(Throttled.class);
        throttler.register(blocker);
        doAnswer(
                invocation -> {
                  CqlPrepareHandler handler = invocation.getArgument(0);
                  completePrepare(harness, handler, cancel);
                  return invocation.callRealMethod();
                })
            .when(throttler)
            .register(any(CqlPrepareHandler.class));

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
        verify(throttler, never()).signalTimeout(handler);
        verify(throttler, never()).signalCancel(handler);
        verify(throttler, never()).signalError(eq(handler), any());
        Throttled probe = mock(Throttled.class);
        throttler.register(probe);
        verify(probe, never()).onThrottleReady(anyBoolean());
        throttler.signalSuccess(blocker);
      }
    }
  }

  @Test
  public void should_handle_timeout_before_timer_handle_and_throttler_are_assigned()
      throws Exception {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      Timer timer = mock(Timer.class);
      Timeout timeout = mock(Timeout.class);
      doAnswer(
              invocation -> {
                TimerTask task = invocation.getArgument(0);
                task.run(timeout);
                return timeout;
              })
          .when(timer)
          .newTimeout(any(), anyLong(), any(TimeUnit.class));
      when(harness.nettyOptions.getTimer()).thenReturn(timer);
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);

      CqlPrepareHandler handler =
          new CqlPrepareHandler(
              PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");

      assertThatStage(handler.handle())
          .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
      verify(throttler, never()).register(any());
      verify(throttler, never()).signalTimeout(any());
      verify(throttler, never()).signalCancel(any());
      verify(timeout).cancel();
    }
  }

  @Test
  public void should_preserve_registration_failure_without_releasing_an_unowned_prepare()
      throws Exception {
    for (boolean admitted : new boolean[] {false, true}) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        RequestThrottler throttler = mock(RequestThrottler.class);
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        RuntimeException failure = new RuntimeException("registration failed");
        AtomicReference<CqlPrepareHandler> request = new AtomicReference<>();
        doAnswer(
                invocation -> {
                  CqlPrepareHandler handler = invocation.getArgument(0);
                  request.set(handler);
                  completePrepare(harness, handler, false);
                  if (admitted) {
                    handler.onThrottleReady(false);
                  }
                  throw failure;
                })
            .when(throttler)
            .register(any());

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
        assertThat(handler).isSameAs(request.get());
        assertThatStage(handler.handle())
            .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
        verify(throttler, times(admitted ? 1 : 0)).signalTimeout(request.get());
      }
    }
  }

  @Test
  public void should_complete_result_when_registration_fails() {
    for (boolean admitted : new boolean[] {false, true}) {
      RequestHandlerTestHarness.Builder builder = RequestHandlerTestHarness.builder();
      builder.customBehavior(node1);
      try (RequestHandlerTestHarness harness = builder.build()) {
        RequestThrottler throttler = mock(RequestThrottler.class);
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        RuntimeException failure = new RuntimeException("registration failed");
        doAnswer(
                invocation -> {
                  CqlPrepareHandler handler = invocation.getArgument(0);
                  if (admitted) {
                    handler.onThrottleReady(false);
                  }
                  throw failure;
                })
            .when(throttler)
            .register(any());

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");

        assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
        verify(throttler, times(admitted ? 1 : 0)).signalError(handler, failure);
        verify(throttler, never()).signalTimeout(any());
        verify(throttler, never()).signalCancel(any());
      }
    }
  }

  @Test
  public void should_release_prepare_admitted_after_registration_failure() {
    for (boolean timedOut : new boolean[] {false, true}) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        RequestThrottler throttler = mock(RequestThrottler.class);
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        RuntimeException failure = new RuntimeException("registration failed");
        doAnswer(
                invocation -> {
                  if (timedOut) {
                    completePrepare(harness, invocation.getArgument(0), false);
                  }
                  throw failure;
                })
            .when(throttler)
            .register(any());

        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");

        verify(throttler, never()).signalError(any(), any());
        verify(throttler, never()).signalTimeout(any());
        handler.onThrottleReady(true);
        handler.onThrottleReady(true);
        if (timedOut) {
          verify(throttler).signalTimeout(handler);
          assertThatStage(handler.handle())
              .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
        } else {
          verify(throttler).signalError(handler, failure);
          assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
        }
        verify(throttler, never()).signalCancel(any());
      }
    }
  }

  @Test
  public void should_propagate_fatal_timeout_cleanup_failure_after_registration() throws Exception {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      CqlPrepareHandler handler =
          new CqlPrepareHandler(
              PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
      AssertionError failure = new AssertionError("next request failed");
      doThrow(failure).when(throttler).signalTimeout(handler);
      Timeout timeout = harness.nextScheduledTimeout();

      assertThatThrownBy(() -> timeout.task().run(timeout)).isSameAs(failure);
      assertThatStage(handler.handle())
          .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
      verify(throttler).signalTimeout(handler);
    }
  }

  @Test
  public void should_propagate_fatal_registration_cleanup_failure() {
    RequestHandlerTestHarness.Builder builder = RequestHandlerTestHarness.builder();
    builder.customBehavior(node1);
    try (RequestHandlerTestHarness harness = builder.build()) {
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      RuntimeException failure = new RuntimeException("registration failed");
      AssertionError cleanupFailure = new AssertionError("cleanup failed");
      AtomicReference<CqlPrepareHandler> request = new AtomicReference<>();
      doAnswer(
              invocation -> {
                CqlPrepareHandler handler = invocation.getArgument(0);
                request.set(handler);
                handler.onThrottleReady(false);
                throw failure;
              })
          .when(throttler)
          .register(any());
      doThrow(cleanupFailure).when(throttler).signalError(any(), any());

      assertThatThrownBy(
              () ->
                  new CqlPrepareHandler(
                      PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test"))
          .isSameAs(cleanupFailure);
      assertThatStage(request.get().handle())
          .isFailed(error -> assertThat(error).isSameAs(failure));
      verify(throttler).signalError(request.get(), failure);
    }
  }

  @Test
  public void should_propagate_fatal_deferred_cleanup_failure_after_registration() {
    for (boolean admitBeforeReturn : new boolean[] {false, true}) {
      for (boolean cancel : new boolean[] {false, true}) {
        try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
          RequestThrottler throttler = mock(RequestThrottler.class);
          when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
          AssertionError failure = new AssertionError("cleanup failed");
          AtomicReference<CqlPrepareHandler> request = new AtomicReference<>();
          doAnswer(
                  invocation -> {
                    CqlPrepareHandler handler = invocation.getArgument(0);
                    request.set(handler);
                    completePrepare(harness, handler, cancel);
                    if (admitBeforeReturn) {
                      handler.onThrottleReady(false);
                    }
                    return null;
                  })
              .when(throttler)
              .register(any());
          doThrow(failure).when(throttler).signalTimeout(any());
          doThrow(failure).when(throttler).signalCancel(any());

          assertThatThrownBy(
                  () ->
                      new CqlPrepareHandler(
                          PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test"))
              .isSameAs(failure);
          verifyPrepareRelease(throttler, request.get(), cancel);
        }
      }
    }
  }

  @Test
  public void should_propagate_fatal_registration_failure() {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      AssertionError failure = new AssertionError("registration failed");
      AtomicReference<CqlPrepareHandler> request = new AtomicReference<>();
      doAnswer(
              invocation -> {
                request.set(invocation.getArgument(0));
                throw failure;
              })
          .when(throttler)
          .register(any());

      assertThatThrownBy(
              () ->
                  new CqlPrepareHandler(
                      PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test"))
          .isSameAs(failure);
      assertThatStage(request.get().handle())
          .isFailed(error -> assertThat(error).isSameAs(failure));
      verify(throttler, never()).signalError(any(), any());
    }
  }

  @Test
  public void should_release_throttler_before_running_failure_callbacks() throws Exception {
    for (boolean queued : new boolean[] {false, true}) {
      RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
      harnessBuilder.customBehavior(node1);
      try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
        DriverExecutionProfile profile = harness.getContext().getConfig().getDefaultProfile();
        when(profile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
            .thenReturn(1);
        when(profile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
            .thenReturn(queued ? 1 : 0);
        ConcurrencyLimitingRequestThrottler throttler =
            new ConcurrencyLimitingRequestThrottler(harness.getContext());
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        Throttled blocker = mock(Throttled.class);
        if (queued) {
          throttler.register(blocker);
        }
        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
        Throttled retry = mock(Throttled.class);
        handler.handle().whenComplete((result, error) -> throttler.register(retry));

        Timeout timeout = harness.nextScheduledTimeout();
        timeout.task().run(timeout);

        assertThatStage(handler.handle())
            .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
        verify(retry, never()).onThrottleFailure(any());
        if (queued) {
          throttler.signalSuccess(blocker);
        }
        verify(retry).onThrottleReady(queued);
      }
    }
  }

  private static void completePrepare(
      RequestHandlerTestHarness harness, CqlPrepareHandler handler, boolean cancel)
      throws Exception {
    if (cancel) {
      handler.handle().cancel(false);
      assertThat(handler.handle()).isCancelled();
      assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();
    } else {
      Timeout timeout = harness.nextScheduledTimeout();
      timeout.task().run(timeout);
      assertThatStage(handler.handle())
          .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
    }
  }

  private static void verifyPrepareRelease(
      RequestThrottler throttler, CqlPrepareHandler handler, boolean cancel) {
    verify(throttler, times(cancel ? 0 : 1)).signalTimeout(handler);
    verify(throttler, times(cancel ? 1 : 0)).signalCancel(handler);
  }

  @Test
  public void should_release_delayed_prepare_slot_once_when_setup_fails() {
    RuntimeException failure = new RuntimeException("mock failure");
    DefaultPrepareRequest prepareRequest = spy(new DefaultPrepareRequest("mock query"));
    doThrow(failure).when(prepareRequest).getCustomPayload();
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(harness
              .getContext()
              .getConfig()
              .getDefaultProfile()
              .getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
          .thenReturn(1);
      when(harness
              .getContext()
              .getConfig()
              .getDefaultProfile()
              .getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
          .thenReturn(10);
      ConcurrencyLimitingRequestThrottler throttler =
          new ConcurrencyLimitingRequestThrottler(harness.getContext());
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);

      Throttled blocker = mock(Throttled.class);
      throttler.register(blocker);
      CqlPrepareHandler handler =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test");

      assertThatStage(handler.handle()).isNotDone();
      node1Behavior.verifyNoWrite();
      assertThat(throttler.getQueueSize()).isEqualTo(1);

      throttler.signalSuccess(blocker);

      assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
      node1Behavior.verifyNoWrite();
      node1Behavior.verifyPreAcquireCancelled();
      assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();

      Throttled firstProbe = mock(Throttled.class);
      Throttled secondProbe = mock(Throttled.class);
      throttler.register(firstProbe);
      throttler.register(secondProbe);
      verify(firstProbe).onThrottleReady(false);
      verify(secondProbe, never()).onThrottleReady(anyBoolean());
      assertThat(throttler.getQueueSize()).isEqualTo(1);

      throttler.signalSuccess(firstProbe);
      verify(secondProbe).onThrottleReady(true);
      throttler.signalSuccess(secondProbe);
      assertThat(throttler.getQueueSize()).isZero();
    }
  }

  @Test
  public void should_prepare_on_first_node_and_reprepare_on_others() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      node1Behavior.verifyWrite();
      node1Behavior.setWriteSuccess();
      node1Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));

      // The future waits for the reprepare attempt on other nodes, so it's not done yet.
      assertThatStage(prepareFuture).isNotDone();

      // Should now reprepare on the remaining nodes:
      node2Behavior.verifyWrite();
      node2Behavior.setWriteSuccess();
      node2Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));

      node3Behavior.verifyWrite();
      node3Behavior.setWriteSuccess();
      node3Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));

      assertThatStage(prepareFuture).isSuccess(CqlPrepareHandlerTest::assertMatchesSimplePrepared);
    }
  }

  @Test
  public void should_not_reprepare_on_other_nodes_if_disabled_in_config() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      DriverExecutionProfile config = harness.getContext().getConfig().getDefaultProfile();
      when(config.getBoolean(DefaultDriverOption.PREPARE_ON_ALL_NODES)).thenReturn(false);

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      node1Behavior.verifyWrite();
      node1Behavior.setWriteSuccess();
      node1Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));

      // The future should complete immediately:
      assertThatStage(prepareFuture).isSuccess();

      // And the other nodes should not be contacted:
      node2Behavior.verifyNoWrite();
      node3Behavior.verifyNoWrite();
    }
  }

  @Test
  public void should_ignore_errors_while_repreparing_on_other_nodes() {
    RequestHandlerTestHarness.Builder harnessBuilder =
        RequestHandlerTestHarness.builder().withResponse(node1, defaultFrameOf(simplePrepared()));
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      assertThatStage(prepareFuture).isNotDone();

      // Other nodes fail, the future should still succeed when all done
      node2Behavior.verifyWrite();
      node2Behavior.setWriteSuccess();
      node2Behavior.setResponseSuccess(
          defaultFrameOf(new Error(ProtocolConstants.ErrorCode.SERVER_ERROR, "mock error")));

      node3Behavior.verifyWrite();
      node3Behavior.setWriteFailure(new RuntimeException("mock error"));

      assertThatStage(prepareFuture).isSuccess(CqlPrepareHandlerTest::assertMatchesSimplePrepared);
    }
  }

  @Test
  public void should_retry_initial_prepare_if_recoverable_error() {
    RequestHandlerTestHarness.Builder harnessBuilder =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1,
                defaultFrameOf(new Error(ProtocolConstants.ErrorCode.OVERLOADED, "mock message")))
            .withResponse(node2, defaultFrameOf(simplePrepared()));
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      // Make node1's error recoverable, will switch to node2
      when(harness
              .getContext()
              .getRetryPolicy(anyString())
              .onErrorResponseVerdict(eq(PREPARE_REQUEST), any(OverloadedException.class), eq(0)))
          .thenReturn(RetryVerdict.RETRY_NEXT);

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      // Success on node2, reprepare on node3
      assertThatStage(prepareFuture).isNotDone();
      node3Behavior.verifyWrite();
      node3Behavior.setWriteSuccess();
      node3Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));

      assertThatStage(prepareFuture).isSuccess(CqlPrepareHandlerTest::assertMatchesSimplePrepared);
    }
  }

  @Test
  public void should_not_retry_initial_prepare_if_unrecoverable_error() {
    RequestHandlerTestHarness.Builder harnessBuilder =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1,
                defaultFrameOf(new Error(ProtocolConstants.ErrorCode.OVERLOADED, "mock message")));
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      // Make node1's error unrecoverable, will rethrow
      when(harness
              .getContext()
              .getRetryPolicy(anyString())
              .onErrorResponseVerdict(eq(PREPARE_REQUEST), any(OverloadedException.class), eq(0)))
          .thenReturn(RetryVerdict.RETHROW);

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      // Success on node2, reprepare on node3
      assertThatStage(prepareFuture)
          .isFailed(
              error -> {
                assertThat(error).isInstanceOf(OverloadedException.class);
                node2Behavior.verifyNoWrite();
                node3Behavior.verifyNoWrite();
              });
    }
  }

  @Test
  public void should_fail_if_nodes_unavailable() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    try (RequestHandlerTestHarness harness =
        harnessBuilder.withEmptyPool(node1).withEmptyPool(node2).build()) {
      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();
      assertThatStage(prepareFuture)
          .isFailed(
              error -> {
                assertThat(error).isInstanceOf(AllNodesFailedException.class);
                Map<Node, List<Throwable>> allErrors =
                    ((AllNodesFailedException) error).getAllErrors();
                assertThat(allErrors).hasSize(2);
                assertThat(allErrors)
                    .hasEntrySatisfying(
                        node1,
                        nodeErrors ->
                            assertThat(nodeErrors)
                                .singleElement()
                                .isInstanceOf(NodeUnavailableException.class));
                assertThat(allErrors)
                    .hasEntrySatisfying(
                        node2,
                        nodeErrors ->
                            assertThat(nodeErrors)
                                .singleElement()
                                .isInstanceOf(NodeUnavailableException.class));
              });
    }
  }

  @Test
  public void should_fail_if_retry_policy_ignores_error() {
    RequestHandlerTestHarness.Builder harnessBuilder =
        RequestHandlerTestHarness.builder()
            .withResponse(
                node1,
                defaultFrameOf(new Error(ProtocolConstants.ErrorCode.OVERLOADED, "mock message")));
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {

      // Make node1's error unrecoverable, will rethrow
      RetryPolicy mockRetryPolicy =
          harness.getContext().getRetryPolicy(DriverExecutionProfile.DEFAULT_NAME);
      when(mockRetryPolicy.onErrorResponseVerdict(
              eq(PREPARE_REQUEST), any(OverloadedException.class), eq(0)))
          .thenReturn(RetryVerdict.IGNORE);

      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test")
              .handle();

      // Success on node2, reprepare on node3
      assertThatStage(prepareFuture)
          .isFailed(
              error -> {
                assertThat(error)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(
                        "IGNORE decisions are not allowed for prepare requests, "
                            + "please fix your retry policy.");
                node2Behavior.verifyNoWrite();
                node3Behavior.verifyNoWrite();
              });
    }
  }

  @Test
  public void should_propagate_custom_payload_on_single_node() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    DefaultPrepareRequest prepareRequest =
        new DefaultPrepareRequest(
            SimpleStatement.newInstance("irrelevant").setCustomPayload(payload));
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);
    node1Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      DriverExecutionProfile config = harness.getContext().getConfig().getDefaultProfile();
      when(config.getBoolean(DefaultDriverOption.PREPARE_ON_ALL_NODES)).thenReturn(false);
      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test")
              .handle();
      verify(node1Behavior.channel)
          .write(any(Prepare.class), anyBoolean(), eq(payload), any(ResponseCallback.class));
      node2Behavior.verifyNoWrite();
      node3Behavior.verifyNoWrite();
      assertThatStage(prepareFuture).isSuccess(CqlPrepareHandlerTest::assertMatchesSimplePrepared);
    }
  }

  @Test
  public void should_propagate_custom_payload_on_all_nodes() {
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    DefaultPrepareRequest prepareRequest =
        new DefaultPrepareRequest(
            SimpleStatement.newInstance("irrelevant").setCustomPayload(payload));
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
    PoolBehavior node3Behavior = harnessBuilder.customBehavior(node3);
    node1Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));
    node2Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));
    node3Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      DriverExecutionProfile config = harness.getContext().getConfig().getDefaultProfile();
      when(config.getBoolean(DefaultDriverOption.PREPARE_ON_ALL_NODES)).thenReturn(true);
      CompletionStage<PreparedStatement> prepareFuture =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test")
              .handle();
      verify(node1Behavior.channel)
          .write(any(Prepare.class), anyBoolean(), eq(payload), any(ResponseCallback.class));
      verify(node2Behavior.channel)
          .write(any(Prepare.class), anyBoolean(), eq(payload), any(ResponseCallback.class));
      verify(node3Behavior.channel)
          .write(any(Prepare.class), anyBoolean(), eq(payload), any(ResponseCallback.class));
      assertThatStage(prepareFuture).isSuccess(CqlPrepareHandlerTest::assertMatchesSimplePrepared);
    }
  }

  @Test
  public void should_rethrow_fatal_prepare_setup_failure_after_cleanup() {
    AssertionError failure = new AssertionError("fatal prepare setup failure");
    DefaultPrepareRequest prepareRequest = spy(new DefaultPrepareRequest("mock query"));
    doThrow(failure).when(prepareRequest).getCustomPayload();
    RequestThrottler throttler = mock(RequestThrottler.class);
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      CqlPrepareHandler handler =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test");

      assertThatThrownBy(() -> handler.onThrottleReady(false)).isSameAs(failure);

      assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
      node1Behavior.verifyNoWrite();
      node1Behavior.verifyPreAcquireCancelled();
      assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();
      verify(throttler).signalError(handler, failure);
    }
  }

  @Test
  public void should_preserve_fatal_prepare_failure_when_permit_release_also_fails() {
    AssertionError failure = new AssertionError("fatal prepare setup failure");
    AssertionError cleanupFailure = new AssertionError("fatal next callback failure");
    DefaultPrepareRequest prepareRequest = spy(new DefaultPrepareRequest("mock query"));
    doThrow(failure).when(prepareRequest).getCustomPayload();
    RequestThrottler throttler = mock(RequestThrottler.class);
    doThrow(cleanupFailure).when(throttler).signalError(any(), eq(failure));
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      CqlPrepareHandler handler =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test");

      assertThatThrownBy(() -> handler.onThrottleReady(false)).isSameAs(failure);

      assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
      assertThat(failure.getSuppressed()).containsExactly(cleanupFailure);
      node1Behavior.verifyNoWrite();
      node1Behavior.verifyPreAcquireCancelled();
      assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();
      verify(throttler).signalError(handler, failure);
    }
  }

  @Test
  public void should_cancel_submitted_prepare_if_write_listener_registration_fails() {
    for (boolean notified : new boolean[] {false, true}) {
      for (boolean fatal : new boolean[] {false, true}) {
        Throwable failure =
            fatal
                ? new AssertionError("listener failure")
                : new IllegalStateException("listener failure");
        RequestThrottler throttler = mock(RequestThrottler.class);
        RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
        PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
        AtomicReference<ResponseCallback> callback = new AtomicReference<>();
        Future<Void> writeFuture = mock(Future.class);
        doAnswer(
                invocation -> {
                  if (notified) {
                    GenericFutureListener<Future<Void>> listener = invocation.getArgument(0);
                    listener.operationComplete(
                        ImmediateEventExecutor.INSTANCE.newSucceededFuture(null));
                  }
                  throw failure;
                })
            .when(writeFuture)
            .addListener(any());
        when(node1Behavior.getChannel().write(any(), anyBoolean(), any(), any()))
            .thenAnswer(
                invocation -> {
                  callback.set(invocation.getArgument(3));
                  return writeFuture;
                });
        try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
          when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
          CqlPrepareHandler handler =
              new CqlPrepareHandler(
                  PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");

          if (fatal) {
            assertThatThrownBy(() -> handler.onThrottleReady(false)).isSameAs(failure);
          } else {
            handler.onThrottleReady(false);
          }

          assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
          verify(node1Behavior.getChannel(), atLeastOnce()).cancel(callback.get());
          node1Behavior.verifyPreAcquireNotCancelled();
          assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();
          callback.get().onFailure(new IllegalStateException("late channel failure"));
          verify(throttler).signalError(handler, failure);
        }
      }
    }
  }

  @Test
  public void should_not_release_prepare_permit_twice_if_listener_fails_after_response() {
    for (boolean fatal : new boolean[] {false, true}) {
      Throwable failure =
          fatal
              ? new AssertionError("listener failure")
              : new IllegalStateException("listener failure");
      RequestThrottler throttler = mock(RequestThrottler.class);
      RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
      PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);
      PoolBehavior node2Behavior = harnessBuilder.customBehavior(node2);
      AtomicReference<ResponseCallback> callback = new AtomicReference<>();
      Future<Void> writeFuture = mock(Future.class);
      when(node1Behavior.getChannel().write(any(), anyBoolean(), any(), any()))
          .thenAnswer(
              invocation -> {
                callback.set(invocation.getArgument(3));
                return writeFuture;
              });
      try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
        when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
        CqlPrepareHandler handler =
            new CqlPrepareHandler(
                PREPARE_REQUEST, harness.getSession(), harness.getContext(), "test");
        doAnswer(
                invocation -> {
                  callback.get().onResponse(defaultFrameOf(simplePrepared()));
                  assertThatStage(handler.handle()).isNotDone();
                  throw failure;
                })
            .when(writeFuture)
            .addListener(any());

        if (fatal) {
          assertThatThrownBy(() -> handler.onThrottleReady(false)).isSameAs(failure);
        } else {
          handler.onThrottleReady(false);
        }

        assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
        verify(throttler).signalSuccess(handler);
        verify(throttler, never()).signalError(eq(handler), any());
        verify(node1Behavior.getChannel(), atLeastOnce()).cancel(callback.get());
        node1Behavior.verifyPreAcquireNotCancelled();
        assertThat(harness.nextScheduledTimeout().isCancelled()).isTrue();
        // Finish the queued fan-out request and check that it cannot replace the failure.
        ArgumentCaptor<Throttled> requests = ArgumentCaptor.forClass(Throttled.class);
        verify(throttler, times(2)).register(requests.capture());
        requests.getAllValues().get(1).onThrottleReady(false);
        node2Behavior.verifyWrite();
        node2Behavior.setWriteSuccess();
        node2Behavior.setResponseSuccess(defaultFrameOf(simplePrepared()));
        assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
        verify(throttler).signalSuccess(handler);
        verify(throttler, never()).signalError(eq(handler), any());
      }
    }
  }

  @Test
  public void should_cancel_pre_acquired_id_if_initial_prepare_payload_access_fails() {
    RuntimeException failure = new RuntimeException("mock failure");
    DefaultPrepareRequest prepareRequest = spy(new DefaultPrepareRequest("mock query"));
    doThrow(failure).when(prepareRequest).getCustomPayload();
    RequestThrottler throttler = mock(RequestThrottler.class);
    doAnswer(
            invocation -> {
              invocation.getArgument(0, Throttled.class).onThrottleReady(false);
              return null;
            })
        .when(throttler)
        .register(any());
    RequestHandlerTestHarness.Builder harnessBuilder = RequestHandlerTestHarness.builder();
    PoolBehavior node1Behavior = harnessBuilder.customBehavior(node1);

    try (RequestHandlerTestHarness harness = harnessBuilder.build()) {
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      CqlPrepareHandler handler =
          new CqlPrepareHandler(prepareRequest, harness.getSession(), harness.getContext(), "test");

      assertThatStage(handler.handle()).isFailed(error -> assertThat(error).isSameAs(failure));
      node1Behavior.verifyNoWrite();
      node1Behavior.verifyPreAcquireCancelled();
      verify(throttler).signalError(handler, failure);
    }
  }

  private static Message simplePrepared() {
    RowsMetadata variablesMetadata =
        new RowsMetadata(
            ImmutableList.of(
                new ColumnSpec(
                    "ks",
                    "table",
                    "key",
                    0,
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR))),
            null,
            new int[] {0},
            null);
    RowsMetadata resultMetadata =
        new RowsMetadata(
            ImmutableList.of(
                new ColumnSpec(
                    "ks",
                    "table",
                    "message",
                    0,
                    RawType.PRIMITIVES.get(ProtocolConstants.DataType.VARCHAR))),
            null,
            new int[] {},
            null);
    return new Prepared(
        Bytes.fromHexString("0xffff").array(), null, variablesMetadata, resultMetadata);
  }

  private static void assertMatchesSimplePrepared(PreparedStatement statement) {
    assertThat(Bytes.toHexString(statement.getId())).isEqualTo("0xffff");

    ColumnDefinitions variableDefinitions = statement.getVariableDefinitions();
    assertThat(variableDefinitions).hasSize(1);
    assertThat(variableDefinitions.get(0).getName().asInternal()).isEqualTo("key");

    ColumnDefinitions resultSetDefinitions = statement.getResultSetDefinitions();
    assertThat(resultSetDefinitions).hasSize(1);
    assertThat(resultSetDefinitions.get(0).getName().asInternal()).isEqualTo("message");
  }
}
