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

import static com.datastax.oss.driver.Assertions.assertThatStage;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.PrepareRequest;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.datastax.oss.driver.shaded.guava.common.cache.Cache;
import io.netty.util.Timeout;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * Unit tests for {@link CqlPrepareAsyncProcessor} focusing on the caching behavior of {@link
 * CqlPrepareAsyncProcessor#process} with respect to defensive copies and weak-value retention.
 */
public class CqlPrepareAsyncProcessorTest {

  private CqlPrepareAsyncProcessor processor;
  private Cache<PrepareRequest, CompletableFuture<PreparedStatement>> cache;

  @Before
  public void setup() {
    processor = new CqlPrepareAsyncProcessor(Optional.empty());
    cache = processor.getCache();
  }

  /**
   * When the cached future is already completed, process() should return the exact same instance
   * (identity). This ensures callers hold a strong reference to the cached CF, preventing
   * weak-value eviction under GC pressure.
   */
  @Test
  public void should_return_cached_future_directly_when_already_completed() throws Exception {
    PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
    PreparedStatement ps = Mockito.mock(PreparedStatement.class);

    // Pre-populate cache with a completed future
    CompletableFuture<PreparedStatement> completed = CompletableFuture.completedFuture(ps);
    cache.put(request, completed);

    // process() should return the exact same object
    CompletionStage<PreparedStatement> returned = processor.process(request, null, null, "test");

    assertThat(returned).isSameAs(completed);
  }

  /**
   * When the cached future is still in-flight (not yet done), process() should return a defensive
   * copy to protect the cache from cancellation by the caller.
   */
  @Test
  public void should_return_defensive_copy_when_future_is_in_flight() throws Exception {
    PrepareRequest request = new DefaultPrepareRequest("SELECT 1");

    // Pre-populate cache with an incomplete future
    CompletableFuture<PreparedStatement> inFlight = new CompletableFuture<>();
    cache.put(request, inFlight);

    CompletionStage<PreparedStatement> returned = processor.process(request, null, null, "test");

    // Should NOT be the same instance
    assertThat(returned).isNotSameAs(inFlight);

    // Cancelling the returned copy should NOT affect the cached future
    returned.toCompletableFuture().cancel(false);
    assertThat(inFlight.isCancelled()).isFalse();
  }

  @Test
  public void should_fail_cached_waiters_and_evict_after_registration_failure() {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      RuntimeException failure = new RuntimeException("registration failed");
      AtomicReference<CompletionStage<PreparedStatement>> concurrent = new AtomicReference<>();
      doAnswer(
              invocation -> {
                concurrent.set(
                    processor.process(request, harness.getSession(), harness.getContext(), "test"));
                throw failure;
              })
          .when(throttler)
          .register(any());

      CompletionStage<PreparedStatement> result =
          processor.process(request, harness.getSession(), harness.getContext(), "test");

      assertThatStage(result).isFailed(error -> assertThat(error).isSameAs(failure));
      assertThatStage(concurrent.get()).isFailed(error -> assertThat(error).isSameAs(failure));
      assertThat(cache.getIfPresent(request)).isNull();
    }
  }

  @Test
  public void should_fail_cached_waiters_when_construction_fails_before_result_initialization() {
    for (Throwable failure :
        new Throwable[] {
          new IllegalStateException("construction failed"),
          new AssertionError("construction failed")
        }) {
      try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
        PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
        AtomicReference<CompletionStage<PreparedStatement>> concurrent = new AtomicReference<>();
        doAnswer(
                invocation -> {
                  concurrent.set(
                      processor.process(
                          request, harness.getSession(), harness.getContext(), "test"));
                  throw failure;
                })
            .when(harness.getContext())
            .getRequestThrottler();

        assertThatThrownBy(
                () ->
                    processor.process(request, harness.getSession(), harness.getContext(), "test"))
            .isSameAs(failure);

        assertThatStage(concurrent.get()).isFailed(error -> assertThat(error).isSameAs(failure));
        assertThat(cache.getIfPresent(request)).isNull();
      }
    }
  }

  @Test
  public void should_fail_cached_waiters_when_registration_cleanup_also_fails() {
    RequestHandlerTestHarness.Builder builder = RequestHandlerTestHarness.builder();
    builder.customBehavior(mock(Node.class));
    try (RequestHandlerTestHarness harness = builder.build()) {
      PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      RuntimeException failure = new RuntimeException("registration failed");
      RuntimeException cleanupFailure = new RuntimeException("cleanup failed");
      AtomicReference<CompletionStage<PreparedStatement>> concurrent = new AtomicReference<>();
      AtomicReference<CqlPrepareHandler> handler = new AtomicReference<>();
      doAnswer(
              invocation -> {
                CqlPrepareHandler admitted = invocation.getArgument(0);
                handler.set(admitted);
                concurrent.set(
                    processor.process(request, harness.getSession(), harness.getContext(), "test"));
                admitted.onThrottleReady(false);
                throw failure;
              })
          .when(throttler)
          .register(any());
      doThrow(cleanupFailure).when(throttler).signalError(any(), any());

      CompletionStage<PreparedStatement> result =
          processor.process(request, harness.getSession(), harness.getContext(), "test");

      assertThatStage(result).isFailed(error -> assertThat(error).isSameAs(failure));
      assertThatStage(concurrent.get()).isFailed(error -> assertThat(error).isSameAs(failure));
      assertThat(cache.getIfPresent(request)).isNull();
      verify(throttler, times(1)).signalError(handler.get(), failure);
      handler.get().onThrottleReady(true);
      verify(throttler, times(1)).signalError(handler.get(), failure);
    }
  }

  @Test
  public void should_fail_cached_waiters_when_deferred_cleanup_fails_after_registration() {
    for (boolean admitBeforeReturn : new boolean[] {false, true}) {
      for (boolean cancel : new boolean[] {false, true}) {
        try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
          PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
          RequestThrottler throttler = mock(RequestThrottler.class);
          when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
          RuntimeException cleanupFailure = new RuntimeException("cleanup failed");
          AtomicReference<CompletionStage<PreparedStatement>> concurrent = new AtomicReference<>();
          AtomicReference<CqlPrepareHandler> handler = new AtomicReference<>();
          doAnswer(
                  invocation -> {
                    CqlPrepareHandler queued = invocation.getArgument(0);
                    handler.set(queued);
                    concurrent.set(
                        processor.process(
                            request, harness.getSession(), harness.getContext(), "test"));
                    if (cancel) {
                      queued.handle().cancel(false);
                    } else {
                      Timeout timeout = harness.nextScheduledTimeout();
                      timeout.task().run(timeout);
                    }
                    if (admitBeforeReturn) {
                      queued.onThrottleReady(false);
                    }
                    return null;
                  })
              .when(throttler)
              .register(any());
          doThrow(cleanupFailure).when(throttler).signalTimeout(any());
          doThrow(cleanupFailure).when(throttler).signalCancel(any());

          CompletionStage<PreparedStatement> result =
              processor.process(request, harness.getSession(), harness.getContext(), "test");

          Class<? extends Throwable> expected =
              cancel ? CancellationException.class : DriverTimeoutException.class;
          if (cancel) {
            assertThatStage(result).isCancelled();
          } else {
            assertThatStage(result).isFailed(error -> assertThat(error).isInstanceOf(expected));
          }
          assertThatStage(concurrent.get())
              .isFailed(error -> assertThat(error).isInstanceOf(expected));
          assertThat(cache.getIfPresent(request)).isNull();
          verify(throttler, times(cancel ? 0 : 1)).signalTimeout(handler.get());
          verify(throttler, times(cancel ? 1 : 0)).signalCancel(handler.get());
          handler.get().onThrottleReady(true);
          verify(throttler, times(cancel ? 0 : 1)).signalTimeout(handler.get());
          verify(throttler, times(cancel ? 1 : 0)).signalCancel(handler.get());
        }
      }
    }
  }

  @Test
  public void should_preserve_cached_waiter_outcome_before_propagating_fatal_deferred_cleanup() {
    for (boolean admitBeforeReturn : new boolean[] {false, true}) {
      for (boolean cancel : new boolean[] {false, true}) {
        try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
          PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
          RequestThrottler throttler = mock(RequestThrottler.class);
          when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
          Error cleanupFailure = new AssertionError("cleanup failed");
          AtomicReference<CompletionStage<PreparedStatement>> concurrent = new AtomicReference<>();
          AtomicReference<CqlPrepareHandler> handler = new AtomicReference<>();
          doAnswer(
                  invocation -> {
                    CqlPrepareHandler queued = invocation.getArgument(0);
                    handler.set(queued);
                    concurrent.set(
                        processor.process(
                            request, harness.getSession(), harness.getContext(), "test"));
                    if (cancel) {
                      queued.handle().cancel(false);
                    } else {
                      Timeout timeout = harness.nextScheduledTimeout();
                      timeout.task().run(timeout);
                    }
                    if (admitBeforeReturn) {
                      queued.onThrottleReady(false);
                    }
                    return null;
                  })
              .when(throttler)
              .register(any());
          doThrow(cleanupFailure).when(throttler).signalTimeout(any());
          doThrow(cleanupFailure).when(throttler).signalCancel(any());

          assertThatThrownBy(
                  () ->
                      processor.process(
                          request, harness.getSession(), harness.getContext(), "test"))
              .as("admitBeforeReturn=%s, cancel=%s", admitBeforeReturn, cancel)
              .isSameAs(cleanupFailure);

          Class<? extends Throwable> expected =
              cancel ? CancellationException.class : DriverTimeoutException.class;
          assertThatStage(concurrent.get())
              .isFailed(error -> assertThat(error).isInstanceOf(expected));
          assertThat(cache.getIfPresent(request)).isNull();
          verify(throttler, times(cancel ? 0 : 1)).signalTimeout(handler.get());
          verify(throttler, times(cancel ? 1 : 0)).signalCancel(handler.get());
          handler.get().onThrottleReady(true);
          verify(throttler, times(cancel ? 0 : 1)).signalTimeout(handler.get());
          verify(throttler, times(cancel ? 1 : 0)).signalCancel(handler.get());
          doNothing().when(throttler).register(any());
          CompletionStage<PreparedStatement> retry =
              processor.process(request, harness.getSession(), harness.getContext(), "test");
          assertThat(retry.toCompletableFuture().isDone()).isFalse();
          assertThat(cache.getIfPresent(request)).isNotNull();
          verify(throttler, times(2)).register(any());
          cache.invalidate(request);
        }
      }
    }
  }

  @Test
  public void should_keep_retry_cached_when_previous_construction_cleanup_throws() {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      PrepareRequest request = new DefaultPrepareRequest("SELECT 1");
      RequestThrottler throttler = mock(RequestThrottler.class);
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      Error cleanupFailure = new AssertionError("cleanup failed");
      AtomicReference<CompletionStage<PreparedStatement>> retry = new AtomicReference<>();
      AtomicReference<CompletableFuture<PreparedStatement>> retryCached = new AtomicReference<>();
      doAnswer(
              invocation -> {
                Timeout timeout = harness.nextScheduledTimeout();
                timeout.task().run(timeout);
                return null;
              })
          .when(throttler)
          .register(any());
      doAnswer(
              invocation -> {
                assertThat(cache.getIfPresent(request)).isNull();
                doNothing().when(throttler).register(any());
                retry.set(
                    processor.process(request, harness.getSession(), harness.getContext(), "test"));
                retryCached.set(cache.getIfPresent(request));
                throw cleanupFailure;
              })
          .when(throttler)
          .signalTimeout(any());

      assertThatThrownBy(
              () -> processor.process(request, harness.getSession(), harness.getContext(), "test"))
          .isSameAs(cleanupFailure);

      assertThatStage(retry.get()).isNotDone();
      assertThat(retryCached.get()).isNotNull();
      assertThat(cache.getIfPresent(request)).isSameAs(retryCached.get());
      verify(throttler, times(2)).register(any());
    }
  }

  @Test
  public void should_match_udt_by_name_when_field_definitions_differ() {
    UserDefinedType oldType =
        new UserDefinedTypeBuilder("ks", "test_type_2")
            .withField("c", DataTypes.INT)
            .withField("d", DataTypes.TEXT)
            .build();
    UserDefinedType resultType =
        new UserDefinedTypeBuilder("ks", "test_type_2")
            .withField("c", DataTypes.INT)
            .withField("d", DataTypes.TEXT)
            .withField("i", DataTypes.BLOB)
            .build();

    assertThat(CqlPrepareAsyncProcessor.typeMatches(oldType, DataTypes.listOf(resultType)))
        .isTrue();
  }
}
