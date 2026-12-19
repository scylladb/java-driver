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
package com.datastax.oss.driver.internal.core.session.throttling;

import static com.datastax.oss.driver.Assertions.assertThat;
import static com.datastax.oss.driver.Assertions.assertThatStage;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.RequestThrottlingException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.shaded.guava.common.collect.Lists;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class ConcurrencyLimitingRequestThrottlerTest {

  @Mock private DriverContext context;
  @Mock private DriverConfig config;
  @Mock private DriverExecutionProfile defaultProfile;

  private ConcurrencyLimitingRequestThrottler throttler;

  @Before
  public void setup() {
    when(context.getConfig()).thenReturn(config);
    when(config.getDefaultProfile()).thenReturn(defaultProfile);

    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(5);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
        .thenReturn(10);

    throttler = new ConcurrencyLimitingRequestThrottler(context);
  }

  @Test
  public void should_contain_callback_failures_and_finish_draining() {
    // Given
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);
    MockThrottled active = new MockThrottled();
    throttler.register(active);

    RuntimeException failure = new RuntimeException("mock failure");
    AtomicInteger startedCount = new AtomicInteger();
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            startedCount.incrementAndGet();
            throttler.signalError(this, failure);
            throw failure;
          }

          @Override
          public void onThrottleFailure(@NonNull RequestThrottlingException error) {
            throw new AssertionError("Request should not be rejected", error);
          }
        });
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            startedCount.incrementAndGet();
            throttler.signalError(this, failure);
            throw failure;
          }

          @Override
          public void onThrottleFailure(@NonNull RequestThrottlingException error) {
            throw new AssertionError("Request should not be rejected", error);
          }
        });
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            startedCount.incrementAndGet();
            throttler.signalSuccess(this);
          }

          @Override
          public void onThrottleFailure(@NonNull RequestThrottlingException error) {
            throw new AssertionError("Request should not be rejected", error);
          }
        });

    // When
    throttler.signalSuccess(active);

    // Then
    assertThat(startedCount).hasValue(3);
    assertThat(throttler.getConcurrentRequests()).isZero();
    assertThat(throttler.getQueue()).isEmpty();
  }

  @Test
  public void should_start_immediately_when_under_capacity() {
    // Given
    MockThrottled request = new MockThrottled();

    // When
    throttler.register(request);

    // Then
    assertThatStage(request.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());
    assertThat(throttler.getConcurrentRequests()).isEqualTo(1);
    assertThat(throttler.getQueue()).isEmpty();
  }

  @Test
  public void should_allow_new_request_when_active_one_succeeds() {
    should_allow_new_request_when_active_one_completes(throttler::signalSuccess);
  }

  @Test
  public void should_allow_new_request_when_active_one_fails() {
    should_allow_new_request_when_active_one_completes(
        request -> throttler.signalError(request, new RuntimeException("mock error")));
  }

  @Test
  public void should_allow_new_request_when_active_one_times_out() {
    should_allow_new_request_when_active_one_completes(throttler::signalTimeout);
  }

  @Test
  public void should_allow_new_request_when_active_one_canceled() {
    should_allow_new_request_when_active_one_completes(throttler::signalCancel);
  }

  private void should_allow_new_request_when_active_one_completes(
      Consumer<Throttled> completeCallback) {
    // Given
    MockThrottled first = new MockThrottled();
    throttler.register(first);
    assertThatStage(first.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());
    for (int i = 0; i < 4; i++) { // fill to capacity
      throttler.register(new MockThrottled());
    }
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).isEmpty();

    // When
    completeCallback.accept(first);
    assertThat(throttler.getConcurrentRequests()).isEqualTo(4);
    assertThat(throttler.getQueue()).isEmpty();
    MockThrottled incoming = new MockThrottled();
    throttler.register(incoming);

    // Then
    assertThatStage(incoming.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).isEmpty();
  }

  @Test
  public void should_enqueue_when_over_capacity() {
    // Given
    for (int i = 0; i < 5; i++) {
      throttler.register(new MockThrottled());
    }
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).isEmpty();

    // When
    MockThrottled incoming = new MockThrottled();
    throttler.register(incoming);

    // Then
    assertThatStage(incoming.ended).isNotDone();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).containsExactly(incoming);
  }

  @Test
  public void should_dequeue_when_active_succeeds() {
    should_dequeue_when_active_completes(throttler::signalSuccess);
  }

  @Test
  public void should_dequeue_when_active_fails() {
    should_dequeue_when_active_completes(
        request -> throttler.signalError(request, new RuntimeException("mock error")));
  }

  @Test
  public void should_dequeue_when_active_times_out() {
    should_dequeue_when_active_completes(throttler::signalTimeout);
  }

  @Test
  public void should_dequeue_synchronous_failures_without_recursion() {
    MockThrottled active = new MockThrottled();
    throttler.register(active);
    for (int i = 0; i < 4; i++) {
      throttler.register(new MockThrottled());
    }

    AtomicInteger depth = new AtomicInteger();
    AtomicInteger maximumDepth = new AtomicInteger();
    AtomicInteger completed = new AtomicInteger();
    for (int i = 0; i < 10; i++) {
      throttler.register(
          new Throttled() {
            @Override
            public void onThrottleReady(boolean wasDelayed) {
              int currentDepth = depth.incrementAndGet();
              maximumDepth.accumulateAndGet(currentDepth, Math::max);
              try {
                completed.incrementAndGet();
                throttler.signalError(this, new RuntimeException("mock failure"));
              } finally {
                depth.decrementAndGet();
              }
            }

            @Override
            public void onThrottleFailure(RequestThrottlingException error) {}
          });
    }

    throttler.signalSuccess(active);

    assertThat(completed).hasValue(10);
    assertThat(maximumDepth).hasValue(1);
    assertThat(throttler.getQueue()).isEmpty();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(4);
  }

  @Test
  public void should_find_reentrant_callback_below_another_throttler() {
    ConcurrencyLimitingRequestThrottler other = new ConcurrencyLimitingRequestThrottler(context);
    AtomicInteger depth = new AtomicInteger();
    AtomicInteger maximumDepth = new AtomicInteger();
    AtomicInteger completed = new AtomicInteger();

    Throttled nestedOnFirst =
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            int currentDepth = depth.incrementAndGet();
            maximumDepth.accumulateAndGet(currentDepth, Math::max);
            completed.incrementAndGet();
            depth.decrementAndGet();
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        };
    Throttled onOther =
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            int currentDepth = depth.incrementAndGet();
            maximumDepth.accumulateAndGet(currentDepth, Math::max);
            try {
              completed.incrementAndGet();
              throttler.signalSuccess(this);
            } finally {
              depth.decrementAndGet();
            }
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        };
    Throttled onFirst =
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            int currentDepth = depth.incrementAndGet();
            maximumDepth.accumulateAndGet(currentDepth, Math::max);
            try {
              completed.incrementAndGet();
              other.signalSuccess(this);
            } finally {
              depth.decrementAndGet();
            }
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        };

    MockThrottled active = new MockThrottled();
    throttler.register(active);
    MockThrottled otherActive = new MockThrottled();
    other.register(otherActive);
    for (int i = 0; i < 4; i++) {
      throttler.register(new MockThrottled());
      other.register(new MockThrottled());
    }
    throttler.register(onFirst);
    throttler.register(nestedOnFirst);
    other.register(onOther);
    throttler.signalSuccess(active);

    assertThat(completed).hasValue(3);
    assertThat(maximumDepth).hasValue(2);
  }

  @Test
  public void should_keep_draining_ready_callbacks_after_one_throws() {
    should_keep_draining_ready_callbacks_after_one_throws(new RuntimeException("mock failure"));
  }

  @Test
  public void should_propagate_fatal_error_after_draining_ready_callbacks() {
    should_keep_draining_ready_callbacks_after_one_throws(new AssertionError("mock fatal error"));
  }

  private void should_keep_draining_ready_callbacks_after_one_throws(Throwable failure) {
    MockThrottled active = new MockThrottled();
    throttler.register(active);
    for (int i = 0; i < 4; i++) {
      throttler.register(new MockThrottled());
    }

    AtomicInteger completed = new AtomicInteger();
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            throttler.signalError(this, failure);
            if (failure instanceof Error) {
              throw (Error) failure;
            }
            throw (RuntimeException) failure;
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        });
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            completed.incrementAndGet();
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        });

    if (failure instanceof Error) {
      assertThatThrownBy(() -> throttler.signalSuccess(active)).isSameAs(failure);
    } else {
      throttler.signalSuccess(active);
    }

    assertThat(completed).hasValue(1);
    assertThat(throttler.getQueue()).isEmpty();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
  }

  @Test
  public void should_start_reentrant_registration_before_register_returns() {
    MockThrottled active = new MockThrottled();
    throttler.register(active);
    for (int i = 0; i < 4; i++) {
      throttler.register(new MockThrottled());
    }
    AtomicInteger completed = new AtomicInteger();
    throttler.register(
        new Throttled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            // Free capacity while this dequeue callback is still being drained.
            throttler.signalSuccess(this);
            MockThrottled nested = new MockThrottled();
            throttler.register(nested);
            assertThatStage(nested.ended).isSuccess(delayed -> assertThat(delayed).isFalse());
            completed.incrementAndGet();
          }

          @Override
          public void onThrottleFailure(RequestThrottlingException error) {}
        });
    throttler.signalSuccess(active);
    assertThat(completed).hasValue(1);
  }

  private void should_dequeue_when_active_completes(Consumer<Throttled> completeCallback) {
    // Given
    MockThrottled first = new MockThrottled();
    throttler.register(first);
    assertThatStage(first.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());
    for (int i = 0; i < 4; i++) {
      throttler.register(new MockThrottled());
    }

    MockThrottled incoming = new MockThrottled();
    throttler.register(incoming);
    assertThatStage(incoming.ended).isNotDone();

    // When
    completeCallback.accept(first);

    // Then
    assertThatStage(incoming.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isTrue());
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).isEmpty();
  }

  @Test
  public void should_reject_when_queue_is_full() {
    // Given
    for (int i = 0; i < 15; i++) {
      throttler.register(new MockThrottled());
    }
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).hasSize(10);

    // When
    MockThrottled incoming = new MockThrottled();
    throttler.register(incoming);

    // Then
    assertThatStage(incoming.ended)
        .isFailed(error -> assertThat(error).isInstanceOf(RequestThrottlingException.class));
  }

  @Test
  public void should_remove_timed_out_request_from_queue() {
    // Given
    for (int i = 0; i < 5; i++) {
      throttler.register(new MockThrottled());
    }
    MockThrottled queued1 = new MockThrottled();
    throttler.register(queued1);
    MockThrottled queued2 = new MockThrottled();
    throttler.register(queued2);

    // When
    throttler.signalTimeout(queued1);

    // Then
    assertThatStage(queued2.ended).isNotDone();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(5);
    assertThat(throttler.getQueue()).hasSize(1);
  }

  @Test
  public void should_reject_enqueued_when_closing() {
    // Given
    for (int i = 0; i < 5; i++) {
      throttler.register(new MockThrottled());
    }
    List<MockThrottled> enqueued = Lists.newArrayList();
    for (int i = 0; i < 10; i++) {
      MockThrottled request = new MockThrottled();
      throttler.register(request);
      assertThatStage(request.ended).isNotDone();
      enqueued.add(request);
    }

    // When
    throttler.close();

    // Then
    for (MockThrottled request : enqueued) {
      assertThatStage(request.ended)
          .isFailed(error -> assertThat(error).isInstanceOf(RequestThrottlingException.class));
    }

    // When
    MockThrottled request = new MockThrottled();
    throttler.register(request);

    // Then
    assertThatStage(request.ended)
        .isFailed(error -> assertThat(error).isInstanceOf(RequestThrottlingException.class));
  }

  @Test
  public void should_run_throttle_callbacks_concurrently() throws InterruptedException {
    // Given

    // a task is enqueued, which when in onThrottleReady, will stall latch countDown()ed
    // register() should automatically start onThrottleReady on same thread

    // start a parallel thread
    CountDownLatch firstRelease = new CountDownLatch(1);
    MockThrottled first = new MockThrottled(firstRelease);
    Runnable r =
        () -> {
          throttler.register(first);
          first.ended.toCompletableFuture().thenRun(() -> throttler.signalSuccess(first));
        };
    Thread t = new Thread(r);
    t.start();

    // wait for the registration threads to reach await state
    assertThatStage(first.started).isSuccess();
    assertThatStage(first.ended).isNotDone();

    // When
    // we concurrently submit a second shorter task
    MockThrottled second = new MockThrottled();
    // (on a second thread, so that we can join and force a timeout in case
    // registration is delayed)
    Thread t2 = new Thread(() -> throttler.register(second));
    t2.start();
    t2.join(1_000);

    // Then
    // registration will trigger callback, should complete ~immediately
    assertThatStage(second.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());
    // first should still be unfinished
    assertThatStage(first.started).isDone();
    assertThatStage(first.ended).isNotDone();
    // now finish, and verify
    firstRelease.countDown();
    assertThatStage(first.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isFalse());

    t.join(1_000);
  }

  @Test
  public void should_enqueue_tasks_quickly_when_callbacks_blocked() throws InterruptedException {
    // Given

    // Multiple tasks are registered, up to the limit, and proceed into their
    // callback

    // start five parallel threads
    final int THREADS = 5;
    Thread[] threads = new Thread[THREADS];
    CountDownLatch[] latches = new CountDownLatch[THREADS];
    MockThrottled[] throttled = new MockThrottled[THREADS];
    for (int i = 0; i < threads.length; i++) {
      latches[i] = new CountDownLatch(1);
      final MockThrottled itThrottled = new MockThrottled(latches[i]);
      throttled[i] = itThrottled;
      threads[i] =
          new Thread(
              () -> {
                throttler.register(itThrottled);
                itThrottled
                    .ended
                    .toCompletableFuture()
                    .thenRun(() -> throttler.signalSuccess(itThrottled));
              });
      threads[i].start();
    }

    // wait for the registration threads to be launched
    // they are all waiting now
    for (int i = 0; i < throttled.length; i++) {
      assertThatStage(throttled[i].started).isSuccess();
      assertThatStage(throttled[i].ended).isNotDone();
    }

    // When
    // we concurrently submit another task
    MockThrottled last = new MockThrottled();
    throttler.register(last);

    // Then
    // registration will enqueue the callback, and it should not
    // take any time to proceed (ie: we should not be blocked)
    // and there should be an element in the queue
    assertThatStage(last.started).isNotDone();
    assertThatStage(last.ended).isNotDone();
    assertThat(throttler.getQueue()).containsExactly(last);

    // we still have not released, so old throttled threads should be waiting
    for (int i = 0; i < throttled.length; i++) {
      assertThatStage(throttled[i].started).isDone();
      assertThatStage(throttled[i].ended).isNotDone();
    }

    // now let us release ..
    for (int i = 0; i < latches.length; i++) {
      latches[i].countDown();
    }

    // .. and check everything finished up OK
    for (int i = 0; i < latches.length; i++) {
      assertThatStage(throttled[i].started).isSuccess();
      assertThatStage(throttled[i].ended).isSuccess();
    }

    // for good measure, we will also wait for the enqueued to complete
    assertThatStage(last.started).isSuccess();
    assertThatStage(last.ended).isSuccess();

    for (int i = 0; i < threads.length; i++) {
      threads[i].join(1_000);
    }
  }

  @Test
  public void should_not_strand_requests_when_completion_races_enqueue() throws Exception {
    // A completion can drain the queue (or release its permit) between the capacity check in
    // register() and the offer. Without a hand-off from the registering side the queued request
    // is stranded with no request in flight to wake it.
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
        .thenReturn(1_000);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);

    int threads = 4;
    int perThread = 50;
    CountDownLatch started = new CountDownLatch(threads * perThread);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int t = 0; t < threads; t++) {
        pool.execute(
            () -> {
              for (int i = 0; i < perThread; i++) {
                throttler.register(
                    new Throttled() {
                      @Override
                      public void onThrottleReady(boolean wasDelayed) {
                        started.countDown();
                        throttler.signalSuccess(this);
                      }

                      @Override
                      public void onThrottleFailure(@NonNull RequestThrottlingException error) {
                        // not expected
                      }
                    });
              }
            });
      }
      assertThat(started.await(10, TimeUnit.SECONDS))
          .as(
              "every registered request should eventually start, but %d were stranded in the queue",
              started.getCount())
          .isTrue();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void should_reclaim_permit_when_completion_polls_before_concurrent_enqueue()
      throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE))
        .thenReturn(10);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);
    BlockingPollDeque queue = new BlockingPollDeque();
    Field queueField = ConcurrencyLimitingRequestThrottler.class.getDeclaredField("queue");
    queueField.setAccessible(true);
    queueField.set(throttler, queue);

    MockThrottled active = new MockThrottled();
    throttler.register(active);
    MockThrottled queued = new MockThrottled();

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      java.util.concurrent.Future<?> completion =
          pool.submit(() -> throttler.signalSuccess(active));
      assertThat(queue.awaitPollStarted()).isTrue();

      // The completion has polled an empty queue but has not released its permit yet. The new
      // registration sees no capacity and queues; after releasing, the completion must re-check
      // the queue and reclaim the permit instead of leaving the request stranded.
      throttler.register(queued);
      assertThat(throttler.getQueue()).containsExactly(queued);
      assertThat(throttler.getConcurrentRequests()).isEqualTo(1);

      queue.releasePoll();
      completion.get(10, TimeUnit.SECONDS);
    } finally {
      queue.releasePoll();
      pool.shutdownNow();
    }

    assertThatStage(queued.started).isSuccess();
    assertThatStage(queued.ended).isSuccess(wasDelayed -> assertThat(wasDelayed).isTrue());
    assertThat(throttler.getConcurrentRequests()).isEqualTo(1);
    assertThat(throttler.getQueue()).isEmpty();
    assertThat(throttler.getQueueSize()).isZero();
  }

  @Test
  public void should_drain_queue_when_rejection_callback_throws() throws Exception {
    // Given
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE)).thenReturn(1);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);
    MockThrottled active = new MockThrottled();
    throttler.register(active);
    MockThrottled queued = new MockThrottled();
    throttler.register(queued);
    assertThat(throttler.getQueue()).containsExactly(queued);

    // Simulate the rollback race: a concurrent registration released the only permit after the
    // queued request had entered the queue, so the queue is full but no request is active.
    Field concurrentRequests =
        ConcurrencyLimitingRequestThrottler.class.getDeclaredField("concurrentRequests");
    concurrentRequests.setAccessible(true);
    ((AtomicInteger) concurrentRequests.get(throttler)).set(0);

    RuntimeException failure = new RuntimeException("onThrottleFailure failed");

    // When
    assertThatThrownBy(
            () ->
                throttler.register(
                    new Throttled() {
                      @Override
                      public void onThrottleReady(boolean wasDelayed) {}

                      @Override
                      public void onThrottleFailure(@NonNull RequestThrottlingException error) {
                        throw failure;
                      }
                    }))
        .isSameAs(failure);

    // Then
    assertThatStage(queued.started).isSuccess();
    assertThat(throttler.getQueue()).isEmpty();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(1);
  }

  @Test
  public void should_remove_enqueued_request_when_drain_throws() throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE)).thenReturn(2);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);
    MockThrottled active = new MockThrottled();
    throttler.register(active);

    Error fatal = new AssertionError("mock fatal error");
    MockThrottled queued =
        new MockThrottled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            throw fatal;
          }
        };
    throttler.register(queued);
    assertThat(throttler.getQueue()).containsExactly(queued);

    // Simulate a completion releasing the only permit while the request stays queued, so the
    // next registration drains the queue and runs the queued request's failing callback.
    Field concurrentRequests =
        ConcurrencyLimitingRequestThrottler.class.getDeclaredField("concurrentRequests");
    concurrentRequests.setAccessible(true);
    ((AtomicInteger) concurrentRequests.get(throttler)).set(0);

    MockThrottled incoming = new MockThrottled();
    assertThatThrownBy(() -> throttler.register(incoming)).isSameAs(fatal);

    // The newly enqueued request is removed instead of staying behind with a claimed permit.
    assertThat(throttler.getQueue()).isEmpty();
    // The queued request was admitted (its permit was claimed by drainQueue) before its callback
    // threw, so that one permit stays with it; the incoming request was never admitted.
    assertThat(throttler.getConcurrentRequests()).isEqualTo(1);
    assertThat(throttler.getQueueSize()).isZero();
  }

  @Test
  public void should_rethrow_drain_error_when_request_already_dequeued() throws Exception {
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS))
        .thenReturn(1);
    when(defaultProfile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE)).thenReturn(2);
    ConcurrencyLimitingRequestThrottler throttler =
        new ConcurrencyLimitingRequestThrottler(context);

    Error fatal = new AssertionError("mock fatal error");
    MockThrottled incoming =
        new MockThrottled() {
          @Override
          public void onThrottleReady(boolean wasDelayed) {
            throw fatal;
          }
        };

    // Make register() take the enqueue path with capacity available: a concurrent registration
    // may have incremented queueSize before its offer, leaving it non-zero on an empty queue.
    Field concurrentField =
        ConcurrencyLimitingRequestThrottler.class.getDeclaredField("concurrentRequests");
    concurrentField.setAccessible(true);
    ((AtomicInteger) concurrentField.get(throttler)).set(0);
    Field sizeField = ConcurrencyLimitingRequestThrottler.class.getDeclaredField("queueSize");
    sizeField.setAccessible(true);
    ((AtomicInteger) sizeField.get(throttler)).set(1);

    assertThatThrownBy(() -> throttler.register(incoming)).isSameAs(fatal);

    // drainQueue polled the request before its callback threw, so remove() returned false and
    // the permit it claimed stays with that request.
    assertThat(throttler.getQueue()).isEmpty();
    assertThat(throttler.getConcurrentRequests()).isEqualTo(1);
    assertThat(throttler.getQueueSize()).isEqualTo(1);
  }

  private static final class BlockingPollDeque extends ConcurrentLinkedDeque<Throttled> {
    private final CountDownLatch pollStarted = new CountDownLatch(1);
    private final CountDownLatch allowPoll = new CountDownLatch(1);
    private final AtomicBoolean blockFirstPoll = new AtomicBoolean(true);

    @Override
    public Throttled poll() {
      Throttled result = super.poll();
      if (blockFirstPoll.compareAndSet(true, false)) {
        pollStarted.countDown();
        try {
          assertThat(allowPoll.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
      }
      return result;
    }

    boolean awaitPollStarted() throws InterruptedException {
      return pollStarted.await(10, TimeUnit.SECONDS);
    }

    void releasePoll() {
      allowPoll.countDown();
    }
  }
}
