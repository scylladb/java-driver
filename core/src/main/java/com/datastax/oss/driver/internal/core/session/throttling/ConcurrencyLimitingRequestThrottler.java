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

import com.datastax.oss.driver.api.core.RequestThrottlingException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.internal.core.util.Loggers;
import com.datastax.oss.driver.shaded.guava.common.annotations.VisibleForTesting;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;
import net.jcip.annotations.Immutable;
import net.jcip.annotations.NotThreadSafe;
import net.jcip.annotations.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A request throttler that limits the number of concurrent requests.
 *
 * <p>To activate this throttler, modify the {@code advanced.throttler} section in the driver
 * configuration, for example:
 *
 * <pre>
 * datastax-java-driver {
 *   advanced.throttler {
 *     class = ConcurrencyLimitingRequestThrottler
 *     max-concurrent-requests = 10000
 *     max-queue-size = 10000
 *   }
 * }
 * </pre>
 *
 * See {@code reference.conf} (in the manual or core driver JAR) for more details.
 */
@ThreadSafe
public class ConcurrencyLimitingRequestThrottler implements RequestThrottler {

  private static final Logger LOG =
      LoggerFactory.getLogger(ConcurrencyLimitingRequestThrottler.class);
  // Completion can synchronously admit another request. Trampoline those callbacks to keep queue
  // draining iterative instead of growing the call stack once per failed request.
  private static final ThreadLocal<ReadyCallbackState> READY_CALLBACKS = new ThreadLocal<>();

  private final String logPrefix;
  private final int maxConcurrentRequests;
  private final int maxQueueSize;
  private final AtomicInteger concurrentRequests = new AtomicInteger(0);
  // CLQ is not O(1) for size(), as it forces a full iteration of the queue. So, we track
  // the size of the queue explicitly.
  private final Deque<Throttled> queue = new ConcurrentLinkedDeque<>();
  private final AtomicInteger queueSize = new AtomicInteger(0);
  private volatile boolean closed = false;

  public ConcurrencyLimitingRequestThrottler(DriverContext context) {
    this.logPrefix = context.getSessionName();
    DriverExecutionProfile config = context.getConfig().getDefaultProfile();
    this.maxConcurrentRequests =
        config.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_CONCURRENT_REQUESTS);
    this.maxQueueSize = config.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE);
    LOG.debug(
        "[{}] Initializing with maxConcurrentRequests = {}, maxQueueSize = {}",
        logPrefix,
        maxConcurrentRequests,
        maxQueueSize);
  }

  @Override
  public void register(@NonNull Throttled request) {
    if (closed) {
      LOG.trace("[{}] Rejecting request after shutdown", logPrefix);
      fail(request, "The session is shutting down");
      return;
    }

    // Implementation note: Technically the "concurrent requests" or "queue size"
    // could read transiently over the limit, but the queue itself will never grow
    // beyond the limit since we always check for that condition and revert if
    // over-limit. We do this instead of a CAS-loop to avoid the potential loop.

    // If no backlog exists AND we get capacity, we can execute immediately
    if (queueSize.get() == 0) {
      // Take a claim first, and then check if we are OK to proceed
      int newConcurrent = concurrentRequests.incrementAndGet();
      if (newConcurrent <= maxConcurrentRequests) {
        LOG.trace("[{}] Starting newly registered request", logPrefix);
        invokeReady(request, false);
        return;
      } else {
        // We exceeded the limit, decrement the count and fall through to the queuing logic
        concurrentRequests.decrementAndGet();
      }
    }

    // If we have a backlog, or we failed to claim capacity, try to enqueue
    int newQueueSize = queueSize.incrementAndGet();
    if (newQueueSize <= maxQueueSize) {
      LOG.trace("[{}] Enqueuing request", logPrefix);
      queue.offer(request);

      // A completion that raced with the capacity check above may have drained the queue, or
      // released a permit, before this request became visible. Nobody is left to wake it in that
      // case, so hand the permit over here.
      try {
        drainQueue();
      } catch (Throwable t) {
        // drainQueue() can run another request's callback. If that callback throws an Error the
        // caller of register() will fail this request, so it must not stay queued: a queued
        // request that is never signalled would keep the permit it claims later.
        if (queue.remove(request)) {
          queueSize.decrementAndGet();
        }
        throw t;
      }

      // Double-check that we were still supposed to be enqueued; it is possible
      // that the session was closed while we were enqueuing, it's also possible
      // that it is right now removing the request, so we need to check both
      if (closed) {
        if (queue.remove(request)) {
          queueSize.decrementAndGet();
          LOG.trace("[{}] Rejecting late request after shutdown", logPrefix);
          fail(request, "The session is shutting down");
        }
      }
    } else {
      LOG.trace("[{}] Rejecting request because of full queue", logPrefix);
      queueSize.decrementAndGet();
      try {
        fail(
            request,
            String.format(
                "The session has reached its maximum capacity "
                    + "(concurrent requests: %d, queue size: %d)",
                maxConcurrentRequests, maxQueueSize));
      } finally {
        // Concurrent registrations can transiently claim capacity that they then roll back. That
        // rollback can free a permit for a request that is already queued, so wake it before
        // returning even though this request was rejected. The hand-off must also happen when the
        // rejection callback throws.
        drainQueue();
      }
    }
  }

  @Override
  public void signalSuccess(@NonNull Throttled request) {
    Throttled nextRequest = onRequestDoneAndDequeNext();
    if (nextRequest != null) {
      notifyReady(nextRequest, true);
    }
  }

  @Override
  public void signalError(@NonNull Throttled request, @NonNull Throwable error) {
    signalSuccess(request); // not treated differently
  }

  @Override
  public void signalTimeout(@NonNull Throttled request) {
    Throttled nextRequest = null;
    if (!closed) {
      if (queue.remove(request)) { // The request timed out before it was active
        queueSize.decrementAndGet();
        LOG.trace("[{}] Removing timed out request from the queue", logPrefix);
      } else {
        nextRequest = onRequestDoneAndDequeNext();
      }
    }

    if (nextRequest != null) {
      notifyReady(nextRequest, true);
    }
  }

  @Override
  public void signalCancel(@NonNull Throttled request) {
    Throttled nextRequest = null;
    if (!closed) {
      if (queue.remove(request)) { // The request has been cancelled before it was active
        queueSize.decrementAndGet();
        LOG.trace("[{}] Removing cancelled request from the queue", logPrefix);
      } else {
        nextRequest = onRequestDoneAndDequeNext();
      }
    }

    if (nextRequest != null) {
      notifyReady(nextRequest, true);
    }
  }

  private void notifyReady(Throttled request, boolean wasDelayed) {
    ReadyCallbackState previous = READY_CALLBACKS.get();
    for (ReadyCallbackState state = previous; state != null; state = state.previous) {
      if (state.throttler == this) {
        state.add(request, wasDelayed);
        return;
      }
    }

    ReadyCallbackState state = new ReadyCallbackState(this, previous);
    READY_CALLBACKS.set(state);
    try {
      Error fatalError = null;
      while (true) {
        try {
          invokeReady(request, wasDelayed);
        } catch (Error error) {
          // Finish already-admitted callbacks before propagating fatal failures to the caller.
          if (fatalError == null) {
            fatalError = error;
          } else if (fatalError != error) {
            fatalError.addSuppressed(error);
          }
        }
        ReadyCallback callback = state.poll();
        if (callback == null) {
          break;
        }
        request = callback.request;
        wasDelayed = callback.wasDelayed;
      }
      if (fatalError != null) {
        throw fatalError;
      }
    } finally {
      if (previous == null) {
        READY_CALLBACKS.remove();
      } else {
        READY_CALLBACKS.set(previous);
      }
    }
  }

  private void invokeReady(Throttled request, boolean wasDelayed) {
    try {
      request.onThrottleReady(wasDelayed);
    } catch (Exception t) {
      // A callback can synchronously complete its request and enqueue more ready callbacks before
      // throwing. Keep draining those already-admitted requests, and don't propagate a request's
      // failure through the unrelated request whose completion triggered the drain.
      Loggers.warnWithException(
          LOG, "[{}] Uncaught exception in throttled request callback", logPrefix, t);
    }
  }

  @Nullable
  private Throttled onRequestDoneAndDequeNext() {
    outer:
    while (!closed) {
      Throttled nextRequest = queue.poll();
      if (nextRequest != null) {
        queueSize.decrementAndGet();
        LOG.trace("[{}] Starting dequeued request", logPrefix);
        return nextRequest;
      }
      int afterRelease = concurrentRequests.decrementAndGet();
      // A request may have been enqueued after our poll() but before the decrement, and it
      // observed no free permit because the release had not happened yet. Take the permit back
      // and hand it over instead of leaving the request stranded. Another completion can move the
      // count between the decrement and the CAS, so re-read it and keep trying while capacity is
      // still available.
      while (afterRelease < maxConcurrentRequests && !queue.isEmpty()) {
        if (concurrentRequests.compareAndSet(afterRelease, afterRelease + 1)) {
          continue outer;
        }
        afterRelease = concurrentRequests.get();
      }
      break;
    }

    // no next task was dequeued
    return null;
  }

  /**
   * Starts at most one queued request if a permit is available.
   *
   * <p>Called after a request is enqueued and from the rejection path: a completion that raced with
   * the capacity check in {@link #register(Throttled)} can have drained the queue, or released its
   * permit, before the new request became visible. In that case no active request is left to wake
   * it, and it would wait until the next registration (or forever when the request timeout is
   * disabled).
   */
  private void drainQueue() {
    while (!closed) {
      int current = concurrentRequests.get();
      if (current >= maxConcurrentRequests) {
        return;
      }
      if (!concurrentRequests.compareAndSet(current, current + 1)) {
        continue;
      }
      Throttled nextRequest = queue.poll();
      if (nextRequest == null) {
        // The queue is empty after all; give the permit back so the accounting stays correct.
        int afterRelease = concurrentRequests.decrementAndGet();
        // A request can be enqueued after our poll() but before this release, and it would then
        // have seen no free permit. Re-check before leaving, so the hand-off is not lost.
        if (afterRelease < maxConcurrentRequests && !queue.isEmpty()) {
          continue;
        }
        return;
      }
      queueSize.decrementAndGet();
      LOG.trace("[{}] Starting dequeued request", logPrefix);
      notifyReady(nextRequest, true);
      return;
    }
  }

  @Override
  public void close() {
    closed = true;

    LOG.debug("[{}] Rejecting {} queued requests after shutdown", logPrefix, queueSize.get());
    Throttled request;
    while ((request = queue.poll()) != null) {
      queueSize.decrementAndGet();
      fail(request, "The session is shutting down");
    }
  }

  public int getQueueSize() {
    return queueSize.get();
  }

  @VisibleForTesting
  int getConcurrentRequests() {
    return concurrentRequests.get();
  }

  @VisibleForTesting
  Deque<Throttled> getQueue() {
    return queue;
  }

  private static void fail(Throttled request, String message) {
    request.onThrottleFailure(new RequestThrottlingException(message));
  }

  @Immutable
  private static final class ReadyCallback {
    @NonNull private final Throttled request;
    private final boolean wasDelayed;

    private ReadyCallback(@NonNull Throttled request, boolean wasDelayed) {
      this.request = request;
      this.wasDelayed = wasDelayed;
    }
  }

  @NotThreadSafe
  private static final class ReadyCallbackState {
    @NonNull private final ConcurrencyLimitingRequestThrottler throttler;
    @Nullable private final ReadyCallbackState previous;
    @Nullable private Deque<ReadyCallback> callbacks;

    private ReadyCallbackState(
        @NonNull ConcurrencyLimitingRequestThrottler throttler,
        @Nullable ReadyCallbackState previous) {
      this.throttler = throttler;
      this.previous = previous;
    }

    private void add(@NonNull Throttled request, boolean wasDelayed) {
      if (callbacks == null) {
        callbacks = new ArrayDeque<>();
      }
      callbacks.addLast(new ReadyCallback(request, wasDelayed));
    }

    @Nullable
    private ReadyCallback poll() {
      return callbacks == null ? null : callbacks.pollFirst();
    }
  }
}
