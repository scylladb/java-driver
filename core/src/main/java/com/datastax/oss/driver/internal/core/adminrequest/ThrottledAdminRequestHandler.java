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
package com.datastax.oss.driver.internal.core.adminrequest;

import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.RequestThrottlingException;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metrics.DefaultSessionMetric;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.control.ControlConnection;
import com.datastax.oss.driver.internal.core.metrics.SessionMetricUpdater;
import com.datastax.oss.driver.internal.core.pool.ChannelPool;
import com.datastax.oss.driver.internal.core.session.DefaultSession;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.result.Prepared;
import com.datastax.oss.protocol.internal.response.result.Rows;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.jcip.annotations.ThreadSafe;

@ThreadSafe
public class ThrottledAdminRequestHandler<ResultT> extends AdminRequestHandler<ResultT>
    implements Throttled {

  /**
   * @param shouldPreAcquireId whether to call {@link DriverChannel#preAcquireId()} before sending
   *     the request. This <b>must be false</b> if you obtained the connection from a pool ({@link
   *     ChannelPool#next()}, or {@link DefaultSession#getChannel(Node, String)}). It <b>must be
   *     true</b> if you are using a standalone channel (e.g. in {@link ControlConnection} or one of
   *     its auxiliary components).
   */
  public static ThrottledAdminRequestHandler<AdminResult> query(
      DriverChannel channel,
      boolean shouldPreAcquireId,
      Message message,
      Map<String, ByteBuffer> customPayload,
      Duration timeout,
      RequestThrottler throttler,
      SessionMetricUpdater metricUpdater,
      String logPrefix,
      String debugString) {
    return new ThrottledAdminRequestHandler<>(
        channel,
        shouldPreAcquireId,
        message,
        customPayload,
        timeout,
        throttler,
        metricUpdater,
        logPrefix,
        debugString,
        Rows.class);
  }

  /**
   * @param shouldPreAcquireId whether to call {@link DriverChannel#preAcquireId()} before sending
   *     the request. See {@link #query(DriverChannel, boolean, Message, Map, Duration,
   *     RequestThrottler, SessionMetricUpdater, String, String)} for more explanations.
   */
  public static ThrottledAdminRequestHandler<ByteBuffer> prepare(
      DriverChannel channel,
      boolean shouldPreAcquireId,
      Message message,
      Map<String, ByteBuffer> customPayload,
      Duration timeout,
      RequestThrottler throttler,
      SessionMetricUpdater metricUpdater,
      String logPrefix) {
    return new ThrottledAdminRequestHandler<>(
        channel,
        shouldPreAcquireId,
        message,
        customPayload,
        timeout,
        throttler,
        metricUpdater,
        logPrefix,
        message.toString(),
        Prepared.class);
  }

  private final long startTimeNanos;
  private final RequestThrottler throttler;
  private final SessionMetricUpdater metricUpdater;
  private volatile boolean admitted;
  private final AtomicBoolean throttlerReleased = new AtomicBoolean();
  private final AtomicBoolean holdsExternalReservation;
  private final boolean callerReservation;

  protected ThrottledAdminRequestHandler(
      DriverChannel channel,
      boolean shouldPreAcquireId,
      Message message,
      Map<String, ByteBuffer> customPayload,
      Duration timeout,
      RequestThrottler throttler,
      SessionMetricUpdater metricUpdater,
      String logPrefix,
      String debugString,
      Class<? extends Result> expectedResponseType) {
    super(
        channel,
        shouldPreAcquireId,
        message,
        customPayload,
        timeout,
        logPrefix,
        debugString,
        expectedResponseType);
    this.startTimeNanos = System.nanoTime();
    this.throttler = throttler;
    this.metricUpdater = metricUpdater;
    this.callerReservation = !shouldPreAcquireId;
    this.holdsExternalReservation = new AtomicBoolean(!shouldPreAcquireId);
  }

  @Override
  public CompletionStage<ResultT> start() {
    // Don't write request yet, wait for green light from throttler
    try {
      throttler.register(this);
    } catch (Throwable t) {
      cancelExternalReservation();
      if (admitted) {
        try {
          setFinalError(t);
        } finally {
          cancelSubmittedRequest();
        }
      } else {
        // Registration failed before admission, so there is no throttler permit to release.
        super.setFinalError(t);
        // Another thread may have dequeued and admitted this request while register() was
        // throwing; the admission then transferred a permit to this request after all.
        if (admitted) {
          releaseThrottlerAfterCompletion();
        }
      }
      throw t;
    }
    return result;
  }

  @Override
  public void onThrottleReady(boolean wasDelayed) {
    admitted = true;
    if (result.isDone()) {
      // The request already completed (e.g. register() failed on another thread while this
      // admission was being handed over). Admission still transferred a permit, so return it
      // instead of sending a request whose result is already set.
      releaseThrottlerAfterCompletion();
      return;
    }
    try {
      if (wasDelayed) {
        metricUpdater.updateTimer(
            DefaultSessionMetric.THROTTLING_DELAY,
            null,
            System.nanoTime() - startTimeNanos,
            TimeUnit.NANOSECONDS);
      }
      if (callerReservation && !holdsExternalReservation.compareAndSet(true, false)) {
        // The caller-owned reservation was already returned (e.g. the registration-failure path
        // on another thread cancelled it). Writing now would reuse a cancelled stream id and
        // corrupt the channel's available-id accounting; the request was still admitted, so
        // release its permit once the result completes.
        releaseThrottlerAfterCompletion();
        return;
      }
      super.start();
    } catch (Throwable t) {
      cancelExternalReservation();
      try {
        setFinalError(t);
      } finally {
        cancelSubmittedRequest();
      }
      if (t instanceof java.lang.Error) {
        throw (java.lang.Error) t;
      }
    }
  }

  @Override
  public void onThrottleFailure(@NonNull RequestThrottlingException error) {
    cancelExternalReservation();
    metricUpdater.incrementCounter(DefaultSessionMetric.THROTTLING_ERRORS, null);
    setFinalError(error);
  }

  /**
   * Releases the permit of a request whose admission arrives after the result already completed
   * (e.g. registration failed on another thread while the admission was being handed over).
   */
  private void releaseThrottlerAfterCompletion() {
    result.whenComplete((ignored, error) -> releaseThrottler(error));
  }

  private void cancelExternalReservation() {
    if (holdsExternalReservation.compareAndSet(true, false)) {
      cancelCallerOwnedPreAcquireId();
    }
  }

  @Override
  protected boolean setFinalResult(ResultT result) {
    boolean wasSet = super.setFinalResult(result);
    if (wasSet) {
      releaseThrottler(null);
    }
    return wasSet;
  }

  @Override
  protected boolean setFinalError(Throwable error) {
    boolean wasSet = super.setFinalError(error);
    if (wasSet) {
      releaseThrottler(error);
    }
    return wasSet;
  }

  /**
   * Returns this request's permit at most once, whichever completion path wins. Every release
   * (normal completion, timeout, error, and the admission-after-completion hand-off) goes through
   * here, so a normal completion racing with the registration-failure path cannot release twice.
   */
  private void releaseThrottler(Throwable error) {
    if (error instanceof DriverTimeoutException) {
      if (throttlerReleased.compareAndSet(false, true)) {
        throttler.signalTimeout(this);
      }
      return;
    }
    if (!admitted) {
      // No permit has been handed over yet; the admission path releases after completion.
      return;
    }
    if (!throttlerReleased.compareAndSet(false, true)) {
      return;
    }
    if (error == null) {
      throttler.signalSuccess(this);
      return;
    }
    try {
      throttler.signalError(this, error);
    } catch (Throwable cleanupFailure) {
      if (error instanceof java.lang.Error) {
        if (cleanupFailure != error) {
          error.addSuppressed(cleanupFailure);
        }
        throw (java.lang.Error) error;
      }
      throw cleanupFailure;
    }
  }
}
