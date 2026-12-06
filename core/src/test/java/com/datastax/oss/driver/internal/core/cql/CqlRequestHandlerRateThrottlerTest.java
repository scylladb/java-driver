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
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.internal.core.session.throttling.RateLimitingRequestThrottler;
import com.datastax.oss.driver.internal.core.session.throttling.RateThrottlerTestFixtures;
import com.datastax.oss.driver.internal.core.session.throttling.RateThrottlerTestFixtures.RecordingRateThrottler;
import com.datastax.oss.driver.internal.core.util.concurrent.CapturingTimer.CapturedTimeout;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import java.time.Duration;
import org.junit.Test;

public class CqlRequestHandlerRateThrottlerTest extends CqlRequestHandlerTestBase {

  @Test
  public void should_preserve_backlog_when_active_request_is_cancelled() throws Exception {
    checkActiveTermination(false, false);
  }

  @Test
  public void should_preserve_backlog_when_active_request_times_out() throws Exception {
    checkActiveTermination(true, false);
  }

  @Test
  public void should_notify_rate_throttler_subclass_when_active_request_is_cancelled()
      throws Exception {
    checkActiveTermination(false, true);
  }

  @Test
  public void should_notify_rate_throttler_subclass_when_active_request_times_out()
      throws Exception {
    checkActiveTermination(true, true);
  }

  private void checkActiveTermination(boolean timeout, boolean subclass) throws Exception {
    RequestHandlerTestHarness.Builder builder = RequestHandlerTestHarness.builder();
    builder.customBehavior(node1).setWriteSuccess();
    try (RequestHandlerTestHarness harness = builder.build()) {
      configureRateThrottler(harness);
      RateLimitingRequestThrottler throttler =
          subclass
              ? new RecordingRateThrottler(harness.getContext())
              : spy(RateThrottlerTestFixtures.newThrottler(harness.getContext()));
      if (!subclass) {
        assertThat(throttler.getClass()).isEqualTo(RateLimitingRequestThrottler.class);
      }
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      CqlRequestHandler handler =
          new CqlRequestHandler(
              UNDEFINED_IDEMPOTENCE_STATEMENT, harness.getSession(), harness.getContext(), "test");
      assertThatStage(handler.handle()).isNotDone();
      Throttled queued = mock(Throttled.class);
      throttler.register(queued);
      assertThat(throttler.getQueueSize()).isEqualTo(1);
      terminate(handler, harness, timeout);
      assertThat(throttler.getQueueSize()).isEqualTo(1);
      verify(queued, never()).onThrottleReady(anyBoolean());
      // A delayed admission callback after completion must not release the same request again.
      handler.onThrottleReady(true);
      if (subclass) {
        RecordingRateThrottler recording = (RecordingRateThrottler) throttler;
        assertThat(recording.getCancellations()).isEqualTo(timeout ? 0 : 1);
        assertThat(recording.getTimeouts()).isEqualTo(timeout ? 1 : 0);
      } else {
        verify(throttler, never()).signalCancel(handler);
        verify(throttler, never()).signalTimeout(handler);
      }
    }
  }

  @Test
  public void should_remove_queued_request_when_cancelled() throws Exception {
    checkQueuedTermination(false);
  }

  @Test
  public void should_remove_queued_request_when_timed_out() throws Exception {
    checkQueuedTermination(true);
  }

  private void checkQueuedTermination(boolean timeout) throws Exception {
    try (RequestHandlerTestHarness harness = RequestHandlerTestHarness.builder().build()) {
      configureRateThrottler(harness);
      RateLimitingRequestThrottler throttler =
          RateThrottlerTestFixtures.newThrottler(harness.getContext());
      when(harness.getContext().getRequestThrottler()).thenReturn(throttler);
      throttler.register(mock(Throttled.class));
      CqlRequestHandler handler =
          new CqlRequestHandler(
              UNDEFINED_IDEMPOTENCE_STATEMENT, harness.getSession(), harness.getContext(), "test");
      assertThat(throttler.getQueueSize()).isEqualTo(1);
      terminate(handler, harness, timeout);
      assertThat(throttler.getQueueSize()).isZero();
    }
  }

  private void terminate(
      CqlRequestHandler handler, RequestHandlerTestHarness harness, boolean timeout)
      throws Exception {
    CapturedTimeout scheduled = harness.nextScheduledTimeout();
    if (timeout) {
      scheduled.task().run(scheduled);
      assertThatStage(handler.handle())
          .isFailed(error -> assertThat(error).isInstanceOf(DriverTimeoutException.class));
    } else {
      handler.result.cancel(false);
      assertThat(handler.result.isCancelled()).isTrue();
    }
    assertThat(scheduled.isCancelled()).isTrue();
  }

  private void configureRateThrottler(RequestHandlerTestHarness harness) {
    DriverExecutionProfile profile = harness.getContext().getConfig().getDefaultProfile();
    when(profile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_REQUESTS_PER_SECOND))
        .thenReturn(1);
    when(profile.getInt(DefaultDriverOption.REQUEST_THROTTLER_MAX_QUEUE_SIZE)).thenReturn(100);
    when(profile.getDuration(DefaultDriverOption.REQUEST_THROTTLER_DRAIN_INTERVAL))
        .thenReturn(Duration.ofDays(1));
    EventLoopGroup group = mock(EventLoopGroup.class);
    when(group.next()).thenReturn(mock(EventLoop.class));
    when(harness.getContext().getNettyOptions().adminEventExecutorGroup()).thenReturn(group);
  }
}
