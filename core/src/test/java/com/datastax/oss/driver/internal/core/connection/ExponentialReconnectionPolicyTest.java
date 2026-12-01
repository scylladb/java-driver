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
package com.datastax.oss.driver.internal.core.connection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.connection.ReconnectionPolicy;
import com.datastax.oss.driver.api.core.context.DriverContext;
import java.math.BigInteger;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class ExponentialReconnectionPolicyTest {

  @Mock private DriverContext driverContext;
  @Mock private DriverConfig driverConfig;
  @Mock private DriverExecutionProfile profile;
  private final long baseDelay = 1000L;
  private final long maxDelay = 60000L;

  @Before
  public void setup() {
    MockitoAnnotations.initMocks(this);
    when(driverConfig.getDefaultProfile()).thenReturn(profile);
    when(driverContext.getConfig()).thenReturn(driverConfig);
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY))
        .thenReturn(Duration.of(baseDelay, ChronoUnit.MILLIS));
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY))
        .thenReturn(Duration.of(maxDelay, ChronoUnit.MILLIS));
  }

  @Test
  public void should_generate_exponential_delay_with_jitter() throws Exception {
    ExponentialReconnectionPolicy policy = new ExponentialReconnectionPolicy(driverContext);
    ReconnectionPolicy.ReconnectionSchedule schedule = policy.newControlConnectionSchedule(false);
    // generate a number of delays and make sure they are all within the base/max values range
    // limit the loop to 53 as the bit shift and min/max calculations will cause long overflows
    // past that
    for (int i = 0; i < 54; ++i) {
      // compute the min and max delays based on attempt count (i) and prevent long overflows
      long exponentialDelay = Math.min(baseDelay * (1L << i), maxDelay);
      // min will be 85% of the pure exponential delay (with a floor of baseDelay)
      long minJitterDelay = Math.max(baseDelay, (exponentialDelay * 85) / 100);
      // max will be 115% of the pure exponential delay (with a ceiling of maxDelay)
      long maxJitterDelay = Math.min(maxDelay, (exponentialDelay * 115) / 100);
      long delay = schedule.nextDelay().toMillis();
      assertThat(delay).isBetween(minJitterDelay, maxJitterDelay);
    }
  }

  @Test
  public void should_saturate_without_overflow_for_power_of_two_base_delays() {
    assertScheduleBounds(1024, 60000);
  }

  @Test
  public void should_saturate_without_overflow_for_one_millisecond_base_delay() {
    assertScheduleBounds(1, 60000);
  }

  @Test
  public void should_preserve_non_power_of_two_schedules() {
    for (long baseDelayMs : new long[] {3, 1000}) {
      assertScheduleBounds(baseDelayMs, 60000);
    }
  }

  @Test
  public void should_handle_large_delays_without_jitter_overflow() {
    assertScheduleBounds(1L << 56, Long.MAX_VALUE);
    assertScheduleBounds(Long.MAX_VALUE / 2, Long.MAX_VALUE);
    assertScheduleBounds(Long.MAX_VALUE, Long.MAX_VALUE);
  }

  @Test
  public void should_saturate_when_positive_jitter_exceeds_long_maximum() {
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY))
        .thenReturn(Duration.ofMillis(Long.MAX_VALUE / 2));
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY))
        .thenReturn(Duration.ofMillis(Long.MAX_VALUE));
    ExponentialReconnectionPolicy policy =
        new ExponentialReconnectionPolicy(driverContext) {
          @Override
          int nextJitter() {
            return 115;
          }
        };
    ReconnectionPolicy.ReconnectionSchedule schedule = policy.newControlConnectionSchedule(false);
    schedule.nextDelay();
    assertThat(schedule.nextDelay()).isEqualTo(Duration.ofMillis(Long.MAX_VALUE));
  }

  @Test
  public void should_keep_equal_base_and_max_delays_constant() {
    assertScheduleBounds(1, 1);
    assertScheduleBounds(1024, 1024);
  }

  @Test
  public void should_reject_zero_base_delay() {
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY))
        .thenReturn(Duration.ZERO);
    assertThatThrownBy(() -> new ExponentialReconnectionPolicy(driverContext))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_reject_zero_max_delay() {
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY)).thenReturn(Duration.ZERO);
    assertThatThrownBy(() -> new ExponentialReconnectionPolicy(driverContext))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private void assertScheduleBounds(long baseDelayMs, long maxDelayMs) {
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_BASE_DELAY))
        .thenReturn(Duration.ofMillis(baseDelayMs));
    when(profile.getDuration(DefaultDriverOption.RECONNECTION_MAX_DELAY))
        .thenReturn(Duration.ofMillis(maxDelayMs));
    ExponentialReconnectionPolicy policy = new ExponentialReconnectionPolicy(driverContext);
    ReconnectionPolicy.ReconnectionSchedule schedule = policy.newControlConnectionSchedule(false);
    BigInteger base = BigInteger.valueOf(baseDelayMs);
    BigInteger max = BigInteger.valueOf(maxDelayMs);
    int lastSafeExponent = BigInteger.valueOf(Long.MAX_VALUE).divide(base).bitLength() - 1;
    for (int attempt = 0; attempt < 70; attempt++) {
      long delay = schedule.nextDelay().toMillis();
      if (attempt > lastSafeExponent) {
        assertThat(delay)
            .as("saturated attempt %s, base %s", attempt, baseDelayMs)
            .isEqualTo(maxDelayMs);
      } else {
        BigInteger exponential = base.shiftLeft(attempt).min(max);
        long lower =
            exponential
                .multiply(BigInteger.valueOf(85))
                .divide(BigInteger.valueOf(100))
                .max(base)
                .longValueExact();
        long upper =
            exponential
                .multiply(BigInteger.valueOf(115))
                .divide(BigInteger.valueOf(100))
                .min(max)
                .longValueExact();
        assertThat(delay).as("attempt %s, base %s", attempt, baseDelayMs).isBetween(lower, upper);
      }
    }
    assertThat(policy.getMaxAttempts()).isEqualTo(lastSafeExponent);
  }
}
