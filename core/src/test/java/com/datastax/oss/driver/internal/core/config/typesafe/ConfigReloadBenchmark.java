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
package com.datastax.oss.driver.internal.core.config.typesafe;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfig;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.internal.core.context.EventBus;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.context.NettyOptions;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.ScheduledFuture;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Measures production background reload work with deterministic scheduled ticks. */
public class ConfigReloadBenchmark {
  public static void main(String[] args) throws Exception {
    int ticks = args.length == 0 ? 100 : Integer.parseInt(args[0]);
    int profiles = args.length < 2 ? 100 : Integer.parseInt(args[1]);
    int samples = args.length < 3 ? 2 : Integer.parseInt(args[2]);
    StringBuilder contents = new StringBuilder();
    for (int i = 0; i < profiles; i++) {
      contents
          .append("datastax-java-driver.profiles.p")
          .append(i)
          .append(".basic.request.timeout = 3 seconds\n");
    }
    // Warm the same production parsing, fallback merging, resolution and comparison path.
    measure(contents.toString(), true, 20, false);
    for (int sample = 0; sample < samples; sample++) {
      boolean enabledFirst = sample % 2 != 0;
      System.out.printf(
          "sample=%d order=%s%n", sample, enabledFirst ? "enabled,disabled" : "disabled,enabled");
      measure(contents.toString(), enabledFirst, ticks, true);
      measure(contents.toString(), !enabledFirst, ticks, true);
    }
  }

  private static void measure(String contents, boolean reloadable, int ticks, boolean print)
      throws Exception {
    EventLoopGroup group = mock(EventLoopGroup.class);
    CapturingEventLoop executor = new CapturingEventLoop(group);
    InternalDriverContext context = mock(InternalDriverContext.class);
    NettyOptions nettyOptions = mock(NettyOptions.class);
    DriverConfig config = mock(DriverConfig.class);
    DriverExecutionProfile profile = mock(DriverExecutionProfile.class);
    when(context.getSessionName()).thenReturn("benchmark");
    when(context.getNettyOptions()).thenReturn(nettyOptions);
    when(nettyOptions.adminEventExecutorGroup()).thenReturn(group);
    when(group.next()).thenReturn(executor);
    when(context.getEventBus()).thenReturn(new EventBus("benchmark"));
    when(context.getConfig()).thenReturn(config);
    when(config.getDefaultProfile()).thenReturn(profile);
    when(profile.getDuration(DefaultDriverOption.CONFIG_RELOAD_INTERVAL))
        .thenReturn(Duration.ofMinutes(5));
    DefaultDriverConfigLoader stringLoader = DefaultDriverConfigLoader.fromString(contents);
    AtomicInteger calls = new AtomicInteger();
    AtomicLong supplierNanos = new AtomicLong();
    DefaultDriverConfigLoader loader =
        new DefaultDriverConfigLoader(
            () -> {
              long start = System.nanoTime();
              try {
                return stringLoader.getConfigSupplier().get();
              } finally {
                supplierNanos.addAndGet(System.nanoTime() - start);
                calls.incrementAndGet();
              }
            },
            reloadable);
    try {
      loader.onDriverInit(context);
      executor.submit(() -> {}).get(1, TimeUnit.MINUTES);
      int initialCalls = calls.get();
      calls.set(0);
      supplierNanos.set(0);
      if (executor.callback != null) {
        executor
            .submit(
                () -> {
                  for (int i = 0; i < ticks; i++) {
                    executor.callback.run();
                  }
                })
            .get(1, TimeUnit.MINUTES);
      }
      if (print) {
        System.out.printf(
            "reloadable=%s initialCalls=%d scheduled=%d ticks=%d backgroundCalls=%d "
                + "supplierMillis=%s%n",
            reloadable,
            initialCalls,
            executor.scheduled,
            ticks,
            calls.get(),
            calls.get() == 0
                ? "not-executed"
                : String.format("%.3f", supplierNanos.get() / 1_000_000.0));
      }
    } finally {
      try {
        loader.close();
        stringLoader.close();
      } finally {
        executor.shutdownGracefully(0, 1, TimeUnit.SECONDS).get(5, TimeUnit.SECONDS);
      }
    }
  }

  private static class CapturingEventLoop extends DefaultEventLoop {
    private Runnable callback;
    private int scheduled;

    private CapturingEventLoop(EventLoopGroup group) {
      // A timed-out batch must not keep the standalone JVM alive.
      super(group, new DefaultThreadFactory(ConfigReloadBenchmark.class, true));
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(
        Runnable command, long initialDelay, long period, TimeUnit unit) {
      callback = command;
      scheduled++;
      return mock(ScheduledFuture.class);
    }
  }
}
