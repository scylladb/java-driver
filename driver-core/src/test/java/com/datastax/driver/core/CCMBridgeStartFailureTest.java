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
package com.datastax.driver.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;

public class CCMBridgeStartFailureTest {

  @Test(groups = "unit")
  public void should_kill_orphan_node_processes_when_start_fails() throws Exception {
    if (CCMBridge.isWindows()) {
      return;
    }
    FailingStartBridge bridge = new FailingStartBridge("start-fail-orphan");
    Process orphan = null;
    try {
      String confDir = bridge.getNodeConfDir(1).getAbsolutePath();
      orphan = new ProcessBuilder("sh", "-c", "sleep 60", confDir).start();
      assertThat(orphan.isAlive()).isTrue();

      try {
        bridge.start();
        fail("Expected CCMException");
      } catch (CCMException expected) {
        assertThat(expected.getMessage()).contains("start timed out");
      }

      assertThat(orphan.waitFor(5, TimeUnit.SECONDS))
          .as("orphan node process should be killed on failed start()")
          .isTrue();
      assertThat(orphan.isAlive()).isFalse();
    } finally {
      if (orphan != null && orphan.isAlive()) {
        orphan.destroyForcibly();
      }
      bridge.getCcmDir().delete();
    }
  }

  @Test(groups = "unit")
  public void should_evict_cluster_from_cache_when_start_fails() throws Exception {
    final AtomicInteger builds = new AtomicInteger();
    final CCMBridge.Builder builder =
        new CCMBridge.Builder() {
          @Override
          public CCMBridge build() {
            int n = builds.incrementAndGet();
            return new FailingStartBridge("start-fail-evict-" + n);
          }
        };
    builder.notStarted();

    DummyCCMTest support = new DummyCCMTest(builder);
    Method dummyMethod = DummyCCMTest.class.getMethod("dummyTest");
    try {
      try {
        support.initTestContext(support, dummyMethod);
        fail("Expected AssertionError from failed ccm.start()");
      } catch (AssertionError expected) {
        assertThat(expected.getMessage()).contains("start timed out");
      } finally {
        support.closeTestContext();
      }

      assertThat(builds.get()).isEqualTo(1);

      // Next test method using the same builder must get a fresh cluster, not the failed one.
      CCMAccess next = CCMCache.get(builder);
      try {
        assertThat(builds.get())
            .as("failed cluster should have been evicted from CCMCache")
            .isEqualTo(2);
      } finally {
        CCMCache.remove(builder);
        next.close();
      }
    } finally {
      CCMCache.remove(builder);
    }
  }

  @CCMConfig(
      ccmProvider = "failingBuilder",
      createCluster = false,
      createSession = false,
      createKeyspace = false,
      dirtiesContext = false)
  public static final class DummyCCMTest extends CCMTestsSupport {
    private final CCMBridge.Builder builder;

    DummyCCMTest(CCMBridge.Builder builder) {
      this.builder = builder;
    }

    @SuppressWarnings("unused")
    public CCMBridge.Builder failingBuilder() {
      return builder;
    }

    public void dummyTest() {}
  }

  private static final class FailingStartBridge extends CCMBridge {

    FailingStartBridge(String clusterName) {
      super(
          clusterName,
          VersionNumber.parse("3.11.0"),
          null,
          null,
          "127.0.0.",
          7000,
          9160,
          9042,
          new int[] {7199},
          null,
          new int[] {1});
    }

    @Override
    String execute(String command, Object... args) {
      String formatted = String.format(command, args);
      if (formatted.contains(" start ")) {
        throw new CCMException("start timed out", "");
      }
      return "";
    }
  }
}
