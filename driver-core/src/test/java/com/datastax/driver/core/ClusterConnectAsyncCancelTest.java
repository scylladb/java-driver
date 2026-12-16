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

import com.google.common.util.concurrent.ListenableFuture;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.scassandra.http.client.CurrentConnectionReport;
import org.testng.annotations.Test;

public class ClusterConnectAsyncCancelTest extends ScassandraTestBase {

  private Cluster.Builder clusterBuilder(int coreConnections) {
    return createClusterBuilder()
        .withPoolingOptions(
            new PoolingOptions()
                .setCoreConnectionsPerHost(HostDistance.LOCAL, coreConnections)
                .setMaxConnectionsPerHost(HostDistance.LOCAL, coreConnections)
                .setHeartbeatIntervalSeconds(0));
  }

  private void assertCancelClosesSession(Cluster cluster, String explicitKeyspace)
      throws Exception {
    try {
      cluster.init();
      assertThat(cluster.manager.sessions).isEmpty();

      boolean cancelled = false;
      for (int attempt = 0; attempt < 10 && !cancelled; attempt++) {
        ListenableFuture<Session> future =
            explicitKeyspace == null
                ? cluster.connectAsync()
                : cluster.connectAsync(explicitKeyspace);
        cancelled = future.cancel(true);
        if (!cancelled) {
          future.get(5, TimeUnit.SECONDS).close();
        }
      }
      assertThat(cancelled).as("connectAsync future should be cancelled").isTrue();

      assertThat(cluster.manager.sessions).isEmpty();
      // Deregistration is synchronous; the pools' connections close asynchronously.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (serverConnections() > 1 && System.nanoTime() < deadline) {
        Thread.sleep(50);
      }
      assertThat(serverConnections()).as("only the control connection is left").isEqualTo(1);
    } finally {
      cluster.close();
    }
  }

  private int serverConnections() {
    return ((CurrentConnectionReport) currentClient.getConnections()).getConnections().size();
  }

  @Test(groups = "short")
  public void should_close_session_when_connectAsync_without_keyspace_is_cancelled()
      throws Exception {
    assertCancelClosesSession(clusterBuilder(8).build(), null);
  }

  @Test(groups = "short")
  public void should_close_session_when_connectAsync_with_keyspace_is_cancelled() throws Exception {
    assertCancelClosesSession(clusterBuilder(1).build(), "ks");
    assertCancelClosesSession(clusterBuilder(8).build(), "ks");
  }

  private Cluster clusterWithDefaultKeyspace(String keyspace, int coreConnections) {
    final Cluster.Builder builder = clusterBuilder(coreConnections);
    Configuration base = builder.getConfiguration();
    final Configuration config =
        Configuration.builder()
            .withPolicies(base.getPolicies())
            .withProtocolOptions(base.getProtocolOptions())
            .withPoolingOptions(base.getPoolingOptions())
            .withSocketOptions(base.getSocketOptions())
            .withQueryOptions(base.getQueryOptions())
            .withMetricsOptions(base.getMetricsOptions())
            .withDefaultKeyspace(keyspace)
            .build();
    return Cluster.buildFrom(
        new Cluster.Initializer() {
          @Override
          public String getClusterName() {
            return builder.getClusterName();
          }

          @Override
          public List<EndPoint> getContactPoints() {
            return builder.getContactPoints();
          }

          @Override
          public Configuration getConfiguration() {
            return config;
          }

          @Override
          public Collection<Host.StateListener> getInitialListeners() {
            return builder.getInitialListeners();
          }
        });
  }

  @Test(groups = "short")
  public void should_close_session_when_connectAsync_with_default_keyspace_is_cancelled()
      throws Exception {
    assertCancelClosesSession(clusterWithDefaultKeyspace("ks", 1), null);
    assertCancelClosesSession(clusterWithDefaultKeyspace("ks", 8), null);
  }
}
