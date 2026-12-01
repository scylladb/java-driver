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
package com.datastax.oss.driver.internal.core.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.loadbalancing.nodeset.MultiDcNodeSet;
import java.util.UUID;
import org.junit.Test;

public class MultiDcNodeSetMetadataTest {

  @Test
  public void should_remove_node_after_datacenter_refresh() {
    assertRemovalAfterRefresh("dc1", "dc2", false);
  }

  @Test
  public void should_remove_node_after_unknown_datacenter_becomes_known() {
    assertRemovalAfterRefresh(null, "dc2", false);
  }

  @Test
  public void should_remove_node_after_datacenter_becomes_unknown() {
    assertRemovalAfterRefresh("dc1", null, false);
  }

  @Test
  public void should_remove_node_from_all_datacenters_after_readd() {
    assertRemovalAfterRefresh("dc1", "dc2", true);
  }

  private void assertRemovalAfterRefresh(String oldDc, String newDc, boolean readd) {
    InternalDriverContext context = mock(InternalDriverContext.class);
    DefaultNode node = TestNodeFactory.newContactPoint(1, context);
    UUID hostId = UUID.randomUUID();
    refresh(node, oldDc, hostId, context);
    MultiDcNodeSet set = new MultiDcNodeSet();
    assertThat(set.add(node)).isTrue();
    assertThat(set.add(node)).isFalse();

    refresh(node, newDc, hostId, context);
    assertThat(node.getDatacenter()).isEqualTo(newDc);
    assertThat(node.getHostId()).isEqualTo(hostId);
    assertThat(set.dc(oldDc)).containsExactly(node);
    assertThat(set.dc(newDc)).isEmpty();
    if (readd) {
      assertThat(set.add(node)).isTrue();
      assertThat(set.add(node)).isFalse();
      assertThat(set.dc(newDc)).containsExactly(node);
    }

    assertThat(set.remove(node)).isTrue();
    assertThat(set.dc(oldDc)).isEmpty();
    assertThat(set.dc(newDc)).isEmpty();
    assertThat(set.remove(node)).isFalse();
    assertThat(set.add(node)).isTrue();
    assertThat(set.dc(oldDc)).isEmpty();
    assertThat(set.dc(newDc)).containsExactly(node);
    assertThat(set.remove(node)).isTrue();
  }

  private void refresh(DefaultNode node, String dc, UUID hostId, InternalDriverContext context) {
    NodesRefresh.copyInfos(
        DefaultNodeInfo.builder()
            .withEndPoint(node.getEndPoint())
            .withHostId(hostId)
            .withDatacenter(dc)
            .withCassandraVersion("4.0.0")
            .build(),
        node,
        context);
  }
}
