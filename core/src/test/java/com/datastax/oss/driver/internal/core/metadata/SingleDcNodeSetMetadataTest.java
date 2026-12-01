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
import com.datastax.oss.driver.internal.core.loadbalancing.nodeset.SingleDcNodeSet;
import java.util.UUID;
import org.junit.Test;

public class SingleDcNodeSetMetadataTest {

  @Test
  public void should_remove_local_node_after_datacenter_changes() {
    assertRemovalAfterRefresh("dc2");
  }

  @Test
  public void should_remove_local_node_after_datacenter_becomes_unknown() {
    assertRemovalAfterRefresh(null);
  }

  private void assertRemovalAfterRefresh(String newDc) {
    InternalDriverContext context = mock(InternalDriverContext.class);
    DefaultNode node = TestNodeFactory.newContactPoint(1, context);
    UUID hostId = UUID.randomUUID();
    refresh(node, "dc1", hostId, context);
    DefaultNode retained = TestNodeFactory.newContactPoint(2, context);
    refresh(retained, "dc1", UUID.randomUUID(), context);
    SingleDcNodeSet set = new SingleDcNodeSet("dc1");
    assertThat(set.add(node)).isTrue();
    assertThat(set.add(node)).isFalse();
    assertThat(set.add(retained)).isTrue();

    refresh(node, newDc, hostId, context);
    assertThat(node.getDatacenter()).isEqualTo(newDc);
    assertThat(node.getHostId()).isEqualTo(hostId);
    assertThat(set.dc("dc1")).containsExactly(node, retained);
    assertThat(set.dc(newDc)).isEmpty();
    assertThat(set.add(node)).isFalse();

    assertThat(set.remove(node)).isTrue();
    assertThat(set.remove(node)).isFalse();
    assertThat(set.dc("dc1")).containsExactly(retained);
    assertThat(set.add(node)).isFalse();
    refresh(node, "dc1", hostId, context);
    assertThat(set.add(node)).isTrue();
    assertThat(set.dc("dc1")).containsExactly(retained, node);
    assertThat(set.remove(node)).isTrue();
    assertThat(set.remove(retained)).isTrue();
    assertThat(set.dc("dc1")).isEmpty();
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
