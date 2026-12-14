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
package com.datastax.oss.driver.internal.core.metadata.token;

import static com.datastax.oss.driver.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DefaultProtocolVersion;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.NodeState;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.metadata.token.TokenRange;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.metadata.DefaultNode;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableSet;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;
import org.slf4j.LoggerFactory;

@RunWith(MockitoJUnitRunner.class)
public class DefaultTokenMapTest {

  private static final String DC1 = "DC1";
  private static final String DC2 = "DC2";
  private static final String RACK1 = "RACK1";
  private static final String RACK2 = "RACK2";

  private static final CqlIdentifier KS1 = CqlIdentifier.fromInternal("ks1");
  private static final CqlIdentifier KS2 = CqlIdentifier.fromInternal("ks2");

  private static final TokenFactory TOKEN_FACTORY = new Murmur3TokenFactory();

  private static final String TOKEN1 = "-9000000000000000000";
  private static final String TOKEN2 = "-6000000000000000000";
  private static final String TOKEN3 = "4000000000000000000";
  private static final String TOKEN4 = "9000000000000000000";
  private static final TokenRange RANGE12 = range(TOKEN1, TOKEN2);
  private static final TokenRange RANGE23 = range(TOKEN2, TOKEN3);
  private static final TokenRange RANGE34 = range(TOKEN3, TOKEN4);
  private static final TokenRange RANGE41 = range(TOKEN4, TOKEN1);
  private static final TokenRange FULL_RING =
      range(TOKEN_FACTORY.minToken(), TOKEN_FACTORY.minToken());

  // Some random routing keys that land in the ranges above (they were generated manually)
  private static ByteBuffer ROUTING_KEY12 = TypeCodecs.BIGINT.encode(2L, DefaultProtocolVersion.V3);
  private static ByteBuffer ROUTING_KEY23 = TypeCodecs.BIGINT.encode(0L, DefaultProtocolVersion.V3);
  private static ByteBuffer ROUTING_KEY34 = TypeCodecs.BIGINT.encode(1L, DefaultProtocolVersion.V3);
  private static ByteBuffer ROUTING_KEY41 =
      TypeCodecs.BIGINT.encode(99L, DefaultProtocolVersion.V3);

  private static final ImmutableMap<String, String> REPLICATE_ON_BOTH_DCS =
      ImmutableMap.of(
          "class", "org.apache.cassandra.locator.NetworkTopologyStrategy", DC1, "1", DC2, "1");
  private static final ImmutableMap<String, String> REPLICATE_ON_DC1 =
      ImmutableMap.of("class", "org.apache.cassandra.locator.NetworkTopologyStrategy", DC1, "1");

  @Mock private InternalDriverContext context;
  private ReplicationStrategyFactory replicationStrategyFactory;

  @Before
  public void setup() {
    replicationStrategyFactory = new DefaultReplicationStrategyFactory(context);
  }

  @Test
  public void should_build_token_map() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> keyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));

    // When
    DefaultTokenMap tokenMap =
        DefaultTokenMap.build(nodes, keyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

    // Then
    assertThat(tokenMap.getTokenRanges()).containsExactly(RANGE12, RANGE23, RANGE34, RANGE41);

    // For KS1, each node gets its primary range, plus the one of the previous node in the other DC
    assertThat(tokenMap.getTokenRanges(KS1, node1)).containsOnly(RANGE41, RANGE34);
    assertThat(tokenMap.getTokenRanges(KS1, node2)).containsOnly(RANGE12, RANGE41);
    assertThat(tokenMap.getTokenRanges(KS1, node3)).containsOnly(RANGE23, RANGE12);
    assertThat(tokenMap.getTokenRanges(KS1, node4)).containsOnly(RANGE34, RANGE23);

    assertThat(tokenMap.getReplicasList(KS1, RANGE12)).containsOnly(node2, node3);
    assertThat(tokenMap.getReplicasList(KS1, RANGE23)).containsOnly(node3, node4);
    assertThat(tokenMap.getReplicasList(KS1, RANGE34)).containsOnly(node1, node4);
    assertThat(tokenMap.getReplicasList(KS1, RANGE41)).containsOnly(node1, node2);

    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY12)).containsOnly(node2, node3);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY23)).containsOnly(node3, node4);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY34)).containsOnly(node1, node4);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY41)).containsOnly(node1, node2);

    // KS2 is only replicated on DC1
    assertThat(tokenMap.getTokenRanges(KS2, node1)).containsOnly(RANGE41, RANGE34);
    assertThat(tokenMap.getTokenRanges(KS2, node3)).containsOnly(RANGE23, RANGE12);
    assertThat(tokenMap.getTokenRanges(KS2, node2)).isEmpty();
    assertThat(tokenMap.getTokenRanges(KS2, node4)).isEmpty();

    assertThat(tokenMap.getReplicasList(KS2, RANGE12)).containsOnly(node3);
    assertThat(tokenMap.getReplicasList(KS2, RANGE23)).containsOnly(node3);
    assertThat(tokenMap.getReplicasList(KS2, RANGE34)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, RANGE41)).containsOnly(node1);

    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY12)).containsOnly(node3);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY23)).containsOnly(node3);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY34)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY41)).containsOnly(node1);
  }

  @Test
  public void should_build_token_map_with_single_node() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    List<Node> nodes = ImmutableList.of(node1);
    List<KeyspaceMetadata> keyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));

    // When
    DefaultTokenMap tokenMap =
        DefaultTokenMap.build(nodes, keyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

    // Then
    assertThat(tokenMap.getTokenRanges()).containsExactly(FULL_RING);

    assertThat(tokenMap.getTokenRanges(KS1, node1)).containsOnly(FULL_RING);
    assertThat(tokenMap.getReplicasList(KS1, FULL_RING)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY12)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY23)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY34)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS1, ROUTING_KEY41)).containsOnly(node1);

    assertThat(tokenMap.getTokenRanges(KS2, node1)).containsOnly(FULL_RING);
    assertThat(tokenMap.getReplicasList(KS2, FULL_RING)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY12)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY23)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY34)).containsOnly(node1);
    assertThat(tokenMap.getReplicasList(KS2, ROUTING_KEY41)).containsOnly(node1);
  }

  @Test
  public void should_refresh_when_keyspace_replication_has_not_changed() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

    // When
    // The schema gets refreshed, but no keyspaces are created or dropped, and the replication
    // settings do not change (since we mock everything it looks the same here, but it could be a
    // new table, etc).
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    // Nothing was recomputed
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.replicationConfigs).isSameAs(oldTokenMap.replicationConfigs);
    assertThat(newTokenMap.keyspaceMaps).isSameAs(oldTokenMap.keyspaceMaps);
  }

  @Test
  public void should_refresh_when_new_keyspace_with_existing_replication() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");
    assertThat(oldTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);

    // When
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.keyspaceMaps).isEqualTo(oldTokenMap.keyspaceMaps);
    assertThat(newTokenMap.replicationConfigs)
        .hasSize(2)
        .containsEntry(KS1, REPLICATE_ON_BOTH_DCS)
        .containsEntry(KS2, REPLICATE_ON_BOTH_DCS);
  }

  @Test
  public void should_refresh_when_new_keyspace_with_new_replication() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");
    assertThat(oldTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);

    // When
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS, REPLICATE_ON_DC1);
    assertThat(newTokenMap.replicationConfigs)
        .hasSize(2)
        .containsEntry(KS1, REPLICATE_ON_BOTH_DCS)
        .containsEntry(KS2, REPLICATE_ON_DC1);
  }

  @Test
  public void should_refresh_when_dropped_keyspace_with_replication_still_used() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");
    assertThat(oldTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);

    // When
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);
    assertThat(newTokenMap.replicationConfigs).hasSize(1).containsEntry(KS1, REPLICATE_ON_BOTH_DCS);
  }

  @Test
  public void should_refresh_when_dropped_keyspace_with_replication_not_used_anymore() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");
    assertThat(oldTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS, REPLICATE_ON_DC1);

    // When
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);
    assertThat(newTokenMap.replicationConfigs).hasSize(1).containsEntry(KS1, REPLICATE_ON_BOTH_DCS);
  }

  @Test
  public void should_refresh_when_updated_keyspace_with_different_replication() {
    // Given
    Node node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    Node node2 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN2));
    Node node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN3));
    Node node4 = mockNode(DC2, RACK2, ImmutableSet.of(TOKEN4));
    List<Node> nodes = ImmutableList.of(node1, node2, node3, node4);
    List<KeyspaceMetadata> oldKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_DC1));
    DefaultTokenMap oldTokenMap =
        DefaultTokenMap.build(
            nodes, oldKeyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");
    assertThat(oldTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS, REPLICATE_ON_DC1);

    // When
    List<KeyspaceMetadata> newKeyspaces =
        ImmutableList.of(
            mockKeyspace(KS1, REPLICATE_ON_BOTH_DCS), mockKeyspace(KS2, REPLICATE_ON_BOTH_DCS));
    DefaultTokenMap newTokenMap =
        oldTokenMap.refresh(nodes, newKeyspaces, replicationStrategyFactory);

    // Then
    assertThat(newTokenMap.tokenRanges).isSameAs(oldTokenMap.tokenRanges);
    assertThat(newTokenMap.tokenRangesByPrimary).isSameAs(oldTokenMap.tokenRangesByPrimary);
    assertThat(newTokenMap.keyspaceMaps).containsOnlyKeys(REPLICATE_ON_BOTH_DCS);
    assertThat(newTokenMap.replicationConfigs)
        .hasSize(2)
        .containsEntry(KS1, REPLICATE_ON_BOTH_DCS)
        .containsEntry(KS2, REPLICATE_ON_BOTH_DCS);
  }

  @Test
  public void should_prefer_up_node_when_token_is_duplicated() {
    // Given
    DefaultNode ghost = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN2));
    DefaultNode node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN2));
    when(ghost.getState()).thenReturn(NodeState.UNKNOWN);
    when(node2.getState()).thenReturn(NodeState.UP);
    List<KeyspaceMetadata> keyspaces = ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_DC1));

    for (List<Node> nodes :
        ImmutableList.of(
            ImmutableList.<Node>of(ghost, node1, node2),
            ImmutableList.<Node>of(node2, node1, ghost))) {
      // When
      DefaultTokenMap tokenMap =
          DefaultTokenMap.build(
              nodes, keyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

      // Then
      assertThat(tokenMap.getTokenRanges()).containsExactly(RANGE12, range(TOKEN2, TOKEN1));
      assertThat(tokenMap.getTokenRanges(node2)).containsExactly(RANGE12);
      assertThat(tokenMap.getTokenRanges(ghost)).isEmpty();
      assertThat(tokenMap.getReplicasList(KS1, RANGE12)).containsExactly(node2);
    }
  }

  @Test
  public void should_pick_lowest_host_id_when_duplicated_token_nodes_are_not_up() {
    // Given
    DefaultNode node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    when(node1.getHostId()).thenReturn(new UUID(0, 1));
    when(node2.getHostId()).thenReturn(new UUID(0, 2));
    List<KeyspaceMetadata> keyspaces = ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_DC1));

    for (List<Node> nodes :
        ImmutableList.of(
            ImmutableList.<Node>of(node1, node2), ImmutableList.<Node>of(node2, node1))) {
      // When
      DefaultTokenMap tokenMap =
          DefaultTokenMap.build(
              nodes, keyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

      // Then
      assertThat(tokenMap.getTokenRanges(node1)).containsExactly(FULL_RING);
      assertThat(tokenMap.getTokenRanges(node2)).isEmpty();
      assertThat(tokenMap.getReplicasList(KS1, FULL_RING)).containsExactly(node1);
    }
  }

  @Test
  public void should_pick_lowest_host_id_when_both_claimants_are_up() {
    // Given two UP pairs. Each pair shares one token, so a second duplicate exists.
    DefaultNode low1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode high1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode low2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN2));
    DefaultNode high2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN2));
    when(low1.getState()).thenReturn(NodeState.UP);
    when(high1.getState()).thenReturn(NodeState.UP);
    when(low2.getState()).thenReturn(NodeState.UP);
    when(high2.getState()).thenReturn(NodeState.UP);
    when(low1.getHostId()).thenReturn(new UUID(0, 1));
    when(high1.getHostId()).thenReturn(new UUID(0, 2));
    when(low2.getHostId()).thenReturn(new UUID(0, 3));
    when(high2.getHostId()).thenReturn(new UUID(0, 4));
    List<KeyspaceMetadata> keyspaces = ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_DC1));
    Logger logger = (Logger) LoggerFactory.getLogger(DefaultTokenMap.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    Level initialLogLevel = logger.getLevel();
    logger.setLevel(Level.WARN);

    try {
      // TOKEN1's pair first, then TOKEN2's pair. Reversed below.
      for (boolean token1First : new boolean[] {true, false}) {
        appender.list.clear();
        List<Node> nodes =
            token1First
                ? ImmutableList.<Node>of(low1, high1, low2, high2)
                : ImmutableList.<Node>of(high2, low2, high1, low1);
        List<Node> firstClaimants =
            token1First ? ImmutableList.of(low1, high1) : ImmutableList.of(high2, low2);
        Node firstPrimary = token1First ? low1 : low2;
        String firstToken = token1First ? TOKEN1 : TOKEN2;

        // When
        DefaultTokenMap tokenMap =
            DefaultTokenMap.build(
                nodes, keyspaces, TOKEN_FACTORY, replicationStrategyFactory, "test");

        // Then: both UP, so the lower host id wins in either iteration order.
        assertThat(tokenMap.getTokenRanges(low1)).containsExactly(range(TOKEN2, TOKEN1));
        assertThat(tokenMap.getTokenRanges(low2)).containsExactly(RANGE12);
        assertThat(tokenMap.getTokenRanges(high1)).isEmpty();
        assertThat(tokenMap.getTokenRanges(high2)).isEmpty();
        assertThat(tokenMap.getReplicasList(KS1, range(TOKEN2, TOKEN1))).containsExactly(low1);
        assertThat(tokenMap.getReplicasList(KS1, RANGE12)).containsExactly(low2);
        // The warning names only the first duplicated token, not the second pair.
        assertThat(appender.list)
            .filteredOn(event -> event.getLevel() == Level.WARN)
            .extracting(ILoggingEvent::getFormattedMessage)
            .singleElement()
            .asString()
            .contains("Found 2 duplicate token(s)")
            .contains("token Murmur3Token(" + firstToken + ")")
            .contains(String.format("claimed by %s, using %s", firstClaimants, firstPrimary));
      }
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(initialLogLevel);
    }
  }

  @Test
  public void should_report_final_primary_when_token_is_claimed_by_three_nodes() {
    // Given
    DefaultNode node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    when(node1.getHostId()).thenReturn(new UUID(0, 1));
    when(node2.getHostId()).thenReturn(new UUID(0, 2));
    when(node3.getHostId()).thenReturn(new UUID(0, 3));
    List<KeyspaceMetadata> keyspaces = ImmutableList.of(mockKeyspace(KS1, REPLICATE_ON_DC1));
    Logger logger = (Logger) LoggerFactory.getLogger(DefaultTokenMap.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    Level initialLogLevel = logger.getLevel();
    logger.setLevel(Level.WARN);

    try {
      // When
      DefaultTokenMap tokenMap =
          DefaultTokenMap.build(
              ImmutableList.<Node>of(node3, node2, node1),
              keyspaces,
              TOKEN_FACTORY,
              replicationStrategyFactory,
              "test");

      // Then
      assertThat(tokenMap.getTokenRanges(node1)).containsExactly(FULL_RING);
      assertThat(appender.list)
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .extracting(ILoggingEvent::getFormattedMessage)
          .singleElement()
          .asString()
          .contains("Found 1 duplicate token(s)")
          .contains(
              String.format(
                  "claimed by %s, using %s", ImmutableList.of(node3, node2, node1), node1));
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(initialLogLevel);
    }
  }

  @Test
  public void should_keep_primary_ranges_and_keyspace_maps_consistent_on_refresh() {
    // Given two nodes claiming TOKEN1: node1 (DOWN, lower hostId) and node2 (UP, higher hostId)
    DefaultNode node1 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node2 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN1));
    DefaultNode node3 = mockNode(DC1, RACK1, ImmutableSet.of(TOKEN2));
    when(node1.getState()).thenReturn(NodeState.DOWN);
    when(node2.getState()).thenReturn(NodeState.UP);
    when(node1.getHostId()).thenReturn(new UUID(0, 1));
    when(node2.getHostId()).thenReturn(new UUID(0, 2));
    List<Node> nodes = ImmutableList.of(node1, node2, node3);
    KeyspaceMetadata ks1 = mockKeyspace(KS1, REPLICATE_ON_DC1);
    KeyspaceMetadata ks2 = mockKeyspace(KS2, REPLICATE_ON_BOTH_DCS);

    DefaultTokenMap initial =
        DefaultTokenMap.build(
            nodes, ImmutableList.of(ks1), TOKEN_FACTORY, replicationStrategyFactory, "test");
    TokenRange token1Range = range(TOKEN2, TOKEN1);
    assertThat(initial.getTokenRanges(node2)).containsExactly(token1Range);
    assertThat(initial.getTokenRanges(node1)).isEmpty();
    assertThat(initial.getReplicasList(KS1, token1Range)).containsExactly(node2);

    // When node1 comes UP and a schema refresh adds a new replication config (KS2)
    when(node1.getState()).thenReturn(NodeState.UP);
    DefaultTokenMap refreshed =
        initial.refresh(nodes, ImmutableList.of(ks1, ks2), replicationStrategyFactory);

    // Then tokenRangesByPrimary, reused KS1, and new KS2 all agree on the new primary (node1)
    assertThat(refreshed.getTokenRanges(node1)).containsExactly(token1Range);
    assertThat(refreshed.getTokenRanges(node2)).isEmpty();
    assertThat(refreshed.getReplicasList(KS1, token1Range)).containsExactly(node1);
    assertThat(refreshed.getReplicasList(KS2, token1Range)).containsExactly(node1);
  }

  private DefaultNode mockNode(String dc, String rack, Set<String> tokens) {
    DefaultNode node = mock(DefaultNode.class);
    when(node.getDatacenter()).thenReturn(dc);
    when(node.getRack()).thenReturn(rack);
    when(node.getRawTokens()).thenReturn(tokens);
    return node;
  }

  private KeyspaceMetadata mockKeyspace(CqlIdentifier name, Map<String, String> replicationConfig) {
    KeyspaceMetadata keyspace = mock(KeyspaceMetadata.class);
    when(keyspace.getName()).thenReturn(name);
    when(keyspace.getReplication()).thenReturn(replicationConfig);
    return keyspace;
  }

  private static TokenRange range(String start, String end) {
    return range(TOKEN_FACTORY.parse(start), TOKEN_FACTORY.parse(end));
  }

  private static TokenRange range(Token startToken, Token endToken) {
    return new Murmur3TokenRange((Murmur3Token) startToken, (Murmur3Token) endToken);
  }
}
