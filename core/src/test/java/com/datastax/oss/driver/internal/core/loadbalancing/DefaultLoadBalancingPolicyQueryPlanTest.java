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

/*
 * Copyright (C) 2020 ScyllaDB
 *
 * Modified by ScyllaDB
 */
package com.datastax.oss.driver.internal.core.loadbalancing;

import static com.datastax.oss.driver.api.core.config.DriverExecutionProfile.DEFAULT_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;

import com.datastax.oss.driver.api.core.RequestRoutingType;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.NodeState;
import com.datastax.oss.driver.internal.core.pool.ChannelPool;
import com.datastax.oss.driver.internal.core.util.ArrayUtils;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableSet;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.Silent.class)
public class DefaultLoadBalancingPolicyQueryPlanTest extends BasicLoadBalancingPolicyQueryPlanTest {

  private static final long T0 = Long.MIN_VALUE;
  private static final long T1 = 100;
  private static final long T2 = 200;
  private static final long T3 = 300;

  @Mock protected ChannelPool pool1;
  @Mock protected ChannelPool pool2;
  @Mock protected ChannelPool pool3;
  @Mock protected ChannelPool pool4;
  @Mock protected ChannelPool pool5;

  long nanoTime;
  int diceRoll;

  private DefaultLoadBalancingPolicy defaultPolicy;

  @Before
  @Override
  public void setup() {
    nanoTime = T1;
    diceRoll = 4;
    given(node4.getDatacenter()).willReturn("dc1");
    given(node5.getDatacenter()).willReturn("dc1");
    given(session.getPools())
        .willReturn(
            ImmutableMap.of(
                node1, pool1,
                node2, pool2,
                node3, pool3,
                node4, pool4,
                node5, pool5));
    given(context.getMetadataManager()).willReturn(metadataManager);
    given(metadataManager.getMetadata()).willReturn(metadata);
    given(metadataManager.getContactPoints()).willReturn(ImmutableSet.of(node1));
    given(metadata.getTokenMap()).willAnswer(invocation -> Optional.of(tokenMap));
    super.setup();
    defaultPolicy = (DefaultLoadBalancingPolicy) super.policy;
    // This assertion relies on defaultPolicy.getLiveNodes() preserving insertion order.
    assertThat(defaultPolicy.getLiveNodes().dc("dc1"))
        .containsExactly(node1, node2, node3, node4, node5);
  }

  @Test
  public void should_not_treat_initial_nodes_as_newly_up() {
    given(node1.getState()).willReturn(NodeState.UP);
    given(node3.getState()).willReturn(NodeState.UNKNOWN);
    given(node5.getState()).willReturn(NodeState.DOWN);
    defaultPolicy = createAndInitPolicy();

    assertThat(defaultPolicy.upTimes).isEmpty();
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).contains(node1, node3).doesNotContain(node5);
    given(node3.getState()).willReturn(NodeState.UP);
    defaultPolicy.onUp(node3);
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).isEmpty();
    // An addition replayed after initialization must preserve an already-UP member.
    defaultPolicy.onAdd(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).contains(node1);
    assertThat(defaultPolicy.upTimes).isEmpty();
  }

  @Test
  public void should_deprioritize_replica_after_up_callback() {
    givenThreeReplicas();
    defaultPolicy.onDown(node1);
    defaultPolicy.onUp(node1);

    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node3, node5, node1);
  }

  @Test
  public void should_record_up_time_before_publishing_live_node() {
    defaultPolicy.onDown(node1);
    willAnswer(
            invocation -> {
              assertThat(defaultPolicy.upTimes).containsEntry(node1, nanoTime);
              assertThat(defaultPolicy.getLiveNodes().dc("dc1")).doesNotContain(node1);
              return null;
            })
        .given(distanceReporter)
        .setDistance(any(), any());

    defaultPolicy.onUp(node1);

    then(distanceReporter).should(times(2)).setDistance(node1, NodeDistance.LOCAL);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).contains(node1);
  }

  @Test
  public void should_clear_up_time_on_down_and_refresh_it_on_next_up() {
    defaultPolicy.onDown(node1);
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).containsEntry(node1, nanoTime);

    defaultPolicy.onDown(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).doesNotContain(node1);

    nanoTime += TimeUnit.MINUTES.toNanos(2);
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).containsEntry(node1, nanoTime);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).contains(node1);
  }

  @Test
  public void should_clear_up_time_on_remove_and_wait_for_up_after_add() {
    defaultPolicy.onDown(node1);
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).containsKey(node1);

    defaultPolicy.onRemove(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).doesNotContain(node1);

    defaultPolicy.onAdd(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).doesNotContain(node1);

    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).contains(node1);
  }

  @Test
  public void should_clear_up_time_for_ignored_node() {
    defaultPolicy.onDown(node1);
    given(node1.getDatacenter()).willReturn("dc2");
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).containsKey(node1);
    assertThat(defaultPolicy.getLiveNodes().dc("dc1")).doesNotContain(node1);

    defaultPolicy.onDown(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
    defaultPolicy.onUp(node1);
    defaultPolicy.onRemove(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
  }

  @Test
  public void should_stop_deprioritizing_at_one_minute() {
    givenThreeReplicas();
    defaultPolicy.onDown(node1);
    defaultPolicy.onUp(node1);
    nanoTime += TimeUnit.MINUTES.toNanos(1) - 1;
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node3, node5, node1);

    nanoTime++;
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node1, node3, node5);
    nanoTime++;
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node1, node3, node5);
  }

  @Test
  public void should_deprioritize_newest_replica_with_negative_clock_origin() {
    givenThreeReplicas();
    nanoTime = -100;
    defaultPolicy.onDown(node1);
    defaultPolicy.onDown(node3);
    defaultPolicy.onUp(node1);
    nanoTime++;
    defaultPolicy.onUp(node3);
    nanoTime++;

    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node1, node5, node3);
  }

  @Test
  public void should_deprioritize_newest_replica_across_clock_wraparound() {
    givenThreeReplicas();
    nanoTime = Long.MAX_VALUE - 1;
    defaultPolicy.onDown(node3);
    defaultPolicy.onDown(node1);
    defaultPolicy.onUp(node3);
    nanoTime += 3;
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node3, node5, node1);
    nanoTime += TimeUnit.MINUTES.toNanos(1) - 1;
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node3, node5, node1);

    nanoTime++;
    assertThat(defaultPolicy.newQueryPlan(request, session)).startsWith(node1, node3, node5);
  }

  @Test
  public void should_record_recovery_for_initially_down_node() {
    given(node1.getState()).willReturn(NodeState.DOWN);
    defaultPolicy = createAndInitPolicy();
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).containsEntry(node1, nanoTime);
  }

  @Test
  public void should_forget_down_state_when_node_is_removed() {
    defaultPolicy.onDown(node1);
    defaultPolicy.onRemove(node1);
    defaultPolicy.onAdd(node1);
    defaultPolicy.onUp(node1);
    assertThat(defaultPolicy.upTimes).doesNotContainKey(node1);
  }

  private void givenThreeReplicas() {
    ImmutableList<Node> replicas = ImmutableList.of(node1, node3, node5);
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY)).willReturn(replicas);
    // Recovery callbacks change live-set insertion order; keep the replica shuffle deterministic.
    willAnswer(
            invocation -> {
              Object[] nodes = invocation.getArgument(0);
              int replicaCount = invocation.getArgument(1);
              assertThat(replicaCount).isEqualTo(replicas.size());
              assertThat(Arrays.copyOf(nodes, replicaCount))
                  .containsExactlyInAnyOrderElementsOf(replicas);
              Arrays.sort(nodes, 0, replicaCount, Comparator.comparingInt(replicas::indexOf));
              return null;
            })
        .given(defaultPolicy)
        .shuffleHead(any(), anyInt());
  }

  @Test
  public void should_prioritize_and_shuffle_2_replicas() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node3, node5));

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan3 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // node3 and node5 always first, round-robin on the rest
    assertThat(plan1).containsExactly(node3, node5, node1, node2, node4);
    assertThat(plan2).containsExactly(node3, node5, node2, node4, node1);
    assertThat(plan3).containsExactly(node3, node5, node4, node1, node2);

    then(defaultPolicy).should(times(3)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(never()).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void should_prioritize_and_shuffle_3_or_more_replicas_when_all_healthy_and_all_newly_up() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    defaultPolicy.upTimes.put(node1, T1);
    defaultPolicy.upTimes.put(node3, T2);
    defaultPolicy.upTimes.put(node5, T3); // newest up replica
    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // newest up replica is 5, not in first or second position
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void
      should_prioritize_and_shuffle_3_or_more_replicas_when_all_healthy_and_some_newly_up_and_dice_roll_4() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    defaultPolicy.upTimes.put(node1, T2); // newest up replica
    defaultPolicy.upTimes.put(node3, T1);
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // newest up replica is node1 in first position and diceRoll = 4 -> bubbles down
    assertThat(plan1).containsExactly(node3, node5, node1, node2, node4);
    assertThat(plan2).containsExactly(node3, node5, node1, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(times(2)).randomNextInt(4);
  }

  @Test
  public void
      should_prioritize_and_shuffle_3_or_more_replicas_when_all_healthy_and_some_newly_up_and_dice_roll_1() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    defaultPolicy.upTimes.put(node1, T2); // newest up replica
    defaultPolicy.upTimes.put(node3, T1);
    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);
    diceRoll = 1;

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // newest up replica is node1 in first position and diceRoll = 1 -> does not bubble down
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(times(2)).randomNextInt(4);
  }

  @Test
  public void should_prioritize_and_shuffle_3_or_more_replicas_when_first_unhealthy() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(100); // unhealthy
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    defaultPolicy.responseTimes.put(
        node1,
        defaultPolicy
        .new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0}))); // unhealthy

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // node1 is unhealthy = 1 -> bubbles down
    assertThat(plan1).containsExactly(node3, node5, node1, node2, node4);
    assertThat(plan2).containsExactly(node3, node5, node1, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void
      should_only_check_in_flight_for_first_two_replicas_when_response_rates_are_sufficient() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(10);
    given(pool3.getInFlight()).willReturn(10);
    given(pool5.getInFlight()).willReturn(10);
    defaultPolicy.responseTimes.put(
        node1, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T1, T1})));
    defaultPolicy.responseTimes.put(
        node3, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T1, T1})));
    defaultPolicy.responseTimes.put(
        node5, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T1, T1})));

    // When
    defaultPolicy.newQueryPlan(request, session);

    // Then
    then(defaultPolicy).should(times(2)).getInFlight(any(), any());
  }

  @Test
  public void should_check_in_flight_for_all_replicas_when_response_rates_are_insufficient() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(10);
    given(pool3.getInFlight()).willReturn(10);
    given(pool5.getInFlight()).willReturn(10);
    defaultPolicy.responseTimes.put(
        node1, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0})));
    defaultPolicy.responseTimes.put(
        node3, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0})));
    defaultPolicy.responseTimes.put(
        node5, defaultPolicy.new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0})));

    // When
    defaultPolicy.newQueryPlan(request, session);

    // Then
    then(defaultPolicy).should(times(5)).getInFlight(any(), any());
  }

  @Test
  public void
      should_not_treat_node_as_unhealthy_if_has_in_flight_exceeded_but_response_times_normal() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(100); // unhealthy
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    defaultPolicy.responseTimes.put(
        node1,
        defaultPolicy
        .new NodeResponseRateSample(new AtomicLongArray(new long[] {T1, T1}))); // healthy

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // node1 has more in-flight than node3 -> swap
    assertThat(plan1).containsExactly(node3, node1, node5, node2, node4);
    assertThat(plan2).containsExactly(node3, node1, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void should_prioritize_and_shuffle_3_or_more_replicas_when_last_unhealthy() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(100); // unhealthy

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // node5 is unhealthy -> noop
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void should_prioritize_and_shuffle_3_or_more_replicas_when_majority_unhealthy() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(100);
    given(pool3.getInFlight()).willReturn(100);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // majority of nodes unhealthy -> noop
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void should_reorder_first_two_replicas_when_first_has_more_in_flight_than_second() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(pool1.getInFlight()).willReturn(200);
    given(pool3.getInFlight()).willReturn(100);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    // node1 has more in-flight than node3 -> swap
    assertThat(plan1).containsExactly(node3, node1, node5, node2, node4);
    assertThat(plan2).containsExactly(node3, node1, node5, node4, node2);

    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).nanoTime();
    then(defaultPolicy).should(never()).randomNextInt(4);
  }

  @Test
  public void should_not_shuffle_local_rack_replica_with_all_replicas_healthy() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    String localRack = "rack1";
    given(defaultPolicy.getLocalRack()).willReturn(localRack);
    given(node1.getRack()).willReturn(localRack);
    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // nodes 1, 3 and 5 always first, round-robin on the rest
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);
  }

  @Test
  public void should_prefer_local_rack_replica_with_less_inflight_requests() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    String localRack = "rack1";
    given(defaultPolicy.getLocalRack()).willReturn(localRack);
    given(node3.getRack()).willReturn(localRack);
    given(node5.getRack()).willReturn(localRack);
    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(20);
    given(pool5.getInFlight()).willReturn(10);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    assertThat(plan1).containsExactly(node5, node3, node1, node2, node4);
    assertThat(plan2).containsExactly(node5, node3, node1, node4, node2);
  }

  @Test
  public void
      should_keep_local_rack_replica_first_when_it_has_more_in_flight_than_remote_replica() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(defaultPolicy.getLocalRack()).willReturn("rack1");
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");
    given(pool1.getInFlight()).willReturn(200);
    given(pool3.getInFlight()).willReturn(100);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // node1 is the only local-rack replica and it is healthy: having more in-flight requests than
    // a remote-rack replica does not move it back
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);
  }

  @Test
  public void should_move_unhealthy_local_rack_replica_behind_remote_replicas() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(defaultPolicy.getLocalRack()).willReturn("rack1");
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");
    given(pool1.getInFlight()).willReturn(100); // unhealthy
    given(pool3.getInFlight()).willReturn(20);
    given(pool5.getInFlight()).willReturn(10);
    defaultPolicy.responseTimes.put(
        node1,
        defaultPolicy
        .new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0}))); // unhealthy

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // node1 is unhealthy -> bubbles down
    // node3 and node5 are both remote-rack replicas and node3 has more in-flight -> swap
    assertThat(plan1).containsExactly(node5, node3, node1, node2, node4);
    assertThat(plan2).containsExactly(node5, node3, node1, node4, node2);
  }

  @Test
  public void should_swap_unhealthy_local_rack_replica_when_another_replica_is_newly_up() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(defaultPolicy.getLocalRack()).willReturn("rack1");
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");
    given(pool1.getInFlight()).willReturn(100); // unhealthy
    given(pool3.getInFlight()).willReturn(20);
    defaultPolicy.responseTimes.put(
        node1,
        defaultPolicy
        .new NodeResponseRateSample(new AtomicLongArray(new long[] {T0, T0}))); // unhealthy
    defaultPolicy.upTimes.put(node5, T1); // newest up replica

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // node5 is newly up, so unhealthy replicas are not bubbled down; node5 is not in the first two
    // positions -> stays
    // node1 is unhealthy and has more in-flight than node3 -> swap, even though node3 is in another
    // rack
    assertThat(plan1).containsExactly(node3, node1, node5, node2, node4);
    assertThat(plan2).containsExactly(node3, node1, node5, node4, node2);
  }

  @Test
  public void should_move_newly_up_local_rack_replica_behind_remote_replicas() {
    // Given
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));
    given(defaultPolicy.getLocalRack()).willReturn("rack1");
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");
    defaultPolicy.upTimes.put(node1, T1); // newest up replica

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then
    // newest up replica is node1 in first position and diceRoll = 4 -> bubbles down
    assertThat(plan1).containsExactly(node3, node5, node1, node2, node4);
    assertThat(plan2).containsExactly(node3, node5, node1, node4, node2);
  }

  @Test
  public void should_ignore_local_rack_prioritization_for_lwt_requests() {
    // Given - LWT request with local rack configured
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(request.getRequestRoutingType()).willReturn(RequestRoutingType.LWT);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));

    String localRack = "rack1";
    given(defaultPolicy.getLocalRack()).willReturn(localRack);
    // Only node1 is in the local rack
    given(node1.getRack()).willReturn(localRack);
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");

    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then - for LWT requests (RequestRoutingType.LWT) the defaultPolicy should ignore local rack
    // prioritization and preserve the replica order returned by the token map.
    // The shuffle methods are still invoked for the non-replica range, so only the non-replica
    // nodes (node2 and node4) are permuted between successive plans.
    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).shuffleInRange(any(), anyInt(), anyInt());
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);
  }

  @Test
  public void should_respect_local_rack_prioritization_for_regular_requests() {
    // Given - REGULAR request (not LWT) with local rack configured
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(request.getRequestRoutingType())
        .willReturn(com.datastax.oss.driver.api.core.RequestRoutingType.REGULAR);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY))
        .willReturn(ImmutableList.of(node1, node3, node5));

    String localRack = "rack1";
    given(defaultPolicy.getLocalRack()).willReturn(localRack);
    // node1 is in the local rack
    given(node1.getRack()).willReturn(localRack);
    given(node3.getRack()).willReturn("rack2");
    given(node5.getRack()).willReturn("rack3");

    given(pool1.getInFlight()).willReturn(0);
    given(pool3.getInFlight()).willReturn(0);
    given(pool5.getInFlight()).willReturn(0);

    // When
    Queue<Node> plan1 = defaultPolicy.newQueryPlan(request, session);
    Queue<Node> plan2 = defaultPolicy.newQueryPlan(request, session);

    // Then - local rack replica prioritized and shuffled separately from others
    // Verify that local rack replicas and non-local-rack replicas are shuffled separately
    then(defaultPolicy).should(times(2)).shuffleHead(any(), anyInt());
    then(defaultPolicy).should(times(2)).shuffleInRange(any(), anyInt(), anyInt());
    assertThat(plan1).containsExactly(node1, node3, node5, node2, node4);
    assertThat(plan2).containsExactly(node1, node3, node5, node4, node2);
  }

  @Test
  public void should_not_fail_when_all_replicas_are_in_local_rack() {
    // Given
    givenReplicasWithRealRangeShuffle(ImmutableList.of(node1, node3));
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack1");

    // When
    Queue<Node> plan = defaultPolicy.newQueryPlan(request, session);

    // Then
    assertThat(plan).containsExactly(node1, node3, node2, node4, node5);
    then(defaultPolicy).should(never()).shuffleInRange(any(), anyInt(), anyInt());
  }

  @Test
  public void should_not_fail_when_a_single_replica_is_outside_local_rack() {
    // Given
    givenReplicasWithRealRangeShuffle(ImmutableList.of(node1, node3, node5));
    given(node1.getRack()).willReturn("rack1");
    given(node3.getRack()).willReturn("rack1");
    given(node5.getRack()).willReturn("rack2");

    // When
    Queue<Node> plan = defaultPolicy.newQueryPlan(request, session);

    // Then
    assertThat(plan).containsExactly(node1, node3, node5, node2, node4);
  }

  private void givenReplicasWithRealRangeShuffle(ImmutableList<Node> replicas) {
    given(request.getRoutingKeyspace()).willReturn(KEYSPACE);
    given(request.getRoutingKey()).willReturn(ROUTING_KEY);
    given(tokenMap.getReplicasList(KEYSPACE, null, ROUTING_KEY)).willReturn(replicas);
    given(defaultPolicy.getLocalRack()).willReturn("rack1");
    // The spied policy stubs shuffles out, restore the range shuffle to check its bounds
    willAnswer(
            invocation -> {
              ArrayUtils.shuffleInRange(
                  invocation.getArgument(0), invocation.getArgument(1), invocation.getArgument(2));
              return null;
            })
        .given(defaultPolicy)
        .shuffleInRange(any(), anyInt(), anyInt());
  }

  @Override
  protected DefaultLoadBalancingPolicy createAndInitPolicy() {
    DefaultLoadBalancingPolicy defaultPolicy =
        spy(
            new DefaultLoadBalancingPolicy(context, DEFAULT_NAME) {
              @Override
              protected void shuffleHead(Object[] array, int n) {}

              @Override
              protected void shuffleInRange(Object[] array, int startIndex, int endIndex) {}

              @Override
              protected long nanoTime() {
                return nanoTime;
              }

              @Override
              protected int randomNextInt(int bound) {
                return diceRoll;
              }
            });
    defaultPolicy.init(
        ImmutableMap.of(
            UUID.randomUUID(), node1,
            UUID.randomUUID(), node2,
            UUID.randomUUID(), node3,
            UUID.randomUUID(), node4,
            UUID.randomUUID(), node5),
        distanceReporter);
    return defaultPolicy;
  }
}
