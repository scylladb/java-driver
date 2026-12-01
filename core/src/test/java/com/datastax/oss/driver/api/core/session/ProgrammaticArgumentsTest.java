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
package com.datastax.oss.driver.api.core.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistance;
import com.datastax.oss.driver.api.core.loadbalancing.NodeDistanceEvaluator;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableMap;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.Collections;
import java.util.function.Predicate;
import org.junit.Test;

@SuppressWarnings("deprecation")
public class ProgrammaticArgumentsTest {

  private final NodeDistanceEvaluator local = (node, dc) -> NodeDistance.LOCAL;
  private final NodeDistanceEvaluator remote = (node, dc) -> NodeDistance.REMOTE;
  private final Predicate<Node> include = node -> true;
  private final Predicate<Node> exclude = node -> false;

  @Test
  public void should_replace_local_datacenter_for_same_profile() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withLocalDatacenter("p", "dc1")
            .withLocalDatacenter("p", "dc2")
            .build();

    assertThat(arguments.getLocalDatacenters()).containsOnlyKeys("p").containsEntry("p", "dc2");
  }

  @Test
  public void should_merge_bulk_local_datacenters_and_replace_overlapping_profiles() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withLocalDatacenter("p", "dc1")
            .withLocalDatacenter("untouched", "dc0")
            .withLocalDatacenters(ImmutableMap.of("p", "dc2", "q", "dc3"))
            .withLocalDatacenters(ImmutableMap.of("q", "dc4"))
            .withLocalDatacenter("p", "dc5")
            .build();

    assertThat(arguments.getLocalDatacenters())
        .containsOnlyKeys("p", "untouched", "q")
        .containsEntry("p", "dc5")
        .containsEntry("q", "dc4")
        .containsEntry("untouched", "dc0");
    assertThat(arguments.getLocalDatacenters().keySet()).containsExactly("p", "untouched", "q");
  }

  @Test
  public void should_replace_node_distance_evaluator_for_same_profile() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeDistanceEvaluator("p", local)
            .withNodeDistanceEvaluator("p", remote)
            .build();

    assertThat(arguments.getNodeDistanceEvaluators())
        .containsOnlyKeys("p")
        .containsEntry("p", remote);
  }

  @Test
  public void should_merge_bulk_evaluators_and_replace_overlapping_profiles() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeDistanceEvaluator("p", local)
            .withNodeDistanceEvaluator("untouched", local)
            .withNodeDistanceEvaluators(ImmutableMap.of("p", remote, "q", local))
            .withNodeDistanceEvaluators(ImmutableMap.of("q", remote))
            .withNodeDistanceEvaluator("p", local)
            .build();

    assertThat(arguments.getNodeDistanceEvaluators())
        .containsOnlyKeys("p", "untouched", "q")
        .containsEntry("p", local)
        .containsEntry("q", remote)
        .containsEntry("untouched", local);
    assertThat(arguments.getNodeDistanceEvaluators().keySet())
        .containsExactly("p", "untouched", "q");
  }

  @Test
  public void should_replace_node_filter_and_its_adapter_for_same_profile() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeFilter("p", include)
            .withNodeFilter("p", exclude)
            .build();

    assertThat(arguments.getNodeFilters()).containsOnlyKeys("p").containsEntry("p", exclude);
    assertThat(arguments.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc"))
        .isEqualTo(NodeDistance.IGNORED);
  }

  @Test
  public void should_merge_bulk_filters_and_replace_overlapping_profiles() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeFilter("p", include)
            .withNodeFilter("untouched", include)
            .withNodeFilters(ImmutableMap.of("p", exclude, "q", include))
            .withNodeFilters(ImmutableMap.of("q", exclude))
            .withNodeFilter("p", include)
            .build();

    assertThat(arguments.getNodeFilters())
        .containsOnlyKeys("p", "untouched", "q")
        .containsEntry("p", include)
        .containsEntry("q", exclude)
        .containsEntry("untouched", include);
    assertThat(arguments.getNodeFilters().keySet()).containsExactly("p", "untouched", "q");
    assertThat(arguments.getNodeDistanceEvaluators().keySet())
        .containsExactly("p", "untouched", "q");
    assertThat(arguments.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc"))
        .isNull();
    assertThat(arguments.getNodeDistanceEvaluators().get("q").evaluateDistance(null, "dc"))
        .isEqualTo(NodeDistance.IGNORED);
  }

  @Test
  public void should_replace_filter_adapter_with_later_evaluator() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeFilter("p", exclude)
            .withNodeDistanceEvaluator("p", local)
            .build();

    assertThat(arguments.getNodeDistanceEvaluators())
        .containsOnlyKeys("p")
        .containsEntry("p", local);
    assertThat(arguments.getNodeFilters()).isEmpty();
  }

  @Test
  public void should_clear_only_overridden_filters_in_bulk_evaluator_setter() {
    ProgrammaticArguments.Builder builder =
        ProgrammaticArguments.builder()
            .withNodeFilters(ImmutableMap.of("p", exclude, "q", include, "untouched", include));
    ProgrammaticArguments first = builder.build();
    ProgrammaticArguments second =
        builder.withNodeDistanceEvaluators(ImmutableMap.of("p", local, "q", remote)).build();

    assertThat(second.getNodeFilters())
        .containsOnlyKeys("untouched")
        .containsEntry("untouched", include);
    assertThat(second.getNodeDistanceEvaluators())
        .containsEntry("p", local)
        .containsEntry("q", remote);
    assertThat(first.getNodeFilters()).containsOnlyKeys("p", "q", "untouched");
    ProgrammaticArguments third = builder.withNodeFilter("p", exclude).build();
    assertThat(third.getNodeFilters().keySet()).containsExactly("untouched", "p");
    assertThat(third.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc"))
        .isEqualTo(NodeDistance.IGNORED);
    assertThat(second.getNodeFilters()).containsOnlyKeys("untouched");
  }

  @Test
  public void should_preserve_filter_when_rejecting_null_replacement() {
    ProgrammaticArguments.Builder builder =
        ProgrammaticArguments.builder().withNodeFilter("p", exclude);

    assertThatThrownBy(() -> builder.withNodeFilter("p", null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.withNodeFilters(Collections.singletonMap("p", null)))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> builder.withNodeDistanceEvaluator("p", null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(
            () -> builder.withNodeDistanceEvaluators(Collections.singletonMap("p", null)))
        .isInstanceOf(NullPointerException.class);
    assertThat(builder.build().getNodeFilters()).containsOnlyKeys("p").containsEntry("p", exclude);
  }

  @Test
  public void should_replace_evaluator_with_later_filter_adapter() {
    ProgrammaticArguments arguments =
        ProgrammaticArguments.builder()
            .withNodeDistanceEvaluators(ImmutableMap.of("p", local))
            .withNodeFilters(ImmutableMap.of("p", exclude))
            .build();

    assertThat(arguments.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc"))
        .isEqualTo(NodeDistance.IGNORED);
    assertThat(arguments.getNodeFilters()).containsOnlyKeys("p").containsEntry("p", exclude);
  }

  @Test
  public void should_preserve_immutable_snapshots_when_builder_is_reused() {
    ProgrammaticArguments.Builder builder =
        ProgrammaticArguments.builder()
            .withLocalDatacenter("p", "dc1")
            .withNodeFilter("p", include)
            .withNodeDistanceEvaluator("q", local);
    ProgrammaticArguments first = builder.build();
    ProgrammaticArguments second =
        builder
            .withLocalDatacenter("p", "dc2")
            .withNodeFilter("p", exclude)
            .withNodeDistanceEvaluator("q", remote)
            .build();
    ProgrammaticArguments third = builder.build();

    assertThat(first.getLocalDatacenters()).containsEntry("p", "dc1");
    assertThat(first.getNodeFilters()).containsEntry("p", include);
    assertThat(first.getNodeDistanceEvaluators()).containsEntry("q", local);
    assertThat(first.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc")).isNull();
    assertThat(second.getLocalDatacenters()).containsEntry("p", "dc2");
    assertThat(second.getNodeFilters()).containsEntry("p", exclude);
    assertThat(second.getNodeDistanceEvaluators()).containsEntry("q", remote);
    assertThat(second.getNodeDistanceEvaluators().get("p").evaluateDistance(null, "dc"))
        .isEqualTo(NodeDistance.IGNORED);
    assertThat(third.getLocalDatacenters()).isEqualTo(second.getLocalDatacenters());
    assertThat(third.getNodeFilters()).isEqualTo(second.getNodeFilters());
    assertThat(third.getNodeDistanceEvaluators()).isEqualTo(second.getNodeDistanceEvaluators());
    assertThatThrownBy(() -> second.getLocalDatacenters().put("p", "dc3"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> second.getNodeFilters().put("p", include))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> second.getNodeDistanceEvaluators().put("q", local))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void should_clear_local_datacenters_without_changing_previous_snapshot() {
    ProgrammaticArguments.Builder builder =
        ProgrammaticArguments.builder().withLocalDatacenter("p", "dc1");
    ProgrammaticArguments first = builder.build();

    assertThat(builder.clearDatacenters().build().getLocalDatacenters()).isEmpty();
    assertThat(builder.withLocalDatacenter("p", "dc2").build().getLocalDatacenters())
        .containsOnlyKeys("p")
        .containsEntry("p", "dc2");
    assertThat(first.getLocalDatacenters()).containsEntry("p", "dc1");
  }

  @Test
  public void should_replace_profile_options_through_default_session_builder_aliases() {
    TestSessionBuilder builder = new TestSessionBuilder();
    builder
        .withLocalDatacenter("dc1")
        .withLocalDatacenter("dc2")
        .withNodeFilter(exclude)
        .withNodeDistanceEvaluator(local);

    ProgrammaticArguments arguments = builder.programmaticArgumentsBuilder.build();
    assertThat(arguments.getLocalDatacenters()).containsEntry("default", "dc2");
    assertThat(arguments.getNodeDistanceEvaluators()).containsEntry("default", local);
  }

  private static class TestSessionBuilder extends SessionBuilder<TestSessionBuilder, CqlSession> {
    @Override
    protected CqlSession wrap(@NonNull CqlSession defaultSession) {
      return defaultSession;
    }
  }
}
