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

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.metadata.Node;
import java.lang.reflect.Proxy;
import java.util.List;
import org.junit.Test;

public class CanonicalNodeListBuilderTest {

  @Test
  public void should_keep_distinct_replica_lists_when_hashes_collide() {
    Node first = collidingNode("first");
    Node second = collidingNode("second");
    CanonicalNodeListBuilder builder = new CanonicalNodeListBuilder();
    builder.add(first);
    List<Node> firstReplicas = builder.build();

    builder.clear();
    builder.add(second);
    List<Node> secondReplicas = builder.build();

    assertThat(secondReplicas).containsExactly(second);
    assertThat(secondReplicas).isNotSameAs(firstReplicas);
    assertThat(firstReplicas).containsExactly(first);
  }

  @Test
  public void should_reuse_equal_replica_lists_after_builder_mutation() {
    Node first = collidingNode("first");
    Node second = collidingNode("second");
    CanonicalNodeListBuilder builder = new CanonicalNodeListBuilder();
    builder.add(first);
    builder.add(second);
    List<Node> original = builder.build();

    builder.clear();
    builder.add(second);
    builder.build();
    builder.clear();
    builder.add(first);
    builder.add(second);

    assertThat(builder.build()).isSameAs(original);
    assertThat(original).containsExactly(first, second);
  }

  private static Node collidingNode(String name) {
    return (Node)
        Proxy.newProxyInstance(
            Node.class.getClassLoader(),
            new Class<?>[] {Node.class},
            (proxy, method, arguments) -> {
              switch (method.getName()) {
                case "hashCode":
                  return 0;
                case "equals":
                  return proxy == arguments[0];
                case "toString":
                  return name;
                default:
                  throw new UnsupportedOperationException(method.getName());
              }
            });
  }
}
