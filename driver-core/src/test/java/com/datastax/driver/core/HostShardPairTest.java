/*
 * Copyright DataStax, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datastax.driver.core;

import static com.datastax.driver.core.Assertions.assertThat;

import com.datastax.driver.core.TabletMap.HostShardPair;
import java.util.UUID;
import org.testng.annotations.Test;

/** Unit tests for {@link TabletMap.HostShardPair} value semantics. */
public class HostShardPairTest {

  private static final UUID HOST = UUID.fromString("00000000-0000-0000-0000-000000000001");
  private static final UUID OTHER_HOST = UUID.fromString("00000000-0000-0000-0000-000000000002");

  @Test(groups = "unit")
  public void should_be_equal_when_host_and_shard_match() {
    HostShardPair first = new HostShardPair(HOST, 1);
    HostShardPair second = new HostShardPair(HOST, 1);

    assertThat(first).isEqualTo(second);
    assertThat(first.hashCode()).isEqualTo(second.hashCode());
  }

  @Test(groups = "unit")
  public void should_not_be_equal_when_shard_differs() {
    assertThat(new HostShardPair(HOST, 1)).isNotEqualTo(new HostShardPair(HOST, 2));
  }

  @Test(groups = "unit")
  public void should_not_be_equal_when_host_differs() {
    assertThat(new HostShardPair(HOST, 1)).isNotEqualTo(new HostShardPair(OTHER_HOST, 1));
  }

  @Test(groups = "unit")
  public void should_not_be_equal_to_null_or_other_types() {
    HostShardPair pair = new HostShardPair(HOST, 1);

    assertThat(pair).isNotEqualTo(null);
    assertThat(pair).isNotEqualTo("not a pair");
  }
}
