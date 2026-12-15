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

import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;

public class CCMBridgeEnvironmentTest {

  @Test(groups = "unit")
  public void should_disable_the_jemalloc_search_when_the_environment_does_not_set_it() {
    Map<String, String> env = new HashMap<String, String>();
    CCMBridge.disableJemallocSearch(env);
    assertThat(env).containsEntry("CASSANDRA_LIBJEMALLOC", "-");
  }

  @Test(groups = "unit")
  public void should_keep_a_jemalloc_setting_from_the_environment() {
    Map<String, String> env = new HashMap<String, String>();
    env.put("CASSANDRA_LIBJEMALLOC", "/usr/lib/libjemalloc.so.2");
    CCMBridge.disableJemallocSearch(env);
    assertThat(env).containsEntry("CASSANDRA_LIBJEMALLOC", "/usr/lib/libjemalloc.so.2");
  }

  @Test(groups = "unit")
  public void should_pass_the_jemalloc_setting_to_ccm() {
    String inherited = System.getenv("CASSANDRA_LIBJEMALLOC");
    assertThat(CCMBridge.ENVIRONMENT_MAP)
        .containsEntry("CASSANDRA_LIBJEMALLOC", inherited == null ? "-" : inherited);
  }
}
