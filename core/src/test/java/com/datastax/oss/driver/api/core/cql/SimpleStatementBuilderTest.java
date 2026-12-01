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
package com.datastax.oss.driver.api.core.cql;

import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import org.junit.Test;

public class SimpleStatementBuilderTest {

  @Test
  public void should_preserve_keyspace_from_template() {
    CqlIdentifier keyspace = CqlIdentifier.fromInternal("Case Sensitive Keyspace");
    SimpleStatement template =
        SimpleStatement.newInstance("SELECT * FROM test").setKeyspace(keyspace);

    SimpleStatement copy = SimpleStatement.builder(template).build();

    assertThat(copy.getKeyspace()).isEqualTo(keyspace);
  }

  @Test
  public void should_copy_template_without_keyspace() {
    SimpleStatement template = SimpleStatement.newInstance("SELECT * FROM test");

    SimpleStatement copy = SimpleStatement.builder(template).build();

    assertThat(copy.getKeyspace()).isNull();
  }
}
