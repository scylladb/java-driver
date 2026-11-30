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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.DefaultProtocolVersion;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import java.nio.ByteBuffer;
import java.util.Collections;
import org.junit.Test;

public class BoundStatementBuilderTest {

  @Test
  public void should_keep_each_built_statements_values_when_reusing_builder() {
    BoundStatementBuilder builder = newBuilder();
    ByteBuffer firstValue = ByteBuffer.wrap(new byte[] {1});
    ByteBuffer secondValue = ByteBuffer.wrap(new byte[] {2});
    ByteBuffer thirdValue = ByteBuffer.wrap(new byte[] {3});

    BoundStatement first = builder.setBytesUnsafe(0, firstValue).build();
    BoundStatement second = builder.setBytesUnsafe(0, secondValue).build();
    builder.setBytesUnsafe(0, thirdValue);

    assertThat(first.getBytesUnsafe(0)).isEqualTo(firstValue);
    assertThat(second.getBytesUnsafe(0)).isEqualTo(secondValue);
    assertThat(builder.build().getBytesUnsafe(0)).isEqualTo(thirdValue);
  }

  @Test
  public void should_keep_built_null_values_when_reusing_builder() {
    BoundStatementBuilder builder = newBuilder();
    ByteBuffer value = ByteBuffer.wrap(new byte[] {1});

    BoundStatement withValue = builder.setBytesUnsafe(0, value).build();
    BoundStatement withNull = builder.setToNull(0).build();
    builder.setBytesUnsafe(0, value);

    assertThat(withNull.isNull(0)).isTrue();
    assertThat(withValue.getBytesUnsafe(0)).isEqualTo(value);
  }

  @Test
  public void should_preserve_unsafe_buffer_references_in_built_statement() {
    BoundStatementBuilder builder = newBuilder();
    ByteBuffer value = ByteBuffer.wrap(new byte[] {1});

    BoundStatement statement = builder.setBytesUnsafe(0, value).build();

    assertThat(statement.getBytesUnsafe(0)).isSameAs(value);
  }

  private BoundStatementBuilder newBuilder() {
    PreparedStatement preparedStatement = mock(PreparedStatement.class);
    ColumnDefinitions variableDefinitions = mock(ColumnDefinitions.class);
    when(variableDefinitions.size()).thenReturn(1);
    return new BoundStatementBuilder(
        preparedStatement,
        variableDefinitions,
        new ByteBuffer[1],
        null,
        null,
        null,
        null,
        null,
        Collections.emptyMap(),
        null,
        false,
        Statement.NO_DEFAULT_TIMESTAMP,
        null,
        Integer.MIN_VALUE,
        null,
        null,
        null,
        CodecRegistry.DEFAULT,
        DefaultProtocolVersion.DEFAULT,
        null);
  }
}
