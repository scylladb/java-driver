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
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import org.junit.Test;

public class BatchStatementBuilderTest {

  @Test
  public void should_preserve_keyspace_from_template() {
    CqlIdentifier keyspace = CqlIdentifier.fromInternal("Case Sensitive Keyspace");
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED).setKeyspace(keyspace);

    BatchStatement copy = BatchStatement.builder(template).build();

    assertThat(copy.getKeyspace()).isEqualTo(keyspace);
  }

  @Test
  public void should_copy_template_without_keyspace() {
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED);

    BatchStatement copy = BatchStatement.builder(template).build();

    assertThat(copy.getKeyspace()).isNull();
  }

  @Test
  public void should_infer_keyspace_from_replacement_statement() {
    SimpleStatement oldStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("oldks");
    SimpleStatement newStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (2)").setKeyspace("newks");
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED, oldStatement);

    BatchStatement copy =
        BatchStatement.builder(template).clearStatements().addStatement(newStatement).build();

    assertThat(copy.getKeyspace()).isEqualTo(newStatement.getKeyspace());
  }

  @Test
  public void should_not_retain_inferred_keyspace_after_clearing_statements() {
    SimpleStatement statement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("oldks");
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED, statement);

    BatchStatement copy = BatchStatement.builder(template).clearStatements().build();

    assertThat(copy.getKeyspace()).isNull();
  }

  @Test
  public void should_preserve_explicit_keyspace_after_replacing_statements() {
    SimpleStatement oldStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("oldks");
    SimpleStatement newStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (2)").setKeyspace("newks");
    BatchStatement template =
        BatchStatement.newInstance(BatchType.LOGGED, oldStatement)
            .setKeyspace(oldStatement.getKeyspace());

    BatchStatement copy =
        BatchStatement.builder(template).clearStatements().addStatement(newStatement).build();

    assertThat(copy.getKeyspace()).isEqualTo(oldStatement.getKeyspace());
  }

  @Test
  public void should_clear_template_keyspace_with_null_identifier() {
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED).setKeyspace("oldks");
    SimpleStatement statement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("newks");

    BatchStatement copy =
        BatchStatement.builder(template)
            .setKeyspace((CqlIdentifier) null)
            .addStatement(statement)
            .build();

    assertThat(copy.getKeyspace()).isEqualTo(statement.getKeyspace());
  }

  @Test
  public void should_clear_template_keyspace_with_null_string() {
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED).setKeyspace("oldks");
    SimpleStatement statement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("newks");

    BatchStatement copy =
        BatchStatement.builder(template).setKeyspace((String) null).addStatement(statement).build();

    assertThat(copy.getKeyspace()).isEqualTo(statement.getKeyspace());
  }

  @Test
  public void should_preserve_effective_keyspace_from_custom_template() {
    SimpleStatement oldStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (1)").setKeyspace("oldks");
    SimpleStatement newStatement =
        SimpleStatement.newInstance("INSERT INTO t (k) VALUES (2)").setKeyspace("newks");
    BatchStatement template = BatchStatement.newInstance(BatchType.LOGGED, oldStatement);
    BatchStatement customTemplate = mock(BatchStatement.class, delegatesTo(template));

    BatchStatement copy =
        BatchStatement.builder(customTemplate).clearStatements().addStatement(newStatement).build();

    assertThat(copy.getKeyspace()).isEqualTo(oldStatement.getKeyspace());
  }
}
