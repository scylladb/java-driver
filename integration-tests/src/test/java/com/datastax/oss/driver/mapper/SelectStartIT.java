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
package com.datastax.oss.driver.mapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.mapper.MapperContext;
import com.datastax.oss.driver.api.mapper.annotations.Computed;
import com.datastax.oss.driver.api.mapper.annotations.CqlName;
import com.datastax.oss.driver.api.mapper.annotations.Entity;
import com.datastax.oss.driver.api.mapper.annotations.PartitionKey;
import com.datastax.oss.driver.api.querybuilder.select.Select;
import com.datastax.oss.driver.categories.ParallelizableTests;
import java.util.Optional;
import org.junit.Test;
import org.junit.experimental.categories.Category;

@Category(ParallelizableTests.class)
public class SelectStartIT {

  @Test
  public void should_preserve_column_order_quoting_and_computed_aliases() {
    SelectStartIT_ProductHelper__MapperGenerated helper =
        new SelectStartIT_ProductHelper__MapperGenerated(context(true));
    Select select = helper.selectStart();
    String expected =
        "SELECT \"Key\",\"Mixed Value\",ttl(\"Mixed Value\") AS \"Expiry\" FROM ks.\"Items\"";
    assertThat(select.asCql()).isEqualTo(expected);
    assertThat(select.whereRaw("\"Key\"=:id").asCql()).isEqualTo(expected + " WHERE \"Key\"=:id");
    assertThat(select.column("extra").as("addition").asCql())
        .isEqualTo(
            "SELECT \"Key\",\"Mixed Value\",ttl(\"Mixed Value\") AS \"Expiry\","
                + "extra AS addition FROM ks.\"Items\"");
    assertThat(select.asCql()).isEqualTo(expected);
    assertThat(helper.selectStart().asCql()).isEqualTo(expected);
  }

  @Test
  public void should_use_session_keyspace_without_qualifying_the_table() {
    SelectStartIT_ProductHelper__MapperGenerated helper =
        new SelectStartIT_ProductHelper__MapperGenerated(context(false));
    assertThat(helper.selectStart().asCql())
        .isEqualTo(
            "SELECT \"Key\",\"Mixed Value\",ttl(\"Mixed Value\") AS \"Expiry\" FROM \"Items\"");
  }

  private MapperContext context(boolean explicitKeyspace) {
    MapperContext context = mock(MapperContext.class);
    CqlSession session = mock(CqlSession.class);
    when(context.getSession()).thenReturn(session);
    when(session.getName()).thenReturn("select-start-test");
    when(session.getKeyspace()).thenReturn(Optional.of(CqlIdentifier.fromCql("ks")));
    if (explicitKeyspace) {
      when(context.getKeyspaceId()).thenReturn(CqlIdentifier.fromCql("ks"));
    }
    return context;
  }

  @Entity
  @CqlName("\"Items\"")
  public static class Product {
    @PartitionKey
    @CqlName("\"Key\"")
    private int key;

    @CqlName("\"Mixed Value\"")
    private int value;

    @Computed("ttl(\"Mixed Value\")")
    @CqlName("\"Expiry\"")
    private int expiry;

    public int getKey() {
      return key;
    }

    public void setKey(int key) {
      this.key = key;
    }

    public int getValue() {
      return value;
    }

    public void setValue(int value) {
      this.value = value;
    }

    public int getExpiry() {
      return expiry;
    }

    public void setExpiry(int expiry) {
      this.expiry = expiry;
    }
  }
}
