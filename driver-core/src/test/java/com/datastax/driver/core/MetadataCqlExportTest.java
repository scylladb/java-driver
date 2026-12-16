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

import static com.datastax.driver.core.DataType.map;
import static com.datastax.driver.core.DataType.text;
import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.driver.core.Token.M3PToken;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class MetadataCqlExportTest {

  private static final TypeCodec<Map<String, String>> MAP_CODEC =
      TypeCodec.map(TypeCodec.varchar(), TypeCodec.varchar());

  @Test(groups = "unit")
  public void should_escape_single_quotes_in_custom_index_cql() {
    KeyspaceMetadata ks =
        new KeyspaceMetadata("ks", true, Collections.<String, String>emptyMap(), true);
    ColumnDefinitions tableDefs =
        new ColumnDefinitions(
            new ColumnDefinitions.Definition[] {
              new ColumnDefinitions.Definition("ks", "tables", "table_name", text())
            },
            CodecRegistry.DEFAULT_INSTANCE);
    Row tableRow =
        ArrayBackedRow.fromData(
            tableDefs,
            M3PToken.FACTORY,
            ProtocolVersion.V4,
            ImmutableList.of(TypeCodec.varchar().serialize("tbl", ProtocolVersion.V4)));
    Cluster cluster = Cluster.builder().addContactPoint("127.0.0.1").build();
    TableMetadata table;
    try {
      table =
          TableMetadata.build(
              ks,
              tableRow,
              Collections.<String, ColumnMetadata.Raw>emptyMap(),
              Collections.<Row>emptyList(),
              "table_name",
              VersionNumber.parse("3.0.0"),
              cluster);
    } finally {
      cluster.close();
    }

    ColumnDefinitions indexDefs =
        new ColumnDefinitions(
            new ColumnDefinitions.Definition[] {
              new ColumnDefinitions.Definition("ks", "indexes", IndexMetadata.NAME, text()),
              new ColumnDefinitions.Definition("ks", "indexes", IndexMetadata.KIND, text()),
              new ColumnDefinitions.Definition(
                  "ks", "indexes", IndexMetadata.OPTIONS, map(text(), text()))
            },
            CodecRegistry.DEFAULT_INSTANCE);

    Map<String, String> options = new LinkedHashMap<String, String>();
    options.put(IndexMetadata.TARGET_OPTION_NAME, "col");
    options.put(IndexMetadata.CUSTOM_INDEX_OPTION_NAME, "com.example.My'Index");
    options.put("opt'key", "val'ue");

    List<ByteBuffer> data =
        ImmutableList.of(
            TypeCodec.varchar().serialize("idx", ProtocolVersion.V4),
            TypeCodec.varchar().serialize("CUSTOM", ProtocolVersion.V4),
            MAP_CODEC.serialize(options, ProtocolVersion.V4));
    Row indexRow = ArrayBackedRow.fromData(indexDefs, M3PToken.FACTORY, ProtocolVersion.V4, data);

    IndexMetadata index = IndexMetadata.fromRow(table, indexRow);
    assertThat(index.asCQLQuery())
        .isEqualTo(
            "CREATE CUSTOM INDEX idx ON ks.tbl (col) USING 'com.example.My''Index' WITH OPTIONS = {'opt''key' : 'val''ue'};");
  }

  @Test(groups = "unit")
  public void should_escape_single_quotes_in_keyspace_replication_cql() {
    Map<String, String> replication =
        ImmutableMap.of(
            "class", "org.apache.cassandra.locator.Custom'Strategy",
            "dc'1", "3'a");

    KeyspaceMetadata ks = new KeyspaceMetadata("ks", true, replication, false);
    assertThat(ks.asCQLQuery())
        .isEqualTo(
            "CREATE KEYSPACE ks WITH REPLICATION = { 'class' : 'org.apache.cassandra.locator.Custom''Strategy', 'dc''1': '3''a' } AND DURABLE_WRITES = true;");
  }

  @Test(groups = "unit")
  public void should_preserve_null_replication_class_in_virtual_keyspace_cql() {
    KeyspaceMetadata ks =
        new KeyspaceMetadata("system_views", false, Collections.<String, String>emptyMap(), true);
    assertThat(ks.asCQLQuery())
        .isEqualTo(
            "/* VIRTUAL KEYSPACE system_views WITH REPLICATION = { 'class' : 'null' } AND DURABLE_WRITES = false;*/");
  }
}
