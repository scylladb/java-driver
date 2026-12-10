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

import static com.datastax.driver.core.DataType.list;
import static com.datastax.driver.core.DataType.text;
import static org.assertj.core.api.Assertions.assertThat;

import com.datastax.driver.core.Token.M3PToken;
import com.google.common.collect.ImmutableList;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import org.testng.annotations.Test;

public class FunctionMetadataCqlExportTest {

  private static final TypeCodec<List<String>> LIST_CODEC = TypeCodec.list(TypeCodec.varchar());

  @Test(groups = "unit")
  public void should_escape_single_quotes_in_function_body_cql() {
    KeyspaceMetadata ks =
        new KeyspaceMetadata("ks", true, Collections.<String, String>emptyMap(), false);
    ColumnDefinitions defs =
        new ColumnDefinitions(
            new ColumnDefinitions.Definition[] {
              new ColumnDefinitions.Definition("ks", "functions", "function_name", text()),
              new ColumnDefinitions.Definition("ks", "functions", "argument_names", list(text())),
              new ColumnDefinitions.Definition("ks", "functions", "argument_types", list(text())),
              new ColumnDefinitions.Definition("ks", "functions", "body", text()),
              new ColumnDefinitions.Definition(
                  "ks", "functions", "called_on_null_input", DataType.cboolean()),
              new ColumnDefinitions.Definition("ks", "functions", "language", text()),
              new ColumnDefinitions.Definition("ks", "functions", "return_type", text())
            },
            CodecRegistry.DEFAULT_INSTANCE);
    ByteBuffer emptyList =
        LIST_CODEC.serialize(Collections.<String>emptyList(), ProtocolVersion.V4);
    Row row =
        ArrayBackedRow.fromData(
            defs,
            M3PToken.FACTORY,
            ProtocolVersion.V4,
            ImmutableList.of(
                TypeCodec.varchar().serialize("quote", ProtocolVersion.V4),
                emptyList,
                emptyList,
                TypeCodec.varchar().serialize("return \"it's\";", ProtocolVersion.V4),
                TypeCodec.cboolean().serialize(true, ProtocolVersion.V4),
                TypeCodec.varchar().serialize("java", ProtocolVersion.V4),
                TypeCodec.varchar().serialize("text", ProtocolVersion.V4)));
    Cluster cluster = Cluster.builder().addContactPoint("127.0.0.1").build();
    FunctionMetadata function;
    try {
      function = FunctionMetadata.build(ks, row, VersionNumber.parse("3.0.0"), cluster);
    } finally {
      cluster.close();
    }

    assertThat(function.asCQLQuery())
        .isEqualTo(
            "CREATE FUNCTION ks.quote() CALLED ON NULL INPUT RETURNS text LANGUAGE java AS 'return \"it''s\";';");
    assertThat(function.getBody()).isEqualTo("return \"it's\";");
  }
}
