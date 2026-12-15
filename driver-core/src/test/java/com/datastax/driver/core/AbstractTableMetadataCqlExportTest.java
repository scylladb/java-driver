/*
 * Copyright ScyllaDB, Inc.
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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.ImmutableMap;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import org.testng.annotations.Test;

public class AbstractTableMetadataCqlExportTest {

  @Test(groups = "unit")
  public void should_escape_single_quotes_in_scylla_map_extensions() {
    Map<String, ByteBuffer> extensions =
        ImmutableMap.of("scylla_tags", encode("team's", "it's", "ttl", "60"));
    TableOptionsMetadata options =
        new TableOptionsMetadata(
            rowWithOptions(
                Collections.<String, String>emptyMap(),
                Collections.<String, String>emptyMap(),
                Collections.<String, String>emptyMap(),
                extensions),
            false,
            VersionNumber.parse("3.0.0"));

    AbstractTableMetadata table = testTable(options);

    assertThat(table.asCQLQuery()).contains("scylla_tags = { 'team''s' : 'it''s', 'ttl' : 60 }");
    assertThat(table.exportAsString())
        .contains("scylla_tags = { 'team''s' : 'it''s', 'ttl' : 60 }");
  }

  @Test(groups = "unit")
  public void should_escape_single_quotes_in_standard_option_maps() {
    TableOptionsMetadata options =
        new TableOptionsMetadata(
            rowWithOptions(
                ImmutableMap.of("keys", "ALL", "note'key", "a'b"),
                ImmutableMap.of(
                    "class", "SizeTieredCompactionStrategy", "tag'k", "v'1", "min", "4"),
                ImmutableMap.of("sstable_compression", "LZ4Compressor", "c'k", "it's'ok"),
                Collections.<String, ByteBuffer>emptyMap()),
            false,
            VersionNumber.parse("3.0.0"));

    AbstractTableMetadata table = testTable(options);
    String cql = table.asCQLQuery();

    assertThat(cql).contains("caching = { 'keys' : 'ALL', 'note''key' : 'a''b' }");
    assertThat(cql)
        .contains(
            "compaction = { 'class' : 'SizeTieredCompactionStrategy', 'tag''k' : 'v''1', 'min' : 4 }");
    assertThat(cql)
        .contains(
            "compression = { 'sstable_compression' : 'LZ4Compressor', 'c''k' : 'it''s''ok' }");
  }

  private static AbstractTableMetadata testTable(TableOptionsMetadata options) {
    KeyspaceMetadata ksm =
        new KeyspaceMetadata(
            "ks", false, ImmutableMap.of("class", "SimpleStrategy", "replication_factor", "1"));
    return new AbstractTableMetadata(
        ksm,
        "tbl",
        UUID.randomUUID(),
        Collections.<ColumnMetadata>emptyList(),
        Collections.<ColumnMetadata>emptyList(),
        Collections.<String, ColumnMetadata>emptyMap(),
        options,
        Collections.<ClusteringOrder>emptyList(),
        VersionNumber.parse("3.0.0")) {
      @Override
      protected String asCQLQuery(boolean formatted) {
        StringBuilder sb = new StringBuilder("CREATE TABLE ks.tbl (k int PRIMARY KEY) ");
        return appendOptions(sb, formatted).toString();
      }
    };
  }

  private static Row rowWithOptions(
      final Map<String, String> caching,
      final Map<String, String> compaction,
      final Map<String, String> compression,
      final Map<String, ByteBuffer> extensions) {
    return (Row)
        Proxy.newProxyInstance(
            Row.class.getClassLoader(),
            new Class<?>[] {Row.class},
            new InvocationHandler() {
              @Override
              public Object invoke(Object proxy, Method method, Object[] args) {
                String name = method.getName();
                if ("getColumnDefinitions".equals(name)) {
                  return ColumnDefinitions.EMPTY;
                }
                if ("getMap".equals(name) && args != null && args.length == 3) {
                  Object key = args[0];
                  if ("caching".equals(key)) {
                    return caching;
                  }
                  if ("compaction".equals(key)) {
                    return compaction;
                  }
                  if ("compression".equals(key)) {
                    return compression;
                  }
                  if ("extensions".equals(key)) {
                    return extensions;
                  }
                  return Collections.emptyMap();
                }
                Class<?> ret = method.getReturnType();
                if (ret == boolean.class) {
                  return false;
                }
                if (ret == int.class) {
                  return 0;
                }
                if (ret == double.class) {
                  return 0.0d;
                }
                if (ret == long.class) {
                  return 0L;
                }
                return null;
              }
            });
  }

  private static ByteBuffer encode(String... keysAndValues) {
    int size = 4;
    for (String s : keysAndValues) {
      size += 4 + s.getBytes(UTF_8).length;
    }
    ByteBuffer buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    buffer.putInt(keysAndValues.length / 2);
    for (String s : keysAndValues) {
      byte[] bytes = s.getBytes(UTF_8);
      buffer.putInt(bytes.length).put(bytes);
    }
    buffer.flip();
    return buffer.order(ByteOrder.BIG_ENDIAN);
  }
}
