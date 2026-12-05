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
package com.datastax.oss.driver.internal.core.type.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList;
import com.datastax.oss.protocol.internal.util.Bytes;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

public class ListCodecTest extends CodecTestBase<List<Integer>> {

  @Mock private TypeCodec<Integer> elementCodec;

  @Before
  public void setup() {
    MockitoAnnotations.initMocks(this);

    when(elementCodec.getCqlType()).thenReturn(DataTypes.INT);
    when(elementCodec.getJavaType()).thenReturn(GenericType.INTEGER);
    codec = TypeCodecs.listOf(elementCodec);
  }

  @Test
  public void should_encode_null() {
    assertThat(encode(null)).isNull();
  }

  @Test
  public void should_encode_empty_list() {
    assertThat(encode(new ArrayList<>())).isEqualTo("0x00000000");
  }

  @Test
  public void should_encode_non_empty_list() {
    when(elementCodec.encode(1, ProtocolVersion.DEFAULT)).thenReturn(Bytes.fromHexString("0x01"));
    when(elementCodec.encode(2, ProtocolVersion.DEFAULT)).thenReturn(Bytes.fromHexString("0x0002"));
    when(elementCodec.encode(3, ProtocolVersion.DEFAULT))
        .thenReturn(Bytes.fromHexString("0x000003"));

    assertThat(encode(ImmutableList.of(1, 2, 3)))
        .isEqualTo(
            "0x"
                + "00000003" // number of elements
                + "0000000101" // size + contents of element 1
                + "000000020002" // size + contents of element 2
                + "00000003000003" // size + contents of element 3
            );
  }

  @Test
  public void should_encode_builtin_integers_with_correct_framing() {
    codec = TypeCodecs.listOf(TypeCodecs.INT);
    assertThat(encode(null)).isNull();
    assertThat(encode(Collections.emptyList())).isEqualTo("0x00000000");
    assertThat(encode(ImmutableList.of(Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE)))
        .isEqualTo("0x00000004000000048000000000000004ffffffff0000000400000000000000047fffffff");
  }

  @Test
  public void should_match_generic_integer_encoding_for_large_lists() {
    TypeCodec<List<Integer>> generic = TypeCodecs.listOf(new IntCodec() {});
    TypeCodec<List<Integer>> builtin = TypeCodecs.listOf(TypeCodecs.INT);
    List<Integer> values = new ArrayList<>();
    for (int i = 0; i < 4096; i++) {
      values.add(i * 7919);
    }
    ByteBuffer encoded = builtin.encode(values, ProtocolVersion.DEFAULT);
    assertThat(encoded).isEqualTo(generic.encode(values, ProtocolVersion.DEFAULT));
    assertThat(builtin.decode(encoded, ProtocolVersion.DEFAULT)).isEqualTo(values);
  }

  @Test
  public void should_reject_integer_list_with_shorter_iteration_snapshot() {
    codec = TypeCodecs.listOf(TypeCodecs.INT);
    List<Integer> values =
        new CopyOnWriteArrayList<Integer>(Arrays.asList(1, 2)) {
          @Override
          public Iterator<Integer> iterator() {
            remove(0);
            return super.iterator();
          }
        };
    assertThatThrownBy(() -> encode(values)).isInstanceOf(NullPointerException.class);
  }

  @Test
  public void should_reject_null_builtin_integer_elements() {
    codec = TypeCodecs.listOf(TypeCodecs.INT);
    assertThatThrownBy(() -> encode(Arrays.asList(1, null)))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("Collection elements cannot be null");
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void should_translate_invalid_builtin_integer_element_type() {
    TypeCodec raw = TypeCodecs.listOf(TypeCodecs.INT);
    assertThatThrownBy(() -> raw.encode(ImmutableList.of(1, "invalid"), ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid type for element: class java.lang.String");
  }

  @Test
  public void should_preserve_integer_subclass_encoding() {
    codec =
        TypeCodecs.listOf(
            new IntCodec() {
              @Override
              public ByteBuffer encodePrimitive(int value, ProtocolVersion protocolVersion) {
                return ByteBuffer.wrap(new byte[] {(byte) value});
              }
            });
    assertThat(encode(ImmutableList.of(1, 2))).isEqualTo("0x0000000200000001010000000102");
  }

  @Test
  public void should_reject_null_encoding_from_integer_subclass() {
    codec =
        TypeCodecs.listOf(
            new IntCodec() {
              @Override
              public ByteBuffer encodePrimitive(int value, ProtocolVersion protocolVersion) {
                return null;
              }
            });
    assertThatThrownBy(() -> encode(ImmutableList.of(1)))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("Collection elements cannot encode to CQL NULL");
  }

  @Test
  public void should_decode_null_as_empty_list() {
    assertThat(decode(null)).isEmpty();
  }

  @Test
  public void should_decode_empty_list() {
    assertThat(decode("0x00000000")).isEmpty();
  }

  @Test
  public void should_decode_non_empty_list() {
    when(elementCodec.decode(Bytes.fromHexString("0x01"), ProtocolVersion.DEFAULT)).thenReturn(1);
    when(elementCodec.decode(Bytes.fromHexString("0x0002"), ProtocolVersion.DEFAULT)).thenReturn(2);
    when(elementCodec.decode(Bytes.fromHexString("0x000003"), ProtocolVersion.DEFAULT))
        .thenReturn(3);

    assertThat(decode("0x" + "00000003" + "0000000101" + "000000020002" + "00000003000003"))
        .containsExactly(1, 2, 3);
  }

  @Test
  public void should_decode_list_with_null_elements() {
    when(elementCodec.decode(Bytes.fromHexString("0x0002"), ProtocolVersion.DEFAULT)).thenReturn(2);
    assertThat(
            decode(
                "0x"
                    + "00000002" // number of elements
                    + "FFFFFFFF" // size of element 1 (-1 for null)
                    + "00000002" // size of element 2
                    + "0002" // contents of element 2
                ))
        .containsExactly(null, 2);
  }

  @Test
  public void should_format_null_list() {
    assertThat(format(null)).isEqualTo("NULL");
  }

  @Test
  public void should_format_empty_list() {
    assertThat(format(new ArrayList<>())).isEqualTo("[]");
  }

  @Test
  public void should_format_non_empty_list() {
    when(elementCodec.format(1)).thenReturn("a");
    when(elementCodec.format(2)).thenReturn("b");
    when(elementCodec.format(3)).thenReturn("c");

    assertThat(format(ImmutableList.of(1, 2, 3))).isEqualTo("[a,b,c]");
  }

  @Test
  public void should_parse_null_or_empty_string() {
    assertThat(parse(null)).isNull();
    assertThat(parse("")).isNull();
  }

  @Test
  public void should_parse_empty_list() {
    assertThat(parse("[]")).isEmpty();
  }

  @Test
  public void should_parse_non_empty_list() {
    when(elementCodec.parse("a")).thenReturn(1);
    when(elementCodec.parse("b")).thenReturn(2);
    when(elementCodec.parse("c")).thenReturn(3);

    assertThat(parse("[a,b,c]")).containsExactly(1, 2, 3);
  }

  @Test(expected = IllegalArgumentException.class)
  public void should_fail_to_parse_malformed_list() {
    parse("not a list");
  }
}
