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
package com.datastax.oss.driver.internal.core.type.codec.extras.vector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.VectorType;
import com.datastax.oss.driver.api.core.type.codec.ExtraTypeCodecs;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.driver.internal.core.type.DefaultVectorType;
import com.datastax.oss.driver.internal.core.type.codec.CodecTestBase;
import com.datastax.oss.protocol.internal.util.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.Before;
import org.junit.Test;

public class FloatVectorToArrayCodecTest extends CodecTestBase<float[]> {

  private static final int DIMENSIONS = 2;
  private static final float[] VECTOR = {1.0f, 2.5f};

  /**
   * Two big-endian floats, no length prefix — the same wire form {@code VectorCodecTest} pins for a
   * float vector.
   */
  private static final String VECTOR_HEX = "0x3f80000040200000";

  private static final VectorType FLOAT_VECTOR = new DefaultVectorType(DataTypes.FLOAT, DIMENSIONS);

  @Before
  public void setup() {
    codec = ExtraTypeCodecs.floatVectorToArray(DIMENSIONS);
  }

  @Test
  public void should_encode() {
    assertThat(encode(VECTOR)).isEqualTo(VECTOR_HEX);
  }

  @Test
  public void should_encode_null() {
    assertThat(encode(null)).isNull();
  }

  @Test
  public void should_decode() {
    assertThat(decode(VECTOR_HEX)).isEqualTo(VECTOR);
  }

  @Test
  public void should_return_null_when_decoding_null_buffer() {
    assertThat(codec.decode(null, ProtocolVersion.DEFAULT)).isNull();
  }

  @Test
  public void should_return_null_when_decoding_empty_buffer() {
    assertThat(codec.decode(ByteBuffer.allocate(0), ProtocolVersion.DEFAULT)).isNull();
  }

  @Test
  public void should_not_consume_the_callers_buffer() {
    ByteBuffer bytes = Bytes.fromHexString(VECTOR_HEX);

    codec.decode(bytes, ProtocolVersion.DEFAULT);

    assertThat(bytes.position()).isZero();
    assertThat(bytes.remaining()).isEqualTo(DIMENSIONS * 4);
  }

  @Test
  public void should_reject_buffer_with_fewer_elements_than_dimensions() {
    assertThatThrownBy(
            () -> codec.decode(Bytes.fromHexString("0x3f800000"), ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 8, got 4");
  }

  @Test
  public void should_reject_buffer_with_an_extra_element() {
    assertThatThrownBy(
            () ->
                codec.decode(Bytes.fromHexString(VECTOR_HEX + "41100000"), ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 8, got 12");
  }

  @Test
  public void should_reject_buffer_with_a_trailing_byte_without_consuming_it() {
    ByteBuffer bytes = Bytes.fromHexString(VECTOR_HEX + "00");

    assertThatThrownBy(() -> codec.decode(bytes, ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 8, got 9");
    assertThat(bytes.position()).isZero();
    assertThat(bytes.remaining()).isEqualTo(9);
  }

  @Test
  public void should_decode_only_the_remaining_buffer_in_protocol_byte_order() {
    ByteBuffer bytes = Bytes.fromHexString("0x00" + VECTOR_HEX.substring(2) + "00");
    bytes.position(1);
    bytes.limit(9);
    bytes.order(ByteOrder.LITTLE_ENDIAN);
    bytes.mark();

    assertThat(codec.decode(bytes, ProtocolVersion.DEFAULT)).isEqualTo(VECTOR);
    assertThat(bytes.position()).isEqualTo(1);
    assertThat(bytes.limit()).isEqualTo(9);
    assertThat(bytes.order()).isEqualTo(ByteOrder.LITTLE_ENDIAN);
    bytes.reset();
    assertThat(bytes.position()).isEqualTo(1);
  }

  @Test
  public void should_reject_truncated_element_without_consuming_buffer() {
    ByteBuffer bytes = Bytes.fromHexString("0x003f800000402000");
    bytes.position(1);

    assertThatThrownBy(() -> codec.decode(bytes, ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 8, got 7");
    assertThat(bytes.position()).isEqualTo(1);
    assertThat(bytes.remaining()).isEqualTo(7);
  }

  @Test
  public void should_compute_expected_byte_count_without_integer_overflow() {
    assertThatThrownBy(
            () ->
                ExtraTypeCodecs.floatVectorToArray(1_073_741_826)
                    .decode(Bytes.fromHexString(VECTOR_HEX), ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 4294967304, got 8");
  }

  @Test
  public void should_reject_an_array_longer_than_the_declared_dimensions() {
    assertThatThrownBy(() -> codec.encode(new float[] {1.0f, 2.5f, 9.0f}, ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_reject_an_array_shorter_than_the_declared_dimensions() {
    assertThatThrownBy(() -> codec.encode(new float[] {1.0f}, ProtocolVersion.DEFAULT))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_report_java_and_cql_types() {
    assertThat(codec.getJavaType()).isEqualTo(GenericType.of(float[].class));
    assertThat(codec.getCqlType()).isInstanceOf(VectorType.class);
    assertThat(((VectorType) codec.getCqlType()).getDimensions()).isEqualTo(DIMENSIONS);
    assertThat(((VectorType) codec.getCqlType()).getElementType()).isEqualTo(DataTypes.FLOAT);
  }

  @Test
  public void should_accept_float_array_class() {
    assertThat(codec.accepts(float[].class)).isTrue();
    assertThat(codec.accepts(double[].class)).isFalse();
    assertThat(codec.accepts(Float[].class)).isFalse();
  }

  @Test
  public void should_accept_float_array_value() {
    assertThat(codec.accepts(VECTOR)).isTrue();
    assertThat(codec.accepts(new double[] {1.0})).isFalse();
    assertThat(codec.accepts("not a vector")).isFalse();
  }

  @Test
  public void should_accept_matching_vector_type_only() {
    // The codec accepts only vectors with matching element type and dimensions.
    assertThat(codec.accepts(FLOAT_VECTOR)).isTrue();
    assertThat(codec.accepts(new DefaultVectorType(DataTypes.FLOAT, DIMENSIONS - 1))).isFalse();
    assertThat(codec.accepts(new DefaultVectorType(DataTypes.FLOAT, DIMENSIONS + 1))).isFalse();
    assertThat(codec.accepts(new DefaultVectorType(DataTypes.DOUBLE, DIMENSIONS))).isFalse();
    assertThat(codec.accepts(DataTypes.FLOAT)).isFalse();
  }

  @Test
  public void should_accept_float_array_generic_type() {
    assertThat(codec.accepts(GenericType.of(float[].class))).isTrue();
    assertThat(codec.accepts(GenericType.of(double[].class))).isFalse();
    assertThat(codec.accepts(GenericType.listOf(Float.class))).isFalse();
  }

  @Test
  public void should_throw_when_accepts_is_given_null() {
    assertThatThrownBy(() -> codec.accepts((Class<?>) null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> codec.accepts((Object) null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  public void should_format() {
    assertThat(format(VECTOR)).isEqualTo("[1.0, 2.5]");
  }

  @Test
  public void should_format_null() {
    assertThat(format(null)).isEqualTo("NULL");
  }

  @Test
  public void should_parse() {
    assertThat(parse("[1.0, 2.5]")).isEqualTo(VECTOR);
  }

  @Test
  public void should_return_null_when_parsing_null_string() {
    assertThat(parse(null)).isNull();
  }

  @Test
  public void should_return_null_when_parsing_empty_string() {
    assertThat(parse("")).isNull();
  }

  @Test
  public void should_return_null_when_parsing_the_null_literal() {
    assertThat(parse("NULL")).isNull();
    assertThat(parse("null")).isNull();
    assertThat(parse(format(null))).isNull();
  }

  @Test
  public void should_reject_an_unbracketed_literal() {
    assertThatThrownBy(() -> parse("1.0, 2.5")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> parse("[1.0, 2.5")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> parse("1.0, 2.5]")).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_reject_null_cql_type() {
    assertThatThrownBy(() -> new StubCodec(null, GenericType.of(String.class)))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("cqlType cannot be null");
  }

  @Test
  public void should_reject_null_array_type() {
    assertThatThrownBy(() -> new StubCodec(FLOAT_VECTOR, null))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("arrayType cannot be null");
  }

  @Test
  public void should_reject_a_java_type_that_is_not_an_array() {
    assertThatThrownBy(() -> new StubCodec(FLOAT_VECTOR, GenericType.of(String.class)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Expecting Java array class");
  }

  /**
   * Reaches {@link AbstractVectorToArrayCodec}'s constructor guards with a non-array element type,
   * which {@link FloatVectorToArrayCodec} cannot do because it hard-codes {@code float[]}.
   */
  private static class StubCodec extends AbstractVectorToArrayCodec<String> {

    StubCodec(VectorType cqlType, GenericType<String> javaType) {
      super(cqlType, javaType);
    }

    @NonNull
    @Override
    protected String newInstance() {
      throw new UnsupportedOperationException();
    }

    @Override
    protected int sizeOfComponentType() {
      throw new UnsupportedOperationException();
    }

    @Override
    protected void serializeElement(
        @NonNull ByteBuffer output,
        @NonNull String array,
        int index,
        @NonNull ProtocolVersion protocolVersion) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected void deserializeElement(
        @NonNull ByteBuffer input,
        @NonNull String array,
        int index,
        @NonNull ProtocolVersion protocolVersion) {
      throw new UnsupportedOperationException();
    }

    @NonNull
    @Override
    public String format(@Nullable String value) {
      throw new UnsupportedOperationException();
    }

    @Nullable
    @Override
    public String parse(@Nullable String value) {
      throw new UnsupportedOperationException();
    }
  }
}
