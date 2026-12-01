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
package com.datastax.oss.driver.internal.core.cql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collections;
import org.junit.Test;

public class DefaultPagingStateTest {

  private static final String QUERY = "SELECT * FROM test WHERE k = ?";
  private static final ByteBuffer RAW_STATE = ByteBuffer.wrap(new byte[] {1, 2, 3});

  @Test
  public void should_round_trip_null_bound_value() {
    assertRoundTrip(boundStatement((ByteBuffer) null));
  }

  @Test
  public void should_round_trip_null_positional_value() {
    assertRoundTrip(SimpleStatement.newInstance(QUERY, (Object) null));
  }

  @Test
  public void should_round_trip_null_named_value() {
    assertRoundTrip(SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", null)));
  }

  @Test
  public void should_distinguish_null_from_unset_empty_and_ordinary_bound_values() {
    DefaultPagingState state = state(boundStatement((ByteBuffer) null));
    assertThat(state.matches(boundStatement(ProtocolConstants.UNSET_VALUE))).isFalse();
    assertThat(state.matches(boundStatement(ByteBuffer.allocate(0)))).isFalse();
    assertThat(state.matches(boundStatement(ByteBuffer.wrap(new byte[] {42})))).isFalse();
  }

  @Test
  public void should_distinguish_null_from_empty_and_ordinary_simple_values() {
    DefaultPagingState positional = state(SimpleStatement.newInstance(QUERY, (Object) null));
    assertThat(positional.matches(SimpleStatement.newInstance(QUERY, ""))).isFalse();
    assertThat(positional.matches(SimpleStatement.newInstance(QUERY, "value"))).isFalse();
    DefaultPagingState named =
        state(SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", null)));
    assertThat(named.matches(SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", ""))))
        .isFalse();
    assertThat(
            named.matches(
                SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", "value"))))
        .isFalse();
  }

  @Test
  public void should_hash_null_consistently_across_statement_types() {
    byte[] bound = state(boundStatement((ByteBuffer) null)).toBytes();
    assertThat(state(SimpleStatement.newInstance(QUERY, (Object) null)).toBytes()).isEqualTo(bound);
    assertThat(
            state(SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", null)))
                .toBytes())
        .isEqualTo(bound);
  }

  @Test
  public void should_distinguish_null_from_all_ones_bound_value() {
    Statement<?> nullStatement = boundStatement((ByteBuffer) null);
    Statement<?> allOnesStatement = boundStatement(ByteBuffer.wrap(new byte[] {-1, -1, -1, -1}));
    assertThat(state(nullStatement).matches(allOnesStatement)).isFalse();
    assertThat(state(allOnesStatement).matches(nullStatement)).isFalse();
  }

  @Test
  public void should_reject_paging_state_from_null_for_negative_one_simple_values() {
    SimpleStatement nullStatement = SimpleStatement.newInstance(QUERY, (Object) null);
    SimpleStatement negativeOneStatement = SimpleStatement.newInstance(QUERY, -1);
    assertThat(state(nullStatement).matches(negativeOneStatement)).isFalse();
    assertThat(state(negativeOneStatement).matches(nullStatement)).isFalse();
    assertThatThrownBy(() -> negativeOneStatement.setPagingState(state(nullStatement)))
        .isInstanceOf(IllegalArgumentException.class);
    SimpleStatement namedNull =
        SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", null));
    SimpleStatement namedNegativeOne =
        SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", -1));
    assertThat(state(namedNull).matches(namedNegativeOne)).isFalse();
    assertThat(state(namedNegativeOne).matches(namedNull)).isFalse();
    assertThatThrownBy(() -> namedNegativeOne.setPagingState(state(namedNull)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void should_distinguish_two_nulls_from_negative_one_bigint() {
    assertThat(
            state(boundStatement(null, null))
                .matches(
                    boundStatement(ByteBuffer.wrap(new byte[] {-1, -1, -1, -1, -1, -1, -1, -1}))))
        .isFalse();
    assertThat(
            state(SimpleStatement.newInstance(QUERY, null, null))
                .matches(SimpleStatement.newInstance(QUERY, -1L)))
        .isFalse();
    assertThat(
            state(SimpleStatement.newInstance(QUERY, -1L))
                .matches(SimpleStatement.newInstance(QUERY, null, null)))
        .isFalse();
  }

  @Test
  public void should_preserve_null_positions_among_empty_and_ordinary_values() {
    ByteBuffer empty = ByteBuffer.allocate(0);
    ByteBuffer value = ByteBuffer.wrap(new byte[] {42});
    Statement<?> nullFirst = boundStatement(null, empty, value);
    Statement<?> nullSecond = boundStatement(empty, null, value);
    Statement<?> nullLast = boundStatement(empty, value, null);
    assertRoundTrip(nullFirst);
    assertRoundTrip(nullSecond);
    assertRoundTrip(nullLast);
    assertThat(state(nullFirst).matches(nullSecond)).isFalse();
    assertThat(state(nullSecond).matches(nullLast)).isFalse();
    assertThat(state(nullLast).matches(nullFirst)).isFalse();
    assertThat(state(SimpleStatement.newInstance(QUERY, null, "", "*")).toBytes())
        .isEqualTo(state(nullFirst).toBytes());
    assertThat(state(SimpleStatement.newInstance(QUERY, "", null, "*")).toBytes())
        .isEqualTo(state(nullSecond).toBytes());
  }

  @Test
  public void should_round_trip_null_bitmap_spanning_multiple_bytes() {
    ByteBuffer[] first = new ByteBuffer[10];
    Arrays.fill(first, ByteBuffer.allocate(0));
    first[0] = null;
    first[8] = null;
    ByteBuffer[] second = first.clone();
    second[8] = ByteBuffer.allocate(0);
    second[9] = null;
    assertRoundTrip(boundStatement(first));
    assertRoundTrip(boundStatement(second));
    assertThat(state(boundStatement(first)).matches(boundStatement(second))).isFalse();
  }

  @Test
  public void should_match_previously_serialized_non_null_state() {
    // Known legacy query/values/raw-state checksum, before null metadata was supported.
    DefaultPagingState legacy =
        DefaultPagingState.fromString("00030010010203c0c5e169c536c9b330295d6ad87ff5b20005");
    assertThat(legacy.matches(boundStatement(ByteBuffer.wrap(new byte[] {42, 43})))).isTrue();
    assertThat(state(boundStatement(ByteBuffer.wrap(new byte[] {42, 43}))).toBytes())
        .isEqualTo(legacy.toBytes());
  }

  @Test
  public void should_keep_empty_non_null_states_compatible() {
    Statement<?> noValues = boundStatement();
    Statement<?> emptyValues =
        boundStatement(ByteBuffer.allocate(0), ProtocolConstants.UNSET_VALUE);
    assertRoundTrip(noValues);
    assertRoundTrip(emptyValues);
    assertThat(ByteBuffer.wrap(state(noValues).toBytes()).getShort(2)).isEqualTo((short) 16);
    assertThat(state(emptyValues).toBytes()).isEqualTo(state(noValues).toBytes());
  }

  @Test
  public void should_apply_nullable_safe_state_as_original_raw_state() {
    SimpleStatement statement = SimpleStatement.newInstance(QUERY, (Object) null);
    DefaultPagingState state = state(statement);
    assertThat(state.getRawPagingState()).isSameAs(RAW_STATE);
    assertThat(statement.setPagingState(state).getPagingState()).isSameAs(RAW_STATE);
    DefaultPagingState deserialized = DefaultPagingState.fromBytes(state.toBytes());
    assertThat(statement.setPagingState(deserialized).getPagingState()).isEqualTo(RAW_STATE);
  }

  @Test
  public void should_fit_null_bitmap_for_maximum_protocol_value_count() {
    // Values.writePositionalValues encodes the count in an unsigned short.
    ByteBuffer[] values = new ByteBuffer[65535];
    Arrays.fill(values, ByteBuffer.allocate(0));
    values[values.length - 1] = null;
    DefaultPagingState state = state(boundStatement(values));
    assertThat(ByteBuffer.wrap(state.toBytes()).getShort(2)).isEqualTo((short) (16 + 8192));
    assertRoundTrip(boundStatement(values));
  }

  @Test
  public void should_preserve_existing_hashes_and_buffer_positions() throws Exception {
    ByteBuffer value = ByteBuffer.wrap(new byte[] {0, 42, 43});
    value.position(1);
    ByteBuffer raw = RAW_STATE.duplicate();
    raw.position(1);
    Statement<?> statement =
        boundStatement(value, ProtocolConstants.UNSET_VALUE, ByteBuffer.allocate(0));
    DefaultPagingState state = new DefaultPagingState(raw, statement, AttachmentPoint.NONE);
    MessageDigest digest = MessageDigest.getInstance("MD5");
    digest.update(QUERY.getBytes(Charset.defaultCharset()));
    digest.update(value.duplicate());
    digest.update(raw.duplicate());
    byte[] expected =
        ByteBuffer.allocate(raw.remaining() + 22)
            .putShort((short) raw.remaining())
            .putShort((short) 16)
            .put(raw.duplicate())
            .put(digest.digest())
            .putShort((short) AttachmentPoint.NONE.getProtocolVersion().getCode())
            .array();
    assertThat(state.toBytes()).isEqualTo(expected);
    assertThat(DefaultPagingState.fromBytes(expected).matches(statement)).isTrue();
    assertThat(value.position()).isEqualTo(1);
    assertThat(raw.position()).isEqualTo(1);
    assertThat(state(SimpleStatement.newInstance(QUERY, "*+")).toBytes())
        .isEqualTo(state(boundStatement(ByteBuffer.wrap(new byte[] {42, 43}))).toBytes());
    assertThat(
            state(SimpleStatement.newInstance(QUERY, Collections.singletonMap("k", "*+")))
                .toBytes())
        .isEqualTo(state(boundStatement(ByteBuffer.wrap(new byte[] {42, 43}))).toBytes());
  }

  private void assertRoundTrip(Statement<?> statement) {
    DefaultPagingState state = state(statement);
    assertThat(state.matches(statement)).isTrue();
    assertThat(DefaultPagingState.fromBytes(state.toBytes()).matches(statement)).isTrue();
    assertThat(DefaultPagingState.fromString(state.toString()).matches(statement)).isTrue();
  }

  private DefaultPagingState state(Statement<?> statement) {
    return new DefaultPagingState(RAW_STATE, statement, AttachmentPoint.NONE);
  }

  private BoundStatement boundStatement(ByteBuffer... values) {
    BoundStatement statement = mock(BoundStatement.class);
    PreparedStatement prepared = mock(PreparedStatement.class);
    when(statement.getPreparedStatement()).thenReturn(prepared);
    when(prepared.getQuery()).thenReturn(QUERY);
    when(statement.getValues()).thenReturn(Arrays.asList(values));
    return statement;
  }
}
