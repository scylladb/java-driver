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
package com.datastax.oss.driver.internal.core.context.bus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datastax.oss.driver.internal.core.context.EventBus;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.junit.Before;
import org.junit.Test;

public class EventBusTest {

  private EventBus bus;
  private Map<String, ParentEvent> results;
  private ChildEvent event = new ChildEvent();

  @Before
  public void setup() {
    bus = new EventBus("test");
    results = new HashMap<>();
  }

  @Test
  public void should_notify_registered_listeners() {
    // Given
    bus.register(ChildEvent.class, (e) -> results.put("listener1", e));
    bus.register(ChildEvent.class, (e) -> results.put("listener2", e));

    // When
    bus.fire(event);

    // Then
    assertThat(results)
        .hasSize(2)
        .containsEntry("listener1", event)
        .containsEntry("listener2", event);
  }

  @Test
  public void should_notify_remaining_listeners_before_propagating_failure() {
    RuntimeException error = new IllegalStateException("notification failure");
    for (String name : new String[] {"listener1", "listener2", "listener3"}) {
      bus.register(
          ChildEvent.class,
          e -> {
            results.put(name, e);
            if (results.size() == 1) {
              throw error;
            }
          });
    }

    assertThatThrownBy(() -> bus.fire(event)).isSameAs(error);

    assertThat(results)
        .hasSize(3)
        .containsEntry("listener1", event)
        .containsEntry("listener2", event)
        .containsEntry("listener3", event);
  }

  @Test
  public void should_preserve_failures_from_multiple_listeners() {
    List<RuntimeException> errors = new ArrayList<>();
    for (String name : new String[] {"listener1", "listener2", "listener3"}) {
      bus.register(
          ChildEvent.class,
          e -> {
            RuntimeException error = new IllegalStateException(name);
            errors.add(error);
            throw error;
          });
    }

    assertThatThrownBy(() -> bus.fire(event)).isSameAs(errors.get(0));

    assertThat(errors).hasSize(3);
    assertThat(errors.get(0).getSuppressed()).containsExactly(errors.get(1), errors.get(2));
  }

  @Test
  public void should_attach_earlier_failure_to_propagating_error() {
    RuntimeException failure = new IllegalStateException("notification failure");
    Error error = new AssertionError("listener error");
    for (String name : new String[] {"listener1", "listener2", "listener3"}) {
      bus.register(
          ChildEvent.class,
          e -> {
            results.put(name, e);
            if (results.size() == 1) {
              throw failure;
            }
            throw error;
          });
    }

    assertThatThrownBy(() -> bus.fire(event)).isSameAs(error);

    assertThat(results).hasSize(2);
    assertThat(error.getSuppressed()).containsExactly(failure);
  }

  @Test
  public void should_notify_remaining_listeners_when_the_same_failure_is_thrown_again() {
    RuntimeException error = new IllegalStateException("shared notification failure");
    for (String name : new String[] {"listener1", "listener2", "listener3"}) {
      bus.register(
          ChildEvent.class,
          e -> {
            results.put(name, e);
            throw error;
          });
    }

    assertThatThrownBy(() -> bus.fire(event)).isSameAs(error);

    assertThat(results).hasSize(3);
    assertThat(error.getSuppressed()).isEmpty();
  }

  @Test
  public void should_notify_remaining_listeners_when_a_failing_listener_unregisters_itself() {
    RuntimeException error = new IllegalStateException("notification failure");
    for (String name : new String[] {"listener1", "listener2", "listener3"}) {
      bus.register(
          ChildEvent.class,
          new Consumer<ChildEvent>() {
            @Override
            public void accept(ChildEvent e) {
              results.put(name, e);
              bus.unregister(this, ChildEvent.class);
              if (results.size() == 1) {
                throw error;
              }
            }
          });
    }

    assertThatThrownBy(() -> bus.fire(event)).isSameAs(error);

    assertThat(results)
        .hasSize(3)
        .containsEntry("listener1", event)
        .containsEntry("listener2", event)
        .containsEntry("listener3", event);

    results.clear();
    bus.fire(event);
    assertThat(results).isEmpty();
  }

  @Test
  public void should_unregister_listener() {
    // Given
    Object key1 = bus.register(ChildEvent.class, (e) -> results.put("listener1", e));
    bus.register(ChildEvent.class, (e) -> results.put("listener2", e));
    bus.unregister(key1, ChildEvent.class);

    // When
    bus.fire(event);

    // Then
    assertThat(results).hasSize(1).containsEntry("listener2", event);
  }

  @Test
  public void should_use_exact_class() {
    // Given
    bus.register(ChildEvent.class, (e) -> results.put("listener1", e));
    bus.register(ParentEvent.class, (e) -> results.put("listener2", e));

    // When
    bus.fire(event);

    // Then
    assertThat(results).hasSize(1).containsEntry("listener1", event);

    // When
    results.clear();
    ParentEvent parentEvent = new ParentEvent();
    bus.fire(parentEvent);

    // Then
    assertThat(results).hasSize(1).containsEntry("listener2", parentEvent);
  }

  private static class ParentEvent {}

  private static class ChildEvent extends ParentEvent {}
}
