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
package com.datastax.oss.driver.api.core.servererrors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.metadata.Node;
import org.junit.Test;

public class CDCWriteFailureExceptionTest {

  @Test
  public void should_retain_server_message_when_copied() {
    Node coordinator = mock(Node.class);
    CDCWriteFailureException error =
        new CDCWriteFailureException(coordinator, "CDC log space is exhausted");

    assertThat(error).hasMessage("CDC log space is exhausted");
    CDCWriteFailureException copy = (CDCWriteFailureException) error.copy();
    assertThat(copy).hasMessage("CDC log space is exhausted");
    assertThat(copy.getCoordinator()).isSameAs(coordinator);
  }

  @Test
  public void should_use_default_message_without_server_message() {
    CDCWriteFailureException error = new CDCWriteFailureException(mock(Node.class));

    assertThat(error).hasMessage("Commitlog does not support CDC mutations");
  }
}
