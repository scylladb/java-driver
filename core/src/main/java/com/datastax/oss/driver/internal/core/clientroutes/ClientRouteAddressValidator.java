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
package com.datastax.oss.driver.internal.core.clientroutes;

import java.util.regex.Pattern;

/** Validates a client-route hostname or IP address without resolving DNS. */
public final class ClientRouteAddressValidator {
  private static final Pattern VALID_HOSTNAME_OR_IP = Pattern.compile("^[a-zA-Z0-9._:\\[\\]-]+$");

  private ClientRouteAddressValidator() {}

  public static void validate(String address, String name) {
    if (address.trim().isEmpty()) {
      throw new IllegalArgumentException(name + " must not be empty or blank when non-null");
    }
    if (containsPort(address)) {
      throw new IllegalArgumentException(
          name + " must be a plain hostname or IP address without a port, got: " + address);
    }
    if (!VALID_HOSTNAME_OR_IP.matcher(address).matches()) {
      throw new IllegalArgumentException(
          name
              + " contains invalid characters "
              + "(expected hostname or IP address with only alphanumeric characters, "
              + "dots, hyphens, underscores, colons, or brackets): "
              + address);
    }
  }

  private static boolean containsPort(String address) {
    if (address.startsWith("[")) {
      int closeBracket = address.indexOf(']');
      return closeBracket > 0
          && closeBracket + 1 < address.length()
          && address.charAt(closeBracket + 1) == ':';
    }
    int colonIndex = address.lastIndexOf(':');
    return colonIndex == 0 || (colonIndex > 0 && address.indexOf(':') == colonIndex);
  }
}
