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

import com.datastax.oss.driver.shaded.guava.common.net.InetAddresses;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.regex.Pattern;

/** Validates a client-route hostname or IP address without resolving DNS. */
public final class ClientRouteAddressValidator {
  private static final Pattern VALID_HOSTNAME_OR_IP = Pattern.compile("^[a-zA-Z0-9._:\\[\\]-]+$");
  private static final Pattern IPV6_SCOPE = Pattern.compile("[a-zA-Z0-9_.-]+");

  private ClientRouteAddressValidator() {}

  /** Validates a table address, which may include an IPv6 scope identifier. */
  public static void validateRouteAddress(@NonNull String address, @NonNull String name) {
    if (isScopedIpv6(address)) {
      return;
    }
    validate(address, name);
  }

  private static boolean isScopedIpv6(@NonNull String address) {
    String literal = address;
    if (address.startsWith("[") && address.endsWith("]")) {
      literal = address.substring(1, address.length() - 1);
    }
    int separator = literal.indexOf('%');
    if (separator < 0 || !IPV6_SCOPE.matcher(literal.substring(separator + 1)).matches()) {
      return false;
    }
    String ip = literal.substring(0, separator);
    return ip.indexOf(':') >= 0 && InetAddresses.isInetAddress(ip);
  }

  public static void validate(@NonNull String address, @NonNull String name) {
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

  private static boolean containsPort(@NonNull String address) {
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
