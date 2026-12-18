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
package com.datastax.oss.driver.api.core.config;

import com.datastax.oss.driver.internal.core.clientroutes.ClientRouteAddressValidator;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import java.util.Objects;
import net.jcip.annotations.Immutable;

/**
 * Represents a client routes endpoint for cloud private-endpoint deployments (e.g. AWS PrivateLink,
 * Azure Private Link, GCP Private Service Connect).
 *
 * <p>Each endpoint corresponds to a connection ID in the {@code system.client_routes} table, with
 * an optional connection address (DNS name or IP) that overrides the {@code address} column from
 * the table for the matching connection ID.
 */
@Immutable
public final class ClientRouteProxy {

  private final String connectionId;
  private final String connectionAddrOverride;

  /**
   * Creates a new endpoint with the given connection ID and no connection address.
   *
   * @param connectionId the connection ID (must not be null).
   */
  public ClientRouteProxy(@NonNull String connectionId) {
    this(connectionId, null);
  }

  /**
   * Creates a new endpoint with the given connection ID and connection address.
   *
   * @param connectionId the connection ID (must not be null).
   * @param connectionAddrOverride the DNS name or IP address used to override the {@code address}
   *     column from the {@code system.client_routes} table for the matching {@code connection_id}
   *     (may be null). Must be a plain hostname or IP address without a port (e.g. {@code
   *     "my-cluster.example.com"} or {@code "10.0.1.5"}).
   */
  public ClientRouteProxy(@NonNull String connectionId, @Nullable String connectionAddrOverride) {
    this.connectionId = Objects.requireNonNull(connectionId, "connectionId must not be null");
    if (connectionId.trim().isEmpty()) {
      throw new IllegalArgumentException("connectionId must not be empty");
    }
    if (connectionAddrOverride != null) {
      ClientRouteAddressValidator.validate(connectionAddrOverride, "connectionAddrOverride");
    }
    this.connectionAddrOverride = connectionAddrOverride;
  }

  /** Returns the connection ID for this endpoint. */
  @NonNull
  public String getConnectionId() {
    return connectionId;
  }

  /**
   * Returns the connection address for this endpoint, or null if not specified.
   *
   * <p>This is a plain hostname or IP address (e.g. {@code "my-cluster.example.com"} or {@code
   * "10.0.1.5"}). When provided, the {@code address} column from the {@code system.client_routes}
   * table is overridden with this value for the matching {@code connection_id}.
   *
   * @deprecated use {@link ClientRouteProxy#getConnectionAddrOverride()} instead
   */
  @Nullable
  @Deprecated
  public String getConnectionAddr() {
    return connectionAddrOverride;
  }

  /**
   * Returns the connection address override for this endpoint, or null if not specified.
   *
   * <p>This is a plain hostname or IP address (e.g. {@code "my-cluster.example.com"} or {@code
   * "10.0.1.5"}). When provided, the {@code address} column from the {@code system.client_routes}
   * table is overridden with this value for the matching {@code connection_id}.
   */
  @Nullable
  public String getConnectionAddrOverride() {
    return connectionAddrOverride;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ClientRouteProxy)) {
      return false;
    }
    ClientRouteProxy that = (ClientRouteProxy) o;
    return connectionId.equals(that.connectionId)
        && Objects.equals(connectionAddrOverride, that.connectionAddrOverride);
  }

  @Override
  public int hashCode() {
    return Objects.hash(connectionId, connectionAddrOverride);
  }

  @Override
  public String toString() {
    return "ClientRouteProxy{"
        + "connectionId='"
        + connectionId
        + "'"
        + (connectionAddrOverride != null
            ? ", connectionAddrOverride='" + connectionAddrOverride + "'"
            : "")
        + "}";
  }
}
