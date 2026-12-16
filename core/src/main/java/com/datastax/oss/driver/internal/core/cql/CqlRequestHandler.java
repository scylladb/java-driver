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

/*
 * Copyright (C) 2020 ScyllaDB
 *
 * Modified by ScyllaDB
 */
package com.datastax.oss.driver.internal.core.cql;

import static com.datastax.oss.driver.api.core.DriverTimeoutException.UNAVAILABLE;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.DriverTimeoutException.NodeDiagnostics;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.RequestThrottlingException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.connection.FrameTooLongException;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.metadata.Tablet;
import com.datastax.oss.driver.api.core.metadata.TabletMap;
import com.datastax.oss.driver.api.core.metadata.TokenMap;
import com.datastax.oss.driver.api.core.metadata.token.Partitioner;
import com.datastax.oss.driver.api.core.metadata.token.Token;
import com.datastax.oss.driver.api.core.metrics.DefaultNodeMetric;
import com.datastax.oss.driver.api.core.metrics.DefaultSessionMetric;
import com.datastax.oss.driver.api.core.retry.RetryDecision;
import com.datastax.oss.driver.api.core.retry.RetryPolicy;
import com.datastax.oss.driver.api.core.retry.RetryVerdict;
import com.datastax.oss.driver.api.core.servererrors.BootstrappingException;
import com.datastax.oss.driver.api.core.servererrors.CoordinatorException;
import com.datastax.oss.driver.api.core.servererrors.FunctionFailureException;
import com.datastax.oss.driver.api.core.servererrors.ProtocolError;
import com.datastax.oss.driver.api.core.servererrors.QueryValidationException;
import com.datastax.oss.driver.api.core.servererrors.ReadTimeoutException;
import com.datastax.oss.driver.api.core.servererrors.UnavailableException;
import com.datastax.oss.driver.api.core.servererrors.WriteTimeoutException;
import com.datastax.oss.driver.api.core.session.throttling.RequestThrottler;
import com.datastax.oss.driver.api.core.session.throttling.Throttled;
import com.datastax.oss.driver.api.core.tracker.RequestIdGenerator;
import com.datastax.oss.driver.api.core.tracker.RequestTracker;
import com.datastax.oss.driver.internal.core.adminrequest.ThrottledAdminRequestHandler;
import com.datastax.oss.driver.internal.core.adminrequest.UnexpectedResponseException;
import com.datastax.oss.driver.internal.core.channel.DriverChannel;
import com.datastax.oss.driver.internal.core.channel.ResponseCallback;
import com.datastax.oss.driver.internal.core.context.InternalDriverContext;
import com.datastax.oss.driver.internal.core.metadata.DefaultNode;
import com.datastax.oss.driver.internal.core.metadata.token.DefaultTokenMap;
import com.datastax.oss.driver.internal.core.metadata.token.TokenLong64;
import com.datastax.oss.driver.internal.core.metrics.NodeMetricUpdater;
import com.datastax.oss.driver.internal.core.metrics.SessionMetricUpdater;
import com.datastax.oss.driver.internal.core.pool.ChannelPool;
import com.datastax.oss.driver.internal.core.protocol.TabletInfo;
import com.datastax.oss.driver.internal.core.session.DefaultSession;
import com.datastax.oss.driver.internal.core.session.RepreparePayload;
import com.datastax.oss.driver.internal.core.session.throttling.RateLimitingRequestThrottler;
import com.datastax.oss.driver.internal.core.tracker.NoopRequestTracker;
import com.datastax.oss.driver.internal.core.tracker.RequestLogger;
import com.datastax.oss.driver.internal.core.util.Loggers;
import com.datastax.oss.driver.internal.core.util.collection.SimpleQueryPlan;
import com.datastax.oss.driver.shaded.guava.common.base.Joiner;
import com.datastax.oss.protocol.internal.Frame;
import com.datastax.oss.protocol.internal.Message;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.datastax.oss.protocol.internal.request.Prepare;
import com.datastax.oss.protocol.internal.response.Error;
import com.datastax.oss.protocol.internal.response.Result;
import com.datastax.oss.protocol.internal.response.error.Unprepared;
import com.datastax.oss.protocol.internal.response.result.Rows;
import com.datastax.oss.protocol.internal.response.result.SchemaChange;
import com.datastax.oss.protocol.internal.response.result.SetKeyspace;
import com.datastax.oss.protocol.internal.response.result.Void;
import com.datastax.oss.protocol.internal.util.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import edu.umd.cs.findbugs.annotations.Nullable;
import io.netty.handler.codec.EncoderException;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.jcip.annotations.ThreadSafe;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ThreadSafe
public class CqlRequestHandler implements Throttled {

  private static final Logger LOG = LoggerFactory.getLogger(CqlRequestHandler.class);
  private static final long NANOTIME_NOT_MEASURED_YET = -1;

  private final long startTimeNanos;
  private final String handlerLogPrefix;
  private final Statement<?> initialStatement;
  private final DefaultSession session;
  private final CqlIdentifier keyspace;
  private final InternalDriverContext context;
  protected final CompletableFuture<AsyncResultSet> result;
  private final Timer timer;
  /**
   * How many speculative executions are currently running (including the initial execution). We
   * track this in order to know when to fail the request if all executions have reached the end of
   * the query plan.
   */
  private final AtomicInteger activeExecutionsCount;
  /**
   * How many speculative executions have started (excluding the initial execution), whether they
   * have completed or not. We track this in order to fill {@link
   * ExecutionInfo#getSpeculativeExecutionCount()}.
   */
  private final AtomicInteger startedSpeculativeExecutionsCount;

  volatile Timeout scheduledTimeout;
  final List<Timeout> scheduledExecutions;
  private final List<NodeResponseCallback> inFlightCallbacks;
  private final RequestThrottler throttler;
  private final RequestTracker requestTracker;
  private final Optional<RequestIdGenerator> requestIdGenerator;
  private final SessionMetricUpdater sessionMetricUpdater;
  private final DriverExecutionProfile executionProfile;
  private volatile boolean admitted;
  private final AtomicBoolean registrationComplete = new AtomicBoolean();
  private final AtomicBoolean throttlerReleased = new AtomicBoolean();

  // The errors on the nodes that were already tried (lazily initialized on the first error).
  // We don't use a map because nodes can appear multiple times.
  private volatile List<Map.Entry<Node, Throwable>> errors;

  private final Joiner logPrefixJoiner = Joiner.on('|');
  private final String sessionName;
  private final String sessionRequestId;

  protected CqlRequestHandler(
      Statement<?> statement,
      DefaultSession session,
      InternalDriverContext context,
      String sessionName) {

    this.startTimeNanos = System.nanoTime();
    this.requestIdGenerator = context.getRequestIdGenerator();
    this.sessionName = sessionName;
    this.sessionRequestId =
        this.requestIdGenerator
            .map(RequestIdGenerator::getSessionRequestId)
            .orElse(Integer.toString(this.hashCode()));
    this.handlerLogPrefix = logPrefixJoiner.join(sessionName, sessionRequestId);
    LOG.trace("[{}] Creating new handler for request {}", handlerLogPrefix, statement);

    this.initialStatement = statement;
    this.session = session;
    this.keyspace = session.getKeyspace().orElse(null);
    this.context = context;
    this.throttler = context.getRequestThrottler();
    this.result = new CompletableFuture<>();
    this.result.exceptionally(
        t -> {
          try {
            if (t instanceof CancellationException) {
              cancelScheduledTasks();
              releaseThrottler(t);
            }
          } catch (Throwable t2) {
            Loggers.warnWithException(LOG, "[{}] Uncaught exception", handlerLogPrefix, t2);
          }
          return null;
        });

    this.activeExecutionsCount = new AtomicInteger(1);
    this.startedSpeculativeExecutionsCount = new AtomicInteger(0);
    this.scheduledExecutions = new CopyOnWriteArrayList<>();
    this.inFlightCallbacks = new CopyOnWriteArrayList<>();

    this.requestTracker = context.getRequestTracker();
    this.sessionMetricUpdater = session.getMetricUpdater();

    this.timer = context.getNettyOptions().getTimer();
    this.executionProfile = Conversions.resolveExecutionProfile(initialStatement, context);
    Duration timeout = Conversions.resolveRequestTimeout(statement, executionProfile);
    this.scheduledTimeout = scheduleTimeout(timeout);
    if (!result.isDone()) {
      try {
        this.throttler.register(this);
        registrationComplete.set(true);
      } catch (Throwable t) {
        if (admitted) {
          setFinalError(initialStatement, t, null, -1);
        } else {
          // Registration failed before admission, so there is no throttler permit to release.
          setFinalErrorWithoutThrottlerRelease(initialStatement, t, null, -1);
          // Another thread may have dequeued and admitted this request while register() was
          // throwing; the admission then transferred a permit to this request after all.
          if (admitted) {
            releaseThrottlerForCompletedResult();
          }
        }
        if (t instanceof java.lang.Error) {
          throw (java.lang.Error) t;
        }
      }
      // The timeout can fire while register() is still deciding whether to admit or enqueue the
      // request. Once registration returns, finish any release that had to be deferred until the
      // throttler was known to own the request.
      if (result.isDone()) {
        releaseThrottlerForCompletedResult();
      }
    }
  }

  @Override
  public void onThrottleReady(boolean wasDelayed) {
    admitted = true;
    if (result.isDone()) {
      releaseThrottlerForCompletedResult();
      return;
    }
    try {
      if (wasDelayed
          // avoid call to nanoTime() if metric is disabled:
          && sessionMetricUpdater.isEnabled(
              DefaultSessionMetric.THROTTLING_DELAY, executionProfile.getName())) {
        sessionMetricUpdater.updateTimer(
            DefaultSessionMetric.THROTTLING_DELAY,
            executionProfile.getName(),
            System.nanoTime() - startTimeNanos,
            TimeUnit.NANOSECONDS);
      }
      Queue<Node> queryPlan;
      if (this.initialStatement.getNode() != null) {
        queryPlan = new SimpleQueryPlan(this.initialStatement.getNode());
      } else {
        queryPlan =
            context
                .getLoadBalancingPolicyWrapper()
                .newQueryPlan(initialStatement, executionProfile.getName(), session);
      }

      sendRequest(initialStatement, null, queryPlan, 0, 0, true);
      // A timeout or cancellation already releases through setFinalError(), because admitted is set
      // above. What is left is the constructor's setFinalErrorWithoutThrottlerRelease() in the
      // foreign-Error race: an admitted request still owns a permit then, so finish the release
      // here; the helper is idempotent through throttlerReleased.
      if (result.isDone()) {
        releaseThrottlerForCompletedResult();
      }
    } catch (Throwable t) {
      // Throttlers invoke this callback synchronously after admitting the request. Contain setup
      // failures so the normal terminal path releases the permit and scheduled work. Ordinary
      // exceptions must not interrupt the unrelated request whose completion admitted this one.
      setFinalError(initialStatement, t, null, -1);
      if (t instanceof java.lang.Error) {
        throw (java.lang.Error) t;
      }
    }
  }

  public CompletionStage<AsyncResultSet> handle() {
    return result;
  }

  private Timeout scheduleTimeout(Duration timeoutDuration) {
    if (timeoutDuration.toNanos() > 0) {
      try {
        return this.timer.newTimeout(
            (Timeout timeout1) -> {
              NodeDiagnostics diagnostics = buildNodeDiagnostics();
              setFinalError(
                  initialStatement,
                  new DriverTimeoutException(
                      "Query timed out after " + timeoutDuration, diagnostics),
                  null,
                  -1);
            },
            timeoutDuration.toNanos(),
            TimeUnit.NANOSECONDS);
      } catch (IllegalStateException e) {
        // Timeout installation precedes throttler registration. Complete the request without
        // signaling a throttler that does not own it yet.
        setFinalErrorWithoutThrottlerRelease(
            initialStatement,
            "cannot be started once stopped".equals(e.getMessage())
                ? new IllegalStateException("Session is closed")
                : e,
            null,
            -1);
      }
    }
    return null;
  }

  @Nullable
  private NodeDiagnostics buildNodeDiagnostics() {
    List<NodeResponseCallback> callbacks = inFlightCallbacks;
    if (callbacks.isEmpty()) {
      return null;
    }
    NodeResponseCallback cb = callbacks.get(0);
    int channelInFlight = cb.channel.getInFlight();
    ChannelPool pool = session.getPools().get(cb.node);
    return NodeDiagnostics.of(
        cb.node.getEndPoint(),
        cb.node.getState(),
        cb.node.getDistance(),
        cb.node.getDatacenter(),
        channelInFlight,
        pool != null ? pool.size() : UNAVAILABLE,
        pool != null ? pool.getInFlight() : UNAVAILABLE,
        pool != null ? pool.getAvailableIds() : UNAVAILABLE,
        pool != null ? pool.getOrphanedIds() : UNAVAILABLE);
  }

  private Token getRoutingToken(Statement statement) {
    Token token = statement.getRoutingToken();
    if (token != null) {
      return token;
    }
    ByteBuffer key = statement.getRoutingKey();
    if (key == null) {
      return null;
    }
    Partitioner partitioner = statement.getPartitioner();
    if (partitioner != null) {
      return partitioner.hash(key);
    }
    TokenMap tokenMap = context.getMetadataManager().getMetadata().getTokenMap().orElse(null);
    return tokenMap == null ? null : ((DefaultTokenMap) tokenMap).getTokenFactory().hash(key);
  }

  public Integer getShardFromTabletMap(Statement statement, Node node, Token token) {
    if (!(token instanceof TokenLong64)) {
      LOG.trace(
          "Token ({}) is not a TokenLong64. Not performing tablet shard lookup for statement {}.",
          token,
          statement);
      return null;
    }
    TabletMap tabletMap = context.getMetadataManager().getMetadata().getTabletMap().orElse(null);
    if (tabletMap == null) {
      LOG.trace(
          "Tablet map is not initialized. Not performing tablet shard lookup for statement {}.",
          statement);
      return null;
    }

    CqlIdentifier statementKeyspace = statement.getKeyspace();
    if (statementKeyspace == null) {
      statementKeyspace = statement.getRoutingKeyspace();
    }
    if (statementKeyspace == null) {
      statementKeyspace = this.keyspace;
    }
    CqlIdentifier statementTable = statement.getRoutingTable();
    if (statementKeyspace == null || statementTable == null) {
      return null;
    }
    long tokenValue = ((TokenLong64) token).getValue();

    Tablet targetTablet = tabletMap.getTablet(statementKeyspace, statementTable, tokenValue);
    if (targetTablet == null) {
      LOG.trace(
          "Could not determine shard for token {} and table {}.{} on Node {}: Could not find corresponding tablet, returning null.",
          token,
          statementKeyspace,
          statementTable,
          node);
      return null;
    }
    int shard = targetTablet.getShardForNode(node);
    if (shard == -1) {
      LOG.trace(
          "Could not find shard corresponding to token {} and Node {} for table {} in keyspace {}. Returning null.",
          token,
          node,
          statementTable,
          statementKeyspace);
      return null;
    }
    return shard;
  }

  /**
   * Sends the request to the next available node.
   *
   * @param statement The statement to execute.
   * @param retriedNode if not null, it will be attempted first before the rest of the query plan.
   * @param queryPlan the list of nodes to try (shared with all other executions)
   * @param currentExecutionIndex 0 for the initial execution, 1 for the first speculative one, etc.
   * @param retryCount the number of times that the retry policy was invoked for this execution
   *     already (note that some internal retries don't go through the policy, and therefore don't
   *     increment this counter)
   * @param scheduleNextExecution whether to schedule the next speculative execution
   */
  private void sendRequest(
      Statement<?> statement,
      Node retriedNode,
      Queue<Node> queryPlan,
      int currentExecutionIndex,
      int retryCount,
      boolean scheduleNextExecution) {
    if (result.isDone()) {
      return;
    }
    Node node = retriedNode;
    DriverChannel channel = null;
    try {
      Token routingToken = getRoutingToken(statement);
      if (node != null) {
        try {
          channel =
              session.getChannel(
                  node,
                  handlerLogPrefix,
                  routingToken,
                  getShardFromTabletMap(statement, node, routingToken));
        } catch (Exception t) {
          recordError(node, t);
        }
      }
      if (channel == null) {
        while (!result.isDone() && (node = queryPlan.poll()) != null) {
          try {
            channel =
                session.getChannel(
                    node,
                    handlerLogPrefix,
                    routingToken,
                    getShardFromTabletMap(statement, node, routingToken));
          } catch (Exception t) {
            recordError(node, t);
            continue;
          }
          if (channel != null) {
            break;
          } else {
            recordError(node, new NodeUnavailableException(node));
          }
        }
      }
    } catch (Throwable t) {
      handleRequestSetupFailure(statement, t, currentExecutionIndex);
      return;
    }
    if (channel == null) {
      // We've reached the end of the query plan without finding any node to write to
      if (!result.isDone() && activeExecutionsCount.decrementAndGet() == 0) {
        // We're the last execution so fail the result
        setFinalError(statement, AllNodesFailedException.fromErrors(this.errors), null, -1);
      }
    } else {
      boolean writeSubmitted = false;
      Throwable setupFailure = null;
      NodeResponseCallback nodeResponseCallback = null;
      try {
        Statement finalStatement = statement;
        String nodeRequestId =
            this.requestIdGenerator
                .map((g) -> g.getNodeRequestId(finalStatement, sessionRequestId))
                .orElse(Integer.toString(this.hashCode()));
        statement =
            this.requestIdGenerator
                .map((g) -> g.getDecoratedStatement(finalStatement, nodeRequestId))
                .orElse(finalStatement);

        nodeResponseCallback =
            new NodeResponseCallback(
                statement,
                node,
                queryPlan,
                channel,
                currentExecutionIndex,
                retryCount,
                scheduleNextExecution,
                logPrefixJoiner.join(this.sessionName, nodeRequestId, currentExecutionIndex));
        Message message = Conversions.toMessage(statement, executionProfile, context);
        Future<java.lang.Void> writeFuture =
            channel.write(
                message, statement.isTracing(), statement.getCustomPayload(), nodeResponseCallback);
        writeSubmitted = true;
        inFlightCallbacks.add(nodeResponseCallback);
        if (result.isDone()) {
          nodeResponseCallback.cancel();
          return;
        }
        writeFuture.addListener(nodeResponseCallback);
      } catch (Throwable t) {
        setupFailure = t;
      } finally {
        if (!writeSubmitted) {
          try {
            channel.cancelPreAcquireId();
          } catch (Throwable t) {
            if (setupFailure == null) {
              setupFailure = t;
            } else if (setupFailure != t) {
              setupFailure.addSuppressed(t);
            }
          }
        }
      }
      if (setupFailure != null) {
        if (writeSubmitted) {
          // Listener registration may have already advanced this execution. Terminate the whole
          // request instead of counting this execution as finished a second time.
          try {
            if (!setFinalError(statement, setupFailure, null, currentExecutionIndex)) {
              Loggers.warnWithException(
                  LOG,
                  "[{}] Request setup failed after the request had completed",
                  handlerLogPrefix,
                  setupFailure);
            }
          } finally {
            // Also cancel directly if adding this callback to inFlightCallbacks failed.
            nodeResponseCallback.cancel();
          }
          if (setupFailure instanceof java.lang.Error) {
            throw (java.lang.Error) setupFailure;
          }
        } else {
          handleRequestSetupFailure(statement, setupFailure, currentExecutionIndex);
        }
      }
    }
  }

  private void handleRequestSetupFailure(Statement<?> statement, Throwable error, int execution) {
    if (result.isDone()) {
      Loggers.warnWithException(
          LOG,
          "[{}] Request setup failed after the request had completed",
          handlerLogPrefix,
          error);
    } else if (activeExecutionsCount.decrementAndGet() == 0) {
      // Setup failed before channel.write() accepted a node request, so this is a session-level
      // failure rather than a failed node attempt.
      setFinalError(statement, error, null, execution);
    } else {
      Loggers.warnWithException(
          LOG,
          "[{}] Request setup failed, another execution is still active",
          handlerLogPrefix,
          error);
    }
    if (error instanceof java.lang.Error) {
      throw (java.lang.Error) error;
    }
  }

  private void recordError(Node node, Throwable error) {
    // Use a local variable to do only a single single volatile read in the nominal case
    List<Map.Entry<Node, Throwable>> errorsSnapshot = this.errors;
    if (errorsSnapshot == null) {
      synchronized (CqlRequestHandler.this) {
        errorsSnapshot = this.errors;
        if (errorsSnapshot == null) {
          this.errors = errorsSnapshot = new CopyOnWriteArrayList<>();
        }
      }
    }
    errorsSnapshot.add(new AbstractMap.SimpleEntry<>(node, error));
  }

  private void cancelScheduledTasks() {
    if (this.scheduledTimeout != null) {
      this.scheduledTimeout.cancel();
    }
    if (scheduledExecutions != null) {
      for (Timeout scheduledExecution : scheduledExecutions) {
        scheduledExecution.cancel();
      }
    }
    for (NodeResponseCallback callback : inFlightCallbacks) {
      callback.cancel();
    }
  }

  private void setFinalResult(
      Result resultMessage,
      Frame responseFrame,
      boolean schemaInAgreement,
      NodeResponseCallback callback) {
    try {
      ExecutionInfo executionInfo =
          buildExecutionInfo(callback, resultMessage, responseFrame, schemaInAgreement);
      AsyncResultSet resultSet =
          Conversions.toResultSet(resultMessage, executionInfo, session, context);
      if (result.complete(resultSet)) {
        cancelScheduledTasks();
        if (throttlerReleased.compareAndSet(false, true)) {
          throttler.signalSuccess(this);
        }

        // Only call nanoTime() if we're actually going to use it
        long completionTimeNanos = NANOTIME_NOT_MEASURED_YET,
            totalLatencyNanos = NANOTIME_NOT_MEASURED_YET;

        if (!(requestTracker instanceof NoopRequestTracker)) {
          completionTimeNanos = System.nanoTime();
          totalLatencyNanos = completionTimeNanos - startTimeNanos;
          long nodeLatencyNanos = completionTimeNanos - callback.nodeStartTimeNanos;
          requestTracker.onNodeSuccess(
              callback.statement,
              nodeLatencyNanos,
              executionProfile,
              callback.node,
              handlerLogPrefix);
          requestTracker.onSuccess(
              callback.statement,
              totalLatencyNanos,
              executionProfile,
              callback.node,
              handlerLogPrefix);
        }
        if (sessionMetricUpdater.isEnabled(
            DefaultSessionMetric.CQL_REQUESTS, executionProfile.getName())) {
          if (completionTimeNanos == NANOTIME_NOT_MEASURED_YET) {
            completionTimeNanos = System.nanoTime();
            totalLatencyNanos = completionTimeNanos - startTimeNanos;
          }
          sessionMetricUpdater.updateTimer(
              DefaultSessionMetric.CQL_REQUESTS,
              executionProfile.getName(),
              totalLatencyNanos,
              TimeUnit.NANOSECONDS);
        }
        if (resultSet
            .getExecutionInfo()
            .getIncomingPayload()
            .containsKey(TabletInfo.TABLETS_ROUTING_V1_CUSTOM_PAYLOAD_KEY)) {
          CqlIdentifier keyspace = resultSet.getExecutionInfo().getRequest().getRoutingKeyspace();
          if (keyspace == null) {
            keyspace = resultSet.getExecutionInfo().getRequest().getKeyspace();
            if (keyspace == null && resultSet.getColumnDefinitions().size() > 0) {
              keyspace = resultSet.getColumnDefinitions().get(0).getKeyspace();
            }
          }
          CqlIdentifier table = resultSet.getExecutionInfo().getRequest().getRoutingTable();
          if (table == null && resultSet.getColumnDefinitions().size() > 0) {
            table = resultSet.getColumnDefinitions().get(0).getTable();
          }
          if (keyspace != null && table != null) {
            context
                .getMetadataManager()
                .addTabletFromPayload(
                    keyspace, table, resultSet.getExecutionInfo().getIncomingPayload());
          }
        }
      }
      // log the warnings if they have NOT been disabled
      if (!executionInfo.getWarnings().isEmpty()
          && executionProfile.getBoolean(DefaultDriverOption.REQUEST_LOG_WARNINGS)
          && LOG.isWarnEnabled()) {
        logServerWarnings(callback.statement, executionProfile, executionInfo.getWarnings());
      }
    } catch (Throwable error) {
      setFinalError(callback.statement, error, callback.node, -1);
    }
  }

  private void logServerWarnings(
      Statement<?> statement, DriverExecutionProfile executionProfile, List<String> warnings) {
    // use the RequestLogFormatter to format the query
    StringBuilder statementString = new StringBuilder();
    context
        .getRequestLogFormatter()
        .appendRequest(
            statement,
            executionProfile.getInt(
                DefaultDriverOption.REQUEST_LOGGER_MAX_QUERY_LENGTH,
                RequestLogger.DEFAULT_REQUEST_LOGGER_MAX_QUERY_LENGTH),
            executionProfile.getBoolean(
                DefaultDriverOption.REQUEST_LOGGER_VALUES,
                RequestLogger.DEFAULT_REQUEST_LOGGER_SHOW_VALUES),
            executionProfile.getInt(
                DefaultDriverOption.REQUEST_LOGGER_MAX_VALUES,
                RequestLogger.DEFAULT_REQUEST_LOGGER_MAX_VALUES),
            executionProfile.getInt(
                DefaultDriverOption.REQUEST_LOGGER_MAX_VALUE_LENGTH,
                RequestLogger.DEFAULT_REQUEST_LOGGER_MAX_VALUE_LENGTH),
            statementString);
    // log each warning separately
    warnings.forEach(
        (warning) ->
            LOG.warn("Query '{}' generated server side warning(s): {}", statementString, warning));
  }

  private ExecutionInfo buildExecutionInfo(
      NodeResponseCallback callback,
      Result resultMessage,
      Frame responseFrame,
      boolean schemaInAgreement) {
    ByteBuffer pagingState =
        (resultMessage instanceof Rows) ? ((Rows) resultMessage).getMetadata().pagingState : null;
    return new DefaultExecutionInfo(
        callback.statement,
        callback.node,
        startedSpeculativeExecutionsCount.get(),
        callback.execution,
        errors,
        pagingState,
        responseFrame,
        schemaInAgreement,
        session,
        context,
        executionProfile);
  }

  @Override
  public void onThrottleFailure(@NonNull RequestThrottlingException error) {
    sessionMetricUpdater.incrementCounter(
        DefaultSessionMetric.THROTTLING_ERRORS, executionProfile.getName());
    // The throttler rejected this request, so there is no admission to release.
    throttlerReleased.set(true);
    setFinalError(initialStatement, error, null, -1);
  }

  private boolean setFinalError(Statement<?> statement, Throwable error, Node node, int execution) {
    return setFinalError(statement, error, node, execution, true);
  }

  private void setFinalErrorWithoutThrottlerRelease(
      Statement<?> statement, Throwable error, Node node, int execution) {
    setFinalError(statement, error, node, execution, false);
  }

  private boolean setFinalError(
      Statement<?> statement, Throwable error, Node node, int execution, boolean releaseThrottler) {
    if (error instanceof DriverException) {
      ((DriverException) error)
          .setExecutionInfo(
              new DefaultExecutionInfo(
                  statement,
                  node,
                  startedSpeculativeExecutionsCount.get(),
                  execution,
                  errors,
                  null,
                  null,
                  true,
                  session,
                  context,
                  executionProfile));
    }
    if (result.completeExceptionally(error)) {
      cancelScheduledTasks();
      if (!(requestTracker instanceof NoopRequestTracker)) {
        long latencyNanos = System.nanoTime() - startTimeNanos;
        requestTracker.onError(
            statement, error, latencyNanos, executionProfile, node, handlerLogPrefix);
      }
      if (releaseThrottler) {
        releaseThrottler(error);
      }
      if (error instanceof DriverTimeoutException) {
        sessionMetricUpdater.incrementCounter(
            DefaultSessionMetric.CQL_CLIENT_TIMEOUTS, executionProfile.getName());
      }
      return true;
    }
    return false;
  }

  private void releaseThrottlerForCompletedResult() {
    // Read the outcome from the result itself: completion callbacks may not have run yet, and
    // a competing error may have lost the race against cancellation or a successful response.
    result.whenComplete(
        (ignored, error) -> {
          try {
            releaseThrottler(error);
          } catch (Throwable t) {
            Loggers.warnWithException(LOG, "[{}] Uncaught exception", handlerLogPrefix, t);
          }
        });
  }

  private void releaseThrottler(@Nullable Throwable error) {
    if (!admitted && !registrationComplete.get()) {
      // A timeout can race with register(), but signaling before registration has completed can
      // corrupt throttler accounting if the request has not been enqueued yet. onThrottleReady()
      // releases immediately once admission proves ownership; otherwise the constructor retries
      // after register() returns.
      return;
    }
    if (!throttlerReleased.compareAndSet(false, true)) {
      return;
    }
    if (admitted && throttler.getClass() == RateLimitingRequestThrottler.class) {
      // Active requests have left the rate throttler queue and need no completion bookkeeping.
      return;
    }
    if (error instanceof DriverTimeoutException) {
      throttler.signalTimeout(this);
    } else if (error instanceof CancellationException || !admitted) {
      // Before admission this removes a queued request. If admission raced with this call, the
      // throttler treats it as completion of the transferred permit.
      throttler.signalCancel(this);
    } else if (error == null) {
      throttler.signalSuccess(this);
    } else {
      try {
        throttler.signalError(this, error);
      } catch (Throwable cleanupFailure) {
        // Returning the permit can admit another request with its own fatal setup failure.
        if (error instanceof java.lang.Error) {
          if (cleanupFailure != error) {
            error.addSuppressed(cleanupFailure);
          }
          throw (java.lang.Error) error;
        }
        throw cleanupFailure;
      }
    }
  }

  /**
   * Handles the interaction with a single node in the query plan.
   *
   * <p>An instance of this class is created each time we (re)try a node.
   */
  private class NodeResponseCallback
      implements ResponseCallback, GenericFutureListener<Future<java.lang.Void>> {

    private final long nodeStartTimeNanos = System.nanoTime();
    private final Statement<?> statement;
    private final Node node;
    private final Queue<Node> queryPlan;
    private final DriverChannel channel;
    // The identifier of the current execution (0 for the initial execution, 1 for the first
    // speculative execution, etc.)
    private final int execution;
    // How many times we've invoked the retry policy and it has returned a "retry" decision (0 for
    // the first attempt of each execution).
    private final int retryCount;
    private final boolean scheduleNextExecution;
    private final String logPrefix;

    private NodeResponseCallback(
        Statement<?> statement,
        Node node,
        Queue<Node> queryPlan,
        DriverChannel channel,
        int execution,
        int retryCount,
        boolean scheduleNextExecution,
        String logPrefix) {
      this.statement = statement;
      this.node = node;
      this.queryPlan = queryPlan;
      this.channel = channel;
      this.execution = execution;
      this.retryCount = retryCount;
      this.scheduleNextExecution = scheduleNextExecution;
      this.logPrefix = logPrefix;
    }

    // this gets invoked once the write completes.
    @Override
    public void operationComplete(Future<java.lang.Void> future) throws Exception {
      if (!future.isSuccess()) {
        inFlightCallbacks.remove(this);
        Throwable error = future.cause();
        if (error instanceof EncoderException
            && error.getCause() instanceof FrameTooLongException) {
          trackNodeError(node, error.getCause(), NANOTIME_NOT_MEASURED_YET);
          setFinalError(statement, error.getCause(), node, execution);
        } else {
          LOG.trace(
              "[{}] Failed to send request on {}, trying next node (cause: {})",
              logPrefix,
              channel,
              error);
          recordError(node, error);
          trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
          ((DefaultNode) node)
              .getMetricUpdater()
              .incrementCounter(DefaultNodeMetric.UNSENT_REQUESTS, executionProfile.getName());
          sendRequest(
              statement,
              null,
              queryPlan,
              execution,
              retryCount,
              scheduleNextExecution); // try next node
        }
      } else {
        LOG.trace("[{}] Request sent on {}", logPrefix, channel);
        if (result.isDone()) {
          // If the handler completed since the last time we checked, cancel directly because we
          // don't know if cancelScheduledTasks() has run yet
          cancel();
        } else {
          if (scheduleNextExecution
              && Conversions.resolveIdempotence(statement, executionProfile)) {
            int nextExecution = execution + 1;
            long nextDelay;
            try {
              nextDelay =
                  Conversions.resolveSpeculativeExecutionPolicy(context, executionProfile)
                      .nextExecution(node, keyspace, statement, nextExecution);
            } catch (Throwable cause) {
              // This is a bug in the policy, but not fatal since we have at least one other
              // execution already running. Don't fail the whole request.
              LOG.error(
                  "[{}] Unexpected error while invoking the speculative execution policy",
                  logPrefix,
                  cause);
              return;
            }
            if (nextDelay >= 0) {
              scheduleSpeculativeExecution(nextExecution, nextDelay);
            } else {
              LOG.trace(
                  "[{}] Speculative execution policy returned {}, no next execution",
                  logPrefix,
                  nextDelay);
            }
          }
        }
      }
    }

    private void scheduleSpeculativeExecution(int index, long delay) {
      LOG.trace("[{}] Scheduling speculative execution {} in {} ms", logPrefix, index, delay);
      try {
        scheduledExecutions.add(
            timer.newTimeout(
                (Timeout timeout1) -> {
                  if (!result.isDone()) {
                    LOG.trace(
                        "[{}] Starting speculative execution {}",
                        CqlRequestHandler.this.handlerLogPrefix,
                        index);
                    activeExecutionsCount.incrementAndGet();
                    startedSpeculativeExecutionsCount.incrementAndGet();
                    // Note that `node` is the first node of the execution, it might not be the
                    // "slow" one if there were retries, but in practice retries are rare.
                    ((DefaultNode) node)
                        .getMetricUpdater()
                        .incrementCounter(
                            DefaultNodeMetric.SPECULATIVE_EXECUTIONS, executionProfile.getName());
                    sendRequest(statement, null, queryPlan, index, 0, true);
                  }
                },
                delay,
                TimeUnit.MILLISECONDS));
      } catch (IllegalStateException e) {
        // If we're racing with session shutdown, the timer might be stopped already. We don't want
        // to schedule more executions anyway, so swallow the error.
        if (!"cannot be started once stopped".equals(e.getMessage())) {
          Loggers.warnWithException(
              LOG, "[{}] Error while scheduling speculative execution", logPrefix, e);
        }
      }
    }

    @Override
    public void onResponse(Frame responseFrame) {
      long nodeResponseTimeNanos = NANOTIME_NOT_MEASURED_YET;
      NodeMetricUpdater nodeMetricUpdater = ((DefaultNode) node).getMetricUpdater();
      if (nodeMetricUpdater.isEnabled(DefaultNodeMetric.CQL_MESSAGES, executionProfile.getName())) {
        nodeResponseTimeNanos = System.nanoTime();
        long nodeLatency = nodeResponseTimeNanos - nodeStartTimeNanos;
        nodeMetricUpdater.updateTimer(
            DefaultNodeMetric.CQL_MESSAGES,
            executionProfile.getName(),
            nodeLatency,
            TimeUnit.NANOSECONDS);
      }
      inFlightCallbacks.remove(this);
      if (result.isDone()) {
        return;
      }
      try {
        Message responseMessage = responseFrame.message;
        if (responseMessage instanceof SchemaChange) {
          SchemaChange schemaChange = (SchemaChange) responseMessage;
          context
              .getMetadataManager()
              .refreshSchema(schemaChange.keyspace, false, false)
              .whenComplete(
                  (result, error) -> {
                    boolean schemaInAgreement;
                    if (error != null) {
                      Loggers.warnWithException(
                          LOG,
                          "[{}] Unexpected error while refreshing schema after DDL query, "
                              + "keeping previous version",
                          logPrefix,
                          error);
                      schemaInAgreement = false;
                    } else {
                      schemaInAgreement = result.isSchemaInAgreement();
                    }
                    setFinalResult(schemaChange, responseFrame, schemaInAgreement, this);
                  });
        } else if (responseMessage instanceof SetKeyspace) {
          SetKeyspace setKeyspace = (SetKeyspace) responseMessage;
          session
              .setKeyspace(CqlIdentifier.fromInternal(setKeyspace.keyspace))
              .whenComplete((v, error) -> setFinalResult(setKeyspace, responseFrame, true, this));
        } else if (responseMessage instanceof Result) {
          LOG.trace("[{}] Got result, completing", logPrefix);
          setFinalResult((Result) responseMessage, responseFrame, true, this);
        } else if (responseMessage instanceof Error) {
          LOG.trace("[{}] Got error response, processing", logPrefix);
          processErrorResponse((Error) responseMessage);
        } else {
          trackNodeError(
              node,
              new IllegalStateException("Unexpected response " + responseMessage),
              nodeResponseTimeNanos);
          setFinalError(
              statement,
              new IllegalStateException("Unexpected response " + responseMessage),
              node,
              execution);
        }
      } catch (Throwable t) {
        trackNodeError(node, t, nodeResponseTimeNanos);
        setFinalError(statement, t, node, execution);
      }
    }

    private void processErrorResponse(Error errorMessage) {
      if (errorMessage.code == ProtocolConstants.ErrorCode.UNPREPARED) {
        ByteBuffer idToReprepare = ByteBuffer.wrap(((Unprepared) errorMessage).id);
        LOG.trace(
            "[{}] Statement {} is not prepared on {}, repreparing",
            logPrefix,
            Bytes.toHexString(idToReprepare),
            node);
        RepreparePayload repreparePayload = session.getRepreparePayloads().get(idToReprepare);
        if (repreparePayload == null) {
          throw new IllegalStateException(
              String.format(
                  "Tried to execute unprepared query %s but we don't have the data to reprepare it",
                  Bytes.toHexString(idToReprepare)));
        }
        Prepare reprepareMessage = repreparePayload.toMessage();
        ThrottledAdminRequestHandler<ByteBuffer> reprepareHandler =
            ThrottledAdminRequestHandler.prepare(
                channel,
                true,
                reprepareMessage,
                repreparePayload.customPayload,
                Conversions.resolveRequestTimeout(statement, executionProfile),
                throttler,
                sessionMetricUpdater,
                logPrefix);
        reprepareHandler
            .start()
            .handle(
                (repreparedId, exception) -> {
                  if (exception != null) {
                    // If the error is not recoverable, surface it to the client instead of retrying
                    if (exception instanceof UnexpectedResponseException) {
                      Message prepareErrorMessage =
                          ((UnexpectedResponseException) exception).message;
                      if (prepareErrorMessage instanceof Error) {
                        CoordinatorException prepareError =
                            Conversions.toThrowable(node, (Error) prepareErrorMessage, context);
                        if (prepareError instanceof QueryValidationException
                            || prepareError instanceof FunctionFailureException
                            || prepareError instanceof ProtocolError) {
                          LOG.trace("[{}] Unrecoverable error on reprepare, rethrowing", logPrefix);
                          trackNodeError(node, prepareError, NANOTIME_NOT_MEASURED_YET);
                          setFinalError(statement, prepareError, node, execution);
                          return null;
                        }
                      }
                    } else if (exception instanceof RequestThrottlingException) {
                      trackNodeError(node, exception, NANOTIME_NOT_MEASURED_YET);
                      setFinalError(statement, exception, node, execution);
                      return null;
                    }
                    recordError(node, exception);
                    trackNodeError(node, exception, NANOTIME_NOT_MEASURED_YET);
                    LOG.trace("[{}] Reprepare failed, trying next node", logPrefix);
                    sendRequest(statement, null, queryPlan, execution, retryCount, false);
                  } else {
                    if (!repreparedId.equals(idToReprepare)) {
                      IllegalStateException illegalStateException =
                          new IllegalStateException(
                              String.format(
                                  "ID mismatch while trying to reprepare (expected %s, got %s). "
                                      + "This prepared statement won't work anymore. "
                                      + "This usually happens when you run a 'USE...' query after "
                                      + "the statement was prepared.",
                                  Bytes.toHexString(idToReprepare),
                                  Bytes.toHexString(repreparedId)));
                      trackNodeError(node, illegalStateException, NANOTIME_NOT_MEASURED_YET);
                      setFinalError(statement, illegalStateException, node, execution);
                    }
                    LOG.trace("[{}] Reprepare sucessful, retrying", logPrefix);
                    sendRequest(statement, node, queryPlan, execution, retryCount, false);
                  }
                  return null;
                });
        return;
      }
      CoordinatorException error = Conversions.toThrowable(node, errorMessage, context);
      NodeMetricUpdater metricUpdater = ((DefaultNode) node).getMetricUpdater();
      if (error instanceof BootstrappingException) {
        LOG.trace("[{}] {} is bootstrapping, trying next node", logPrefix, node);
        recordError(node, error);
        trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
        sendRequest(statement, null, queryPlan, execution, retryCount, false);
      } else if (error instanceof QueryValidationException
          || error instanceof FunctionFailureException
          || error instanceof ProtocolError) {
        LOG.trace("[{}] Unrecoverable error, rethrowing", logPrefix);
        metricUpdater.incrementCounter(DefaultNodeMetric.OTHER_ERRORS, executionProfile.getName());
        trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
        setFinalError(statement, error, node, execution);
      } else {
        RetryPolicy retryPolicy = Conversions.resolveRetryPolicy(context, executionProfile);
        RetryVerdict verdict;
        DefaultNodeMetric errorMetric;
        DefaultNodeMetric retriesOnErrorMetric;
        DefaultNodeMetric ignoresOnErrorMetric;
        if (error instanceof ReadTimeoutException) {
          ReadTimeoutException readTimeout = (ReadTimeoutException) error;
          verdict =
              retryPolicy.onReadTimeoutVerdict(
                  statement,
                  readTimeout.getConsistencyLevel(),
                  readTimeout.getBlockFor(),
                  readTimeout.getReceived(),
                  readTimeout.wasDataPresent(),
                  retryCount);
          errorMetric = DefaultNodeMetric.READ_TIMEOUTS;
          retriesOnErrorMetric = DefaultNodeMetric.RETRIES_ON_READ_TIMEOUT;
          ignoresOnErrorMetric = DefaultNodeMetric.IGNORES_ON_READ_TIMEOUT;
        } else if (error instanceof WriteTimeoutException) {
          WriteTimeoutException writeTimeout = (WriteTimeoutException) error;
          verdict =
              Conversions.resolveIdempotence(statement, executionProfile)
                  ? retryPolicy.onWriteTimeoutVerdict(
                      statement,
                      writeTimeout.getConsistencyLevel(),
                      writeTimeout.getWriteType(),
                      writeTimeout.getBlockFor(),
                      writeTimeout.getReceived(),
                      retryCount)
                  : RetryVerdict.RETHROW;
          errorMetric = DefaultNodeMetric.WRITE_TIMEOUTS;
          retriesOnErrorMetric = DefaultNodeMetric.RETRIES_ON_WRITE_TIMEOUT;
          ignoresOnErrorMetric = DefaultNodeMetric.IGNORES_ON_WRITE_TIMEOUT;
        } else if (error instanceof UnavailableException) {
          UnavailableException unavailable = (UnavailableException) error;
          verdict =
              retryPolicy.onUnavailableVerdict(
                  statement,
                  unavailable.getConsistencyLevel(),
                  unavailable.getRequired(),
                  unavailable.getAlive(),
                  retryCount);
          errorMetric = DefaultNodeMetric.UNAVAILABLES;
          retriesOnErrorMetric = DefaultNodeMetric.RETRIES_ON_UNAVAILABLE;
          ignoresOnErrorMetric = DefaultNodeMetric.IGNORES_ON_UNAVAILABLE;
        } else {
          verdict =
              Conversions.resolveIdempotence(statement, executionProfile)
                  ? retryPolicy.onErrorResponseVerdict(statement, error, retryCount)
                  : RetryVerdict.RETHROW;
          errorMetric = DefaultNodeMetric.OTHER_ERRORS;
          retriesOnErrorMetric = DefaultNodeMetric.RETRIES_ON_OTHER_ERROR;
          ignoresOnErrorMetric = DefaultNodeMetric.IGNORES_ON_OTHER_ERROR;
        }
        // Count the received response before retry setup can fail or propagate a fatal error.
        metricUpdater.incrementCounter(errorMetric, executionProfile.getName());
        RetryDecision decision = getRetryDecisionOrHandleFailure(verdict, error);
        if (decision != null) {
          boolean processed = processRetryVerdict(verdict, decision, error);
          updateRetryMetrics(
              metricUpdater,
              processed ? decision : RetryDecision.RETHROW,
              retriesOnErrorMetric,
              ignoresOnErrorMetric);
        }
      }
    }

    @Nullable
    private RetryDecision getRetryDecisionOrHandleFailure(
        RetryVerdict verdict, Throwable requestError) {
      try {
        RetryDecision decision = verdict.getRetryDecision();
        if (decision == null) {
          throw new NullPointerException("Retry verdict returned a null decision");
        }
        return decision;
      } catch (Throwable setupFailure) {
        if (setupFailure instanceof java.lang.Error) {
          // When handling a response, onResponse's catch owns the fatal notification.
          recordError(node, requestError);
          handleRequestSetupFailure(statement, setupFailure, execution);
        } else {
          handleRetrySetupFailure(requestError, setupFailure);
        }
        return null;
      }
    }

    private void handleRetrySetupFailure(Throwable requestError, Throwable setupFailure) {
      recordError(node, requestError);
      trackNodeError(node, requestError, NANOTIME_NOT_MEASURED_YET);
      handleRequestSetupFailure(statement, setupFailure, execution);
    }

    private boolean processRetryVerdict(
        RetryVerdict verdict, RetryDecision decision, Throwable error) {
      LOG.trace("[{}] Processing retry decision {}", logPrefix, decision);
      Statement<?> retryStatement = null;
      if (decision == RetryDecision.RETRY_SAME || decision == RetryDecision.RETRY_NEXT) {
        try {
          retryStatement = verdict.getRetryRequest(statement);
        } catch (Throwable t) {
          handleRetrySetupFailure(error, t);
          return false;
        }
      }
      switch (decision) {
        case RETRY_SAME:
          recordError(node, error);
          trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
          sendRequest(retryStatement, node, queryPlan, execution, retryCount + 1, false);
          break;
        case RETRY_NEXT:
          recordError(node, error);
          trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
          sendRequest(retryStatement, null, queryPlan, execution, retryCount + 1, false);
          break;
        case RETHROW:
          trackNodeError(node, error, NANOTIME_NOT_MEASURED_YET);
          setFinalError(statement, error, node, execution);
          break;
        case IGNORE:
          setFinalResult(Void.INSTANCE, null, true, this);
          break;
      }
      return true;
    }

    private void updateErrorMetrics(
        NodeMetricUpdater metricUpdater,
        RetryDecision decision,
        DefaultNodeMetric error,
        DefaultNodeMetric retriesOnError,
        DefaultNodeMetric ignoresOnError) {
      metricUpdater.incrementCounter(error, executionProfile.getName());
      updateRetryMetrics(metricUpdater, decision, retriesOnError, ignoresOnError);
    }

    private void updateRetryMetrics(
        @NonNull NodeMetricUpdater metricUpdater,
        @NonNull RetryDecision decision,
        @NonNull DefaultNodeMetric retriesOnError,
        @NonNull DefaultNodeMetric ignoresOnError) {
      switch (decision) {
        case RETRY_SAME:
        case RETRY_NEXT:
          metricUpdater.incrementCounter(DefaultNodeMetric.RETRIES, executionProfile.getName());
          metricUpdater.incrementCounter(retriesOnError, executionProfile.getName());
          break;
        case IGNORE:
          metricUpdater.incrementCounter(DefaultNodeMetric.IGNORES, executionProfile.getName());
          metricUpdater.incrementCounter(ignoresOnError, executionProfile.getName());
          break;
        case RETHROW:
          // nothing do do
      }
    }

    @Override
    public void onFailure(Throwable error) {
      inFlightCallbacks.remove(this);
      if (result.isDone()) {
        return;
      }
      LOG.trace("[{}] Request failure, processing: {}", logPrefix, error);
      RetryVerdict verdict;
      try {
        if (!Conversions.resolveIdempotence(statement, executionProfile)
            || error instanceof FrameTooLongException) {
          verdict = RetryVerdict.RETHROW;
        } else {
          RetryPolicy retryPolicy = Conversions.resolveRetryPolicy(context, executionProfile);
          verdict = retryPolicy.onRequestAbortedVerdict(statement, error, retryCount);
        }
      } catch (Throwable cause) {
        setFinalError(
            statement,
            new IllegalStateException("Unexpected error while invoking the retry policy", cause),
            null,
            execution);
        return;
      }
      RetryDecision decision = getRetryDecisionOrHandleFailure(verdict, error);
      if (decision == null) {
        return;
      }
      boolean processed = processRetryVerdict(verdict, decision, error);
      updateErrorMetrics(
          ((DefaultNode) node).getMetricUpdater(),
          processed ? decision : RetryDecision.RETHROW,
          DefaultNodeMetric.ABORTED_REQUESTS,
          DefaultNodeMetric.RETRIES_ON_ABORTED,
          DefaultNodeMetric.IGNORES_ON_ABORTED);
    }

    public void cancel() {
      try {
        if (!channel.closeFuture().isDone()) {
          this.channel.cancel(this);
        }
      } catch (Throwable t) {
        Loggers.warnWithException(LOG, "[{}] Error cancelling", logPrefix, t);
      }
    }

    /**
     * @param nodeResponseTimeNanos the time we received the response, if it's already been
     *     measured. If {@link #NANOTIME_NOT_MEASURED_YET}, it hasn't and we need to measure it now
     *     (this is to avoid unnecessary calls to System.nanoTime)
     */
    private void trackNodeError(Node node, Throwable error, long nodeResponseTimeNanos) {
      if (requestTracker instanceof NoopRequestTracker) {
        return;
      }
      if (nodeResponseTimeNanos == NANOTIME_NOT_MEASURED_YET) {
        nodeResponseTimeNanos = System.nanoTime();
      }
      long latencyNanos = nodeResponseTimeNanos - this.nodeStartTimeNanos;
      requestTracker.onNodeError(statement, error, latencyNanos, executionProfile, node, logPrefix);
    }

    @Override
    public String toString() {
      return logPrefix;
    }
  }
}
