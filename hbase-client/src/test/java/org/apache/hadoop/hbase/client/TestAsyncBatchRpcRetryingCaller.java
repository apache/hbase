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
package org.apache.hadoop.hbase.client;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CallDroppedException;
import org.apache.hadoop.hbase.CallQueueTooBigException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionTooBusyException;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncBatchRpcRetryingCaller.RegionRequest;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.quotas.RpcThrottlingException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;
import org.apache.hbase.thirdparty.io.netty.util.HashedWheelTimer;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.ResponseConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ClientService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ResultOrException;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncBatchRpcRetryingCaller {

  private static final TableName TABLE = TableName.valueOf("async");

  private static final ServerName SERVER = ServerName.valueOf("rs", 16020, 12345);

  private static final long PAUSE_NS = TimeUnit.MILLISECONDS.toNanos(1);

  private static final long OPERATION_TIMEOUT_NS = TimeUnit.SECONDS.toNanos(60);

  private static final long RPC_TIMEOUT_NS = TimeUnit.SECONDS.toNanos(10);

  private org.apache.logging.log4j.core.Appender mockAppender;

  private HashedWheelTimer retryTimer;

  private AsyncConnectionImpl conn;

  private AsyncRegionLocator locator;

  private ClientService.Interface stub;

  @BeforeEach
  public void setUp() throws IOException {
    retryTimer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);
    locator = mock(AsyncRegionLocator.class);
    stub = mock(ClientService.Interface.class);
    Configuration conf = HBaseConfiguration.create();
    User user = UserProvider.instantiate(conf).getCurrent();
    conn = new AsyncConnectionImpl(conf, new DoNothingConnectionRegistry(conf, user), "test", null,
      user) {

      @Override
      AsyncRegionLocator getLocator() {
        return locator;
      }

      @Override
      ClientService.Interface getRegionServerStub(ServerName serverName) throws IOException {
        return stub;
      }
    };
    mockAppender = mock(org.apache.logging.log4j.core.Appender.class);
    when(mockAppender.getName()).thenReturn("mockAppender");
    when(mockAppender.isStarted()).thenReturn(true);
    ((org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
      .getLogger(AsyncBatchRpcRetryingCaller.class)).addAppender(mockAppender);

  }

  @AfterEach
  public void tearDown() throws IOException {
    conn.close();
    retryTimer.stop();
    ((org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
      .getLogger(AsyncBatchRpcRetryingCaller.class)).removeAppender(mockAppender);
  }

  @Test
  public void testLogAction() {
    AtomicReference<org.apache.logging.log4j.Level> level = new AtomicReference<>();
    AtomicReference<String> msg = new AtomicReference<String>();
    doAnswer(new Answer<Void>() {

      @Override
      public Void answer(InvocationOnMock invocation) throws Throwable {
        org.apache.logging.log4j.core.LogEvent logEvent =
          invocation.getArgument(0, org.apache.logging.log4j.core.LogEvent.class);
        level.set(logEvent.getLevel());
        msg.set(logEvent.getMessage().getFormattedMessage());
        return null;
      }
    }).when(mockAppender).append(any(org.apache.logging.log4j.core.LogEvent.class));
    TableName tn = TableName.valueOf("async");
    ServerName sn = ServerName.valueOf("host", 12345, EnvironmentEdgeManager.currentTime());
    RegionRequest request =
      new RegionRequest(new HRegionLocation(RegionInfoBuilder.newBuilder(tn).build(), sn));
    Action put = new Action(new Put(Bytes.toBytes("a")), 0);
    Action get = new Action(new Get(Bytes.toBytes("b")), 1);
    Action incr = new Action(new Increment(Bytes.toBytes("c")), 2);
    Action del = new Action(new Delete(Bytes.toBytes("d")), 3);
    request.actions.add(put);
    request.actions.add(get);
    request.actions.add(incr);
    request.actions.add(del);
    IdentityHashMap<Action, Throwable> action2Error = new IdentityHashMap<>();
    AsyncBatchRpcRetryingCaller.logActionsException(1, 2, request, action2Error, sn);
    verify(mockAppender, never()).append(any());
    AsyncBatchRpcRetryingCaller.logActionsException(5, 4, request, action2Error, sn);
    verify(mockAppender, never()).append(any());

    action2Error.put(get, new IOException("get error"));
    action2Error.put(incr, new IOException("incr error"));
    AsyncBatchRpcRetryingCaller.logActionsException(5, 4, request, action2Error, sn);
    verify(mockAppender, times(1)).append(any());
    assertEquals(org.apache.logging.log4j.Level.WARN, level.get());

    String logMsg = msg.get();
    assertThat(logMsg,
      startsWith("Process batch for " + request.loc.getRegion().getRegionNameAsString() + " on "
        + sn.toString() + ", 2/4 actions failed, tries=5, sampled 2 errors:"));
    assertThat(logMsg, containsString("=> java.io.IOException: get error"));
    assertThat(logMsg, containsString("=> java.io.IOException: incr error"));
  }

  private void locateToServer() {
    HRegionLocation loc = new HRegionLocation(RegionInfoBuilder.newBuilder(TABLE).build(), SERVER);
    when(locator.getRegionLocation(any(TableName.class), any(byte[].class),
      any(RegionLocateType.class), anyLong())).thenReturn(CompletableFuture.completedFuture(loc));
  }

  /**
   * Stubs {@code multi} to return the response for each 1-based invocation count and records
   * invocation timestamps in nanoseconds.
   */
  private List<Long> answerMulti(IntFunction<ClientProtos.MultiResponse> responseForCall) {
    List<Long> callTimesNs = Collections.synchronizedList(new ArrayList<>());
    doAnswer(invocation -> {
      callTimesNs.add(System.nanoTime());
      RpcCallback<ClientProtos.MultiResponse> done = invocation.getArgument(2);
      done.run(responseForCall.apply(callTimesNs.size()));
      return null;
    }).when(stub).multi(any(HBaseRpcController.class), any(ClientProtos.MultiRequest.class), any());
    return callTimesNs;
  }

  private static ClientProtos.MultiResponse success() {
    return successes(1);
  }

  private static ClientProtos.MultiResponse regionError(Throwable error) {
    return ClientProtos.MultiResponse.newBuilder()
      .addRegionActionResult(
        RegionActionResult.newBuilder().setException(ResponseConverter.buildException(error)))
      .build();
  }

  private static ClientProtos.MultiResponse actionError(Throwable error) {
    return actionErrors(error);
  }

  /**
   * Builds a single region {@link ClientProtos.MultiResponse} with per-action failures at matching
   * indices.
   */
  private static ClientProtos.MultiResponse actionErrors(Throwable... errors) {
    RegionActionResult.Builder regionResult = RegionActionResult.newBuilder();
    for (int i = 0; i < errors.length; i++) {
      regionResult.addResultOrException(ResultOrException.newBuilder().setIndex(i)
        .setException(ResponseConverter.buildException(errors[i])));
    }
    return ClientProtos.MultiResponse.newBuilder().addRegionActionResult(regionResult).build();
  }

  private static ClientProtos.MultiResponse successes(int count) {
    RegionActionResult.Builder regionResult = RegionActionResult.newBuilder();
    for (int i = 0; i < count; i++) {
      regionResult.addResultOrException(
        ResultOrException.newBuilder().setIndex(i).setResult(ProtobufUtil.toResult(new Result())));
    }
    return ClientProtos.MultiResponse.newBuilder().addRegionActionResult(regionResult).build();
  }

  private static RpcThrottlingException throttle(long waitMs) {
    try {
      RpcThrottlingException.throwNumRequestsExceeded(waitMs);
    } catch (RpcThrottlingException e) {
      return e;
    }
    throw new AssertionError("throttle exception not thrown");
  }

  private CompletableFuture<Object> batchOneGet(long pauseNsForServerOverloaded, int maxAttempts) {
    return batchGets(1, PAUSE_NS, pauseNsForServerOverloaded, maxAttempts, OPERATION_TIMEOUT_NS)
      .get(0);
  }

  private List<CompletableFuture<Object>> batchGets(int count, long pauseNs,
    long pauseNsForServerOverloaded, int maxAttempts, long operationTimeoutNs) {
    List<Get> gets = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      gets.add(new Get(Bytes.toBytes("row" + i)));
    }
    AsyncBatchRpcRetryingCaller<Object> caller = new AsyncBatchRpcRetryingCaller<>(retryTimer, conn,
      TABLE, gets, pauseNs, pauseNsForServerOverloaded, maxAttempts, operationTimeoutNs,
      RPC_TIMEOUT_NS, 0, Collections.emptyMap());
    return caller.call();
  }

  private static long retryDelayMs(List<Long> callTimesNs) {
    assertEquals(2, callTimesNs.size());
    return TimeUnit.NANOSECONDS.toMillis(callTimesNs.get(1) - callTimesNs.get(0));
  }

  @Test
  public void testRegionThrottleUsesWaitInterval() throws Exception {
    locateToServer();
    List<Long> callTimesNs =
      answerMulti(call -> call == 1 ? regionError(throttle(1000)) : success());
    batchOneGet(PAUSE_NS, 10).get(30, TimeUnit.SECONDS);
    assertThat(retryDelayMs(callTimesNs), greaterThanOrEqualTo(900L));
  }

  @Test
  public void testActionThrottleUsesWaitInterval() throws Exception {
    locateToServer();
    List<Long> callTimesNs =
      answerMulti(call -> call == 1 ? actionError(throttle(1000)) : success());
    batchOneGet(PAUSE_NS, 10).get(30, TimeUnit.SECONDS);
    assertThat(retryDelayMs(callTimesNs), greaterThanOrEqualTo(900L));
  }

  @Test
  public void testRegionOverloadUsesOverloadPause() throws Exception {
    locateToServer();
    List<Long> callTimesNs =
      answerMulti(call -> call == 1 ? regionError(new CallDroppedException("dropped")) : success());
    batchOneGet(TimeUnit.SECONDS.toNanos(1), 10).get(30, TimeUnit.SECONDS);
    assertThat(retryDelayMs(callTimesNs), greaterThanOrEqualTo(900L));
  }

  @Test
  public void testPauseErrors() {
    AsyncBatchRpcRetryingCaller.PauseErrors empty = new AsyncBatchRpcRetryingCaller.PauseErrors();
    empty.add(null);
    assertNull(empty.getThrottle());
    assertNull(empty.getOther());

    Throwable plain = new IOException("plain");
    Throwable overloaded = new CallDroppedException("dropped");
    Throwable queueFull = new CallQueueTooBigException("queue full");
    RpcThrottlingException shortThrottle = throttle(100);
    RpcThrottlingException longThrottle = throttle(2000);

    // Throttle and non-throttle-related errors are tracked independently, with overload errors
    // taking precedence.
    AsyncBatchRpcRetryingCaller.PauseErrors mixed = new AsyncBatchRpcRetryingCaller.PauseErrors();
    mixed.add(plain);
    mixed.add(shortThrottle);
    mixed.add(new IOException("other"));
    assertSame(shortThrottle, mixed.getThrottle());
    assertSame(plain, mixed.getOther());
    mixed.add(overloaded);
    mixed.add(queueFull);
    mixed.add(plain);
    assertSame(shortThrottle, mixed.getThrottle());
    assertSame(overloaded, mixed.getOther());

    // Retain the throttle with the longest wait interval regardless of insertion order.
    AsyncBatchRpcRetryingCaller.PauseErrors throttles =
      new AsyncBatchRpcRetryingCaller.PauseErrors();
    throttles.add(shortThrottle);
    throttles.add(longThrottle);
    throttles.add(shortThrottle);
    assertSame(longThrottle, throttles.getThrottle());
    assertNull(throttles.getOther());
  }

  /**
   * Verifies that a short per-action throttle does not override a longer server overload pause
   * required by another action in the same batch.
   */
  @Test
  public void testShortThrottleDoesNotCutOverloadPause() throws Exception {
    locateToServer();
    List<Long> callTimesNs = answerMulti(call -> call == 1
      ? actionErrors(throttle(10), new CallDroppedException("dropped"))
      : successes(2));
    for (CompletableFuture<Object> future : batchGets(2, PAUSE_NS, TimeUnit.SECONDS.toNanos(1), 10,
      OPERATION_TIMEOUT_NS)) {
      future.get(30, TimeUnit.SECONDS);
    }
    assertThat(retryDelayMs(callTimesNs), greaterThanOrEqualTo(900L));
  }

  /**
   * Verifies that a short throttle introduced on a later attempt does not cut short the attempt
   * count based backoff of a concurrent retriable error.
   */
  @Test
  public void testShortThrottleDoesNotCutBackoff() throws Exception {
    locateToServer();
    // Escalate ordinary backoff to ~300 ms on the third attempt (100 ms base pause) while mixing
    // in a 10 ms throttle on the third call.
    List<Long> callTimesNs = answerMulti(call -> {
      switch (call) {
        case 1:
        case 2:
          return actionErrors(new RegionTooBusyException("busy"),
            new RegionTooBusyException("busy"));
        case 3:
          return actionErrors(throttle(10), new RegionTooBusyException("busy"));
        default:
          return successes(2);
      }
    });
    for (CompletableFuture<Object> future : batchGets(2, TimeUnit.MILLISECONDS.toNanos(100),
      TimeUnit.MILLISECONDS.toNanos(100), 10, OPERATION_TIMEOUT_NS)) {
      future.get(30, TimeUnit.SECONDS);
    }
    assertEquals(4, callTimesNs.size());
    assertThat(TimeUnit.NANOSECONDS.toMillis(callTimesNs.get(3) - callTimesNs.get(2)),
      greaterThanOrEqualTo(270L));
  }

  private void assertThrottleFailsFast(ClientProtos.MultiResponse throttled) throws Exception {
    locateToServer();
    List<Long> callTimesNs = answerMulti(call -> throttled);
    long operationTimeoutNs = TimeUnit.SECONDS.toNanos(20);
    long startNs = System.nanoTime();
    CompletableFuture<Object> future =
      batchGets(1, PAUSE_NS, PAUSE_NS, 10, operationTimeoutNs).get(0);
    ExecutionException e =
      assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
    long elapsedNs = System.nanoTime() - startNs;
    assertThat(e.getCause(), instanceOf(RetriesExhaustedException.class));
    // Ensure the RetriesExhaustedException surfaces the underlying throttle cause.
    assertThat(e.getCause().getMessage(), containsString(RpcThrottlingException.class.getName()));
    assertEquals(1, callTimesNs.size());
    assertTrue(elapsedNs < operationTimeoutNs / 2,
      "batch did not fail fast, elapsed " + TimeUnit.NANOSECONDS.toMillis(elapsedNs) + " ms");
  }

  @Test
  public void testRegionThrottleLongerThanTimeoutFailsFast() throws Exception {
    assertThrottleFailsFast(regionError(throttle(TimeUnit.MINUTES.toMillis(5))));
  }

  @Test
  public void testActionThrottleLongerThanTimeoutFailsFast() throws Exception {
    assertThrottleFailsFast(actionError(throttle(TimeUnit.MINUTES.toMillis(5))));
  }

  @Test
  public void testLocateFailureStopsAtMaxAttempts() throws Exception {
    AtomicInteger locateCount = new AtomicInteger();
    when(locator.getRegionLocation(any(TableName.class), any(byte[].class),
      any(RegionLocateType.class), anyLong())).thenAnswer(invocation -> {
        locateCount.incrementAndGet();
        CompletableFuture<HRegionLocation> future = new CompletableFuture<>();
        future.completeExceptionally(new IOException("meta unavailable"));
        return future;
      });
    CompletableFuture<Object> future = batchOneGet(PAUSE_NS, 3);
    ExecutionException e =
      assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
    assertThat(e.getCause(), instanceOf(RetriesExhaustedException.class));
    assertEquals(3, locateCount.get());
    verify(stub, never()).multi(any(), any(), any());
  }

  @Test
  public void testMissingActionResultStopsAtMaxAttempts() throws Exception {
    locateToServer();
    // Return a response whose only result index (99) does not match action 0.
    ClientProtos.MultiResponse noResultForAction = ClientProtos.MultiResponse.newBuilder()
      .addRegionActionResult(RegionActionResult.newBuilder().addResultOrException(
        ResultOrException.newBuilder().setIndex(99).setResult(ProtobufUtil.toResult(new Result()))))
      .build();
    List<Long> callTimesNs = answerMulti(call -> noResultForAction);
    CompletableFuture<Object> future = batchOneGet(PAUSE_NS, 3);
    ExecutionException e =
      assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
    assertThat(e.getCause(), instanceOf(RetriesExhaustedException.class));
    assertEquals(3, callTimesNs.size());
  }
}
