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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;

import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.ExecProcedureRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.ExecProcedureResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.IsProcedureDoneRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.IsProcedureDoneResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.IsSnapshotDoneRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.IsSnapshotDoneResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.MasterService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.SnapshotRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.SnapshotResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.StopMasterRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.StopMasterResponse;

/**
 * Verifies retry-to-attempt conversion and master polling backoff behavior in the async admin
 * client.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncAdminRetries {

  private static final long WAIT_SECONDS = 30;

  private MasterService.Interface masterStub;

  private AsyncConnectionImpl conn;

  @BeforeEach
  public void setUp() {
    masterStub = mock(MasterService.Interface.class);
  }

  @AfterEach
  public void tearDown() throws IOException {
    Closeables.close(conn, true);
  }

  private AsyncConnectionImpl createConnection(int retries) throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(HConstants.HBASE_CLIENT_RETRIES_NUMBER, retries);
    conf.setLong(HConstants.HBASE_CLIENT_PAUSE, 100);
    User user = UserProvider.instantiate(conf).getCurrent();
    return new AsyncConnectionImpl(conf, new DoNothingConnectionRegistry(conf, user), "test", null,
      user) {

      @Override
      CompletableFuture<MasterService.Interface> getMasterStub() {
        return CompletableFuture.completedFuture(masterStub);
      }
    };
  }

  private void stubExecProcedure(long expectedTimeoutMs, int callsBeforeDone,
    AtomicInteger isDoneCalls) {
    doAnswer(invocation -> {
      RpcCallback<ExecProcedureResponse> done = invocation.getArgument(2);
      done.run(ExecProcedureResponse.newBuilder().setExpectedTimeout(expectedTimeoutMs).build());
      return null;
    }).when(masterStub).execProcedure(any(HBaseRpcController.class),
      any(ExecProcedureRequest.class), any());
    doAnswer(invocation -> {
      RpcCallback<IsProcedureDoneResponse> done = invocation.getArgument(2);
      int calls = isDoneCalls.incrementAndGet();
      done.run(IsProcedureDoneResponse.newBuilder().setDone(calls > callsBeforeDone).build());
      return null;
    }).when(masterStub).isProcedureDone(any(HBaseRpcController.class),
      any(IsProcedureDoneRequest.class), any());
  }

  @Test
  public void testDefaultAdminAttemptsMatchTableAttempts() throws IOException {
    for (int retries : new int[] { 0, 1, 5 }) {
      try (AsyncConnectionImpl c = createConnection(retries)) {
        AsyncAdminBuilderBase adminBuilder = (AsyncAdminBuilderBase) c.getAdminBuilder();
        AsyncTableBuilderBase<?> tableBuilder =
          (AsyncTableBuilderBase<?>) c.getTableBuilder(TableName.valueOf("test"));
        assertEquals(retries + 1, adminBuilder.maxAttempts);
        assertEquals(tableBuilder.maxAttempts, adminBuilder.maxAttempts);
      }
    }
  }

  @Test
  public void testAdminMakesRetriesPlusOneAttempts() throws Exception {
    int retries = 2;
    conn = createConnection(retries);
    AtomicInteger calls = new AtomicInteger();
    doAnswer(invocation -> {
      HBaseRpcController controller = invocation.getArgument(0);
      RpcCallback<StopMasterResponse> done = invocation.getArgument(2);
      calls.incrementAndGet();
      controller.setFailed(new IOException("Injected failure"));
      done.run(null);
      return null;
    }).when(masterStub).stopMaster(any(HBaseRpcController.class), any(StopMasterRequest.class),
      any());
    ExecutionException e = assertThrows(ExecutionException.class,
      () -> conn.getAdmin().stopMaster().get(WAIT_SECONDS, TimeUnit.SECONDS));
    assertTrue(e.getCause() instanceof RetriesExhaustedException, e.getCause().toString());
    assertEquals(retries + 1, calls.get());
  }

  @Test
  public void testExecProcedureCompletesWithZeroRetries() throws Exception {
    conn = createConnection(0);
    AtomicInteger isDoneCalls = new AtomicInteger();
    stubExecProcedure(60000, 1, isDoneCalls);
    conn.getAdmin().execProcedure("sig", "instance", Collections.emptyMap()).get(WAIT_SECONDS,
      TimeUnit.SECONDS);
    assertEquals(2, isDoneCalls.get());
  }

  @Test
  public void testExecProcedurePollingBacksOff() throws Exception {
    // With 3 attempts and a 1500 ms expected timeout (500 ms max pause, 100 ms base pause),
    // exponential backoff keeps the poll count well below a tight timer tick loop.
    conn = createConnection(2);
    AtomicInteger isDoneCalls = new AtomicInteger();
    stubExecProcedure(1500, Integer.MAX_VALUE, isDoneCalls);
    ExecutionException e = assertThrows(ExecutionException.class,
      () -> conn.getAdmin().execProcedure("sig", "instance", Collections.emptyMap())
        .get(WAIT_SECONDS, TimeUnit.SECONDS));
    assertTrue(e.getCause().getMessage().contains("wasn't completed in expectedTime"),
      e.getCause().toString());
    assertTrue(isDoneCalls.get() <= 12, "Too many IsProcedureDone calls: " + isDoneCalls.get());
  }

  @Test
  public void testZkSnapshotCompletesWithZeroRetries() throws Exception {
    conn = createConnection(0);
    // A response without a procedure ID makes the client use the older snapshot polling loop.
    doAnswer(invocation -> {
      RpcCallback<SnapshotResponse> done = invocation.getArgument(2);
      done.run(SnapshotResponse.newBuilder().setExpectedTimeout(60000).build());
      return null;
    }).when(masterStub).snapshot(any(HBaseRpcController.class), any(SnapshotRequest.class), any());
    doAnswer(invocation -> {
      RpcCallback<IsSnapshotDoneResponse> done = invocation.getArgument(2);
      done.run(IsSnapshotDoneResponse.newBuilder().setDone(true).build());
      return null;
    }).when(masterStub).isSnapshotDone(any(HBaseRpcController.class),
      any(IsSnapshotDoneRequest.class), any());
    conn.getAdmin().snapshot("snap", TableName.valueOf("test")).get(WAIT_SECONDS, TimeUnit.SECONDS);
  }
}
