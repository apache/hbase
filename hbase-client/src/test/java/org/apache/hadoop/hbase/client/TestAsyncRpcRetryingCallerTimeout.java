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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.ipc.HBaseRpcControllerImpl;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.AdminService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ClientService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.MasterService;

/**
 * Verifies operation timeout enforcement and sub-millisecond call timeout clamping.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncRpcRetryingCallerTimeout {

  private static final long OPERATION_TIMEOUT_NS = TimeUnit.MILLISECONDS.toNanos(20);

  private static final long RPC_TIMEOUT_NS = TimeUnit.SECONDS.toNanos(60);

  private static final long STUB_DELAY_MS = 100;

  private static final ServerName SERVER = ServerName.valueOf("rs", 16020, 12345);

  private AsyncConnectionImpl conn;

  @BeforeEach
  public void setUp() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    User user = UserProvider.instantiate(conf).getCurrent();
    // Delay stub acquisition past the operation timeout so the budget is already exhausted before
    // any RPC can be dispatched.
    conn = new AsyncConnectionImpl(conf, new DoNothingConnectionRegistry(conf, user), "test", null,
      user) {

      @Override
      ClientService.Interface getRegionServerStub(ServerName serverName) throws IOException {
        sleep();
        return mock(ClientService.Interface.class);
      }

      @Override
      AdminService.Interface getAdminStub(ServerName serverName) throws IOException {
        sleep();
        return mock(AdminService.Interface.class);
      }

      @Override
      CompletableFuture<MasterService.Interface> getMasterStub() {
        sleep();
        return CompletableFuture.completedFuture(mock(MasterService.Interface.class));
      }
    };
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (conn != null) {
      conn.close();
    }
  }

  private static void sleep() {
    try {
      Thread.sleep(STUB_DELAY_MS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void assertFailedWithoutRpc(CompletableFuture<?> future, AtomicInteger calls) {
    ExecutionException e = assertThrows(ExecutionException.class, future::get);
    assertInstanceOf(RetriesExhaustedException.class, e.getCause());
    assertEquals(0, calls.get(), "RPC sent after the operation timeout failed the future");
  }

  @Test
  public void testServerRequestNotSentAfterOperationTimeout() {
    AtomicInteger calls = new AtomicInteger();
    CompletableFuture<Void> future =
      new AsyncServerRequestRpcRetryingCaller<Void>(AsyncConnectionImpl.RETRY_TIMER, conn, 100, 100,
        3, OPERATION_TIMEOUT_NS, RPC_TIMEOUT_NS, 0, SERVER, (controller, stub) -> {
          calls.incrementAndGet();
          return new CompletableFuture<>();
        }).call();
    assertFailedWithoutRpc(future, calls);
  }

  @Test
  public void testAdminRequestNotSentAfterOperationTimeout() {
    AtomicInteger calls = new AtomicInteger();
    CompletableFuture<Void> future =
      new AsyncAdminRequestRetryingCaller<Void>(AsyncConnectionImpl.RETRY_TIMER, conn,
        HConstants.NORMAL_QOS, 100, 100, 3, OPERATION_TIMEOUT_NS, RPC_TIMEOUT_NS, 0, SERVER,
        (controller, stub) -> {
          calls.incrementAndGet();
          return new CompletableFuture<>();
        }).call();
    assertFailedWithoutRpc(future, calls);
  }

  @Test
  public void testMasterRequestNotSentAfterOperationTimeout() {
    AtomicInteger calls = new AtomicInteger();
    CompletableFuture<Void> future =
      new AsyncMasterRequestRpcRetryingCaller<Void>(AsyncConnectionImpl.RETRY_TIMER, conn,
        (controller, stub) -> {
          calls.incrementAndGet();
          return new CompletableFuture<>();
        }, null, HConstants.NORMAL_QOS, 100, 100, 3, OPERATION_TIMEOUT_NS, RPC_TIMEOUT_NS, 0)
        .call();
    assertFailedWithoutRpc(future, calls);
  }

  @Test
  public void testResetControllerKeepsSubMillisecondTimeoutFinite() {
    HBaseRpcController controller = new HBaseRpcControllerImpl();
    // Sub-millisecond budgets must clamp to 1 ms rather than truncating to 0 ms (infinite).
    ConnectionUtils.resetController(controller, 1, HConstants.NORMAL_QOS, null);
    assertTrue(controller.hasCallTimeout());
    assertEquals(1, controller.getCallTimeout());
    ConnectionUtils.resetController(controller, TimeUnit.MILLISECONDS.toNanos(1) - 1,
      HConstants.NORMAL_QOS, null);
    assertEquals(1, controller.getCallTimeout());
    ConnectionUtils.resetController(controller, TimeUnit.MICROSECONDS.toNanos(2500),
      HConstants.NORMAL_QOS, null);
    assertEquals(2, controller.getCallTimeout());
    ConnectionUtils.resetController(controller, Long.MAX_VALUE, HConstants.NORMAL_QOS, null);
    assertEquals(Integer.MAX_VALUE, controller.getCallTimeout());
    // 0 explicitly disables the call timeout.
    ConnectionUtils.resetController(controller, 0, HConstants.NORMAL_QOS, null);
    assertTrue(controller.hasCallTimeout());
    assertEquals(0, controller.getCallTimeout());
    // Negative values leave the call timeout unset so the RPC client default applies.
    ConnectionUtils.resetController(controller, -1, HConstants.NORMAL_QOS, null);
    assertFalse(controller.hasCallTimeout());
  }
}
