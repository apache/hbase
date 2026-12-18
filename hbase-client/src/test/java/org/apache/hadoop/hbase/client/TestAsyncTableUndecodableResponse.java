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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseIOException;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ClientService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.GetRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.GetResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MultiRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionAction;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ResultOrException;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos.NameBytesPair;

/**
 * Verifies client side handling of empty {@link RowMutations}, undecodable RPC responses, and
 * unknown server exception classes in {@link AsyncTable} using a mocked RPC stub.
 */
@Tag(ClientTests.TAG)
@Tag(MediumTests.TAG)
public class TestAsyncTableUndecodableResponse {

  private static final Configuration CONF = HBaseConfiguration.create();

  private static final TableName TABLE_NAME = TableName.valueOf("test");

  // Single region covering all keys so batched operations coalesce into one RegionAction.
  private static final RegionInfo REGION_INFO = RegionInfoBuilder.newBuilder(TABLE_NAME).build();

  private static final byte[] ROW = Bytes.toBytes("row");

  private static final byte[] FAMILY = Bytes.toBytes("cf");

  private static final byte[] QUALIFIER = Bytes.toBytes("cq");

  private static final String UNKNOWN_CLASS = "org.example.NoSuchServerException";

  private ClientService.Interface stub;

  private AsyncConnectionImpl conn;

  // Captures any uncaught exception escaping a response callback into the RPC layer.
  private final AtomicReference<Throwable> callbackError = new AtomicReference<>();

  @BeforeEach
  public void setUp() throws IOException {
    stub = mock(ClientService.Interface.class);
    User user = UserProvider.instantiate(CONF).getCurrent();
    conn = new AsyncConnectionImpl(CONF, new DoNothingConnectionRegistry(CONF, user), "test", null,
      user) {

      @Override
      AsyncRegionLocator getLocator() {
        AsyncRegionLocator locator = mock(AsyncRegionLocator.class);
        Answer<CompletableFuture<HRegionLocation>> answer = invocation -> {
          ServerName serverName = ServerName.valueOf("rs", 16010, 12345);
          return CompletableFuture.completedFuture(new HRegionLocation(REGION_INFO, serverName));
        };
        doAnswer(answer).when(locator).getRegionLocation(any(TableName.class), any(byte[].class),
          any(RegionLocateType.class), anyLong());
        doAnswer(answer).when(locator).getRegionLocation(any(TableName.class), any(byte[].class),
          anyInt(), any(RegionLocateType.class), anyLong());
        return locator;
      }

      @Override
      ClientService.Interface getRegionServerStub(ServerName serverName) throws IOException {
        return stub;
      }
    };
  }

  @AfterEach
  public void tearDown() throws IOException {
    conn.close();
  }

  private AsyncTable<?> getTable(int maxAttempts) {
    return conn.getTableBuilder(TABLE_NAME).setMaxAttempts(maxAttempts)
      .setRetryPause(10, TimeUnit.MILLISECONDS).build();
  }

  /** Invokes the RPC callback and captures any uncaught throwable that escapes. */
  private <T> void runCallback(InvocationOnMock invocation, T response) {
    RpcCallback<T> done = invocation.getArgument(2);
    try {
      done.run(response);
    } catch (Throwable t) {
      callbackError.compareAndSet(null, t);
    }
  }

  private static Throwable getFailure(CompletableFuture<?> future) throws Exception {
    ExecutionException e =
      assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
    return e.getCause();
  }

  private static Throwable getRetriesExhaustedCause(CompletableFuture<?> future) throws Exception {
    Throwable error = getFailure(future);
    assertInstanceOf(RetriesExhaustedException.class, error);
    return error.getCause();
  }

  private static ResultOrException result(int index) {
    return ResultOrException.newBuilder().setIndex(index)
      .setResult(ProtobufUtil.toResult(Result.EMPTY_RESULT)).build();
  }

  private static void assertRejected(Supplier<CompletableFuture<?>> op) throws Exception {
    Throwable error;
    try {
      error = getFailure(op.get());
    } catch (IllegalArgumentException e) {
      error = e;
    }
    assertInstanceOf(IllegalArgumentException.class, error);
    assertTrue(error.getMessage().contains("No mutations in RowMutations"), error.getMessage());
  }

  @Test
  public void testEmptyRowMutationsIsRejected() throws Exception {
    AsyncTable<?> table = getTable(1);
    RowMutations empty = new RowMutations(ROW);
    assertRejected(() -> table.mutateRow(empty));
    assertRejected(() -> table.batchAll(Arrays.asList(new Delete(ROW), empty)));
    assertRejected(() -> table
      .checkAndMutate(CheckAndMutate.newBuilder(ROW).ifNotExists(FAMILY, QUALIFIER).build(empty)));
    assertRejected(
      () -> table.checkAndMutate(ROW, FAMILY).qualifier(QUALIFIER).ifNotExists().thenMutate(empty));
    verify(stub, never()).multi(any(), any(), any());
  }

  @Test
  public void testMutateRowWithMismatchedResponse() throws Exception {
    // Return two results for a single action mutateRow request to trigger a decode failure.
    doAnswer(invocation -> {
      runCallback(invocation,
        ClientProtos.MultiResponse.newBuilder().addRegionActionResult(RegionActionResult
          .newBuilder().addResultOrException(result(0)).addResultOrException(result(1))).build());
      return null;
    }).when(stub).multi(any(HBaseRpcController.class), any(MultiRequest.class), any());

    CompletableFuture<Result> future = getTable(1)
      .mutateRow(RowMutations.of(Arrays.asList(new Put(ROW).addColumn(FAMILY, QUALIFIER, ROW))));

    assertInstanceOf(IllegalStateException.class, getRetriesExhaustedCause(future));
    assertNull(callbackError.get());
  }

  @Test
  public void testGetWithUndecodableResponse() throws Exception {
    // Setting both exists and associatedCellCount produces an invalid Result payload.
    doAnswer(invocation -> {
      runCallback(invocation,
        GetResponse.newBuilder()
          .setResult(ClientProtos.Result.newBuilder().setExists(true).setAssociatedCellCount(1))
          .build());
      return null;
    }).when(stub).get(any(HBaseRpcController.class), any(GetRequest.class), any());

    CompletableFuture<Result> future = getTable(1).get(new Get(ROW));

    assertInstanceOf(IllegalArgumentException.class, getRetriesExhaustedCause(future));
    assertNull(callbackError.get());
  }

  @Test
  public void testBatchResendsOnlyActionWithUnknownException() throws Exception {
    List<Integer> actionsPerRequest = new ArrayList<>();
    doAnswer(new Answer<Void>() {

      @Override
      public Void answer(InvocationOnMock invocation) {
        MultiRequest req = invocation.getArgument(1);
        boolean first = actionsPerRequest.isEmpty();
        ClientProtos.MultiResponse.Builder resp = ClientProtos.MultiResponse.newBuilder();
        int actions = 0;
        for (RegionAction regionAction : req.getRegionActionList()) {
          RegionActionResult.Builder rar = RegionActionResult.newBuilder();
          for (ClientProtos.Action action : regionAction.getActionList()) {
            actions++;
            if (first && action.getIndex() == 1) {
              // Simulate an exception class unavailable on the client classpath.
              rar.addResultOrException(
                ResultOrException.newBuilder().setIndex(1).setException(NameBytesPair.newBuilder()
                  .setName(UNKNOWN_CLASS).setValue(ByteString.copyFromUtf8("try again"))));
            } else {
              rar.addResultOrException(result(action.getIndex()));
            }
          }
          resp.addRegionActionResult(rar);
        }
        actionsPerRequest.add(actions);
        runCallback(invocation, resp.build());
        return null;
      }
    }).when(stub).multi(any(HBaseRpcController.class), any(MultiRequest.class), any());

    List<CompletableFuture<Result>> futures = getTable(2)
      .get(Arrays.asList(new Get(Bytes.toBytes("row0")), new Get(Bytes.toBytes("row1"))));

    for (CompletableFuture<Result> future : futures) {
      assertNotNull(future.get(30, TimeUnit.SECONDS));
    }
    // Only the failed action should be retried on the second attempt.
    assertEquals(Arrays.asList(2, 1), actionsPerRequest);
    assertNull(callbackError.get());
  }

  @Test
  public void testBatchFailsActionWithUnknownException() throws Exception {
    doAnswer(invocation -> {
      runCallback(invocation,
        ClientProtos.MultiResponse.newBuilder()
          .addRegionActionResult(
            RegionActionResult.newBuilder().addResultOrException(result(0)).addResultOrException(
              ResultOrException.newBuilder().setIndex(1).setException(NameBytesPair.newBuilder()
                .setName(UNKNOWN_CLASS).setValue(ByteString.copyFromUtf8("failed")))))
          .build());
      return null;
    }).when(stub).multi(any(HBaseRpcController.class), any(MultiRequest.class), any());

    List<CompletableFuture<Result>> futures = getTable(1)
      .get(Arrays.asList(new Get(Bytes.toBytes("row0")), new Get(Bytes.toBytes("row1"))));

    assertNotNull(futures.get(0).get(30, TimeUnit.SECONDS));
    Throwable cause = getRetriesExhaustedCause(futures.get(1));
    assertInstanceOf(HBaseIOException.class, cause);
    assertTrue(cause.getMessage().contains(UNKNOWN_CLASS), cause.getMessage());
    assertNull(callbackError.get());
  }
}
