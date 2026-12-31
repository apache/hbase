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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellBuilderType;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.ExtendedCellBuilderFactory;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.metrics.ScanMetrics;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.ipc.HBaseRpcControllerImpl;
import org.apache.hadoop.hbase.regionserver.LeaseException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.provider.Arguments;

import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ClientService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanResponse;

/**
 * Verifies that resuming a suspended async scan while a lease renewal RPC is in flight serializes
 * the next scan request behind the renewal, uses distinct RPC controllers, and preserves cellblock
 * rows.
 */
@Tag(ClientTests.TAG)
@Tag(MediumTests.TAG)
@HBaseParameterizedTestTemplate(name = "[{index}] remote={0}")
public class TestAsyncScanResumeDuringLeaseRenewal {

  private final boolean remote;

  public TestAsyncScanResumeDuringLeaseRenewal(boolean remote) {
    this.remote = remote;
  }

  public static Stream<Arguments> parameters() {
    return Stream.of(Arguments.of(false), Arguments.of(true));
  }

  private static ExtendedCell createCell(String row) {
    return ExtendedCellBuilderFactory.create(CellBuilderType.SHALLOW_COPY).setType(Cell.Type.Put)
      .setRow(Bytes.toBytes(row)).setFamily(Bytes.toBytes("cf")).setQualifier(Bytes.toBytes("cq"))
      .setValue(Bytes.toBytes("v")).build();
  }

  /** Captures an intercepted scan RPC so the test can control its completion order. */
  private static final class PendingCall {

    final HBaseRpcController controller;

    final ScanRequest request;

    final RpcCallback<ScanResponse> done;

    PendingCall(HBaseRpcController controller, ScanRequest request,
      RpcCallback<ScanResponse> done) {
      this.controller = controller;
      this.request = request;
      this.done = done;
    }
  }

  /** Collects received rows and suspends the scan after the first batch. */
  private static final class SuspendingConsumer implements AdvancedScanResultConsumer {

    final List<String> rows = Collections.synchronizedList(new ArrayList<>());

    volatile ScanResumer resumer;

    @Override
    public void onNext(Result[] results, ScanController controller) {
      for (Result result : results) {
        rows.add(Bytes.toString(result.getRow()));
      }
      if (resumer == null) {
        resumer = controller.suspend();
      }
    }

    @Override
    public void onError(Throwable error) {
    }

    @Override
    public void onComplete() {
    }
  }

  /**
   * Suspends a scan, triggers resumption while a lease renewal RPC is still in flight, completes
   * the renewal, and verifies that the subsequent scan RPC delivers its cellblock rows intact.
   */
  private void assertResumeDuringLeaseRenewal(boolean renewFails) throws Exception {
    Configuration conf = HBaseConfiguration.create();
    User user = User.getCurrent();
    try (AsyncConnectionImpl conn = new AsyncConnectionImpl(conf,
      new DoNothingConnectionRegistry(conf, user), "test", null, user)) {
      BlockingQueue<PendingCall> renewCalls = new LinkedBlockingQueue<>();
      BlockingQueue<PendingCall> nextCalls = new LinkedBlockingQueue<>();
      ClientService.Interface stub = mock(ClientService.Interface.class);
      doAnswer(invocation -> {
        PendingCall call = new PendingCall(invocation.getArgument(0), invocation.getArgument(1),
          invocation.getArgument(2));
        if (call.request.getCloseScanner()) {
          call.done.run(ScanResponse.getDefaultInstance());
        } else if (call.request.getRenew()) {
          renewCalls.add(call);
        } else {
          nextCalls.add(call);
        }
        return null;
      }).when(stub).scan(any(), any(), any());

      SuspendingConsumer consumer = new SuspendingConsumer();
      HRegionLocation location =
        new HRegionLocation(RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build(),
          ServerName.valueOf("rs", 16020, 1));
      AsyncScanSingleRegionRpcRetryingCaller caller =
        conn.callerFactory.scanSingleRegion().id(1).setScan(new Scan()).metrics(new ScanMetrics())
          .remote(remote).resultCache(new CompleteScanResultCache()).consumer(consumer).stub(stub)
          .location(location).scannerLeaseTimeoutPeriod(2, TimeUnit.SECONDS)
          .rpcTimeout(30, TimeUnit.SECONDS).maxAttempts(3).build();

      // Deliver the initial open response so the consumer records the first row and suspends.
      ScanResponse openResp = ScanResponse.newBuilder()
        .addResults(ProtobufUtil.toResult(Result.create(List.of(createCell("row1")))))
        .setMoreResultsInRegion(true).setMoreResults(true).build();
      CompletableFuture<Boolean> future = caller.start(new HBaseRpcControllerImpl(), openResp);
      assertNotNull(consumer.resumer);

      // Intercept the lease renewal and request resumption while it is still in flight.
      PendingCall renew = renewCalls.poll(30, TimeUnit.SECONDS);
      assertNotNull(renew, "no lease renewal RPC");
      consumer.resumer.resume();
      // Resumption must wait for the in-flight renewal before issuing the next scan RPC.
      assertTrue(nextCalls.isEmpty());

      if (renewFails) {
        renew.controller.setFailed(new LeaseException("Injected lease failure"));
        renew.done.run(null);
      } else {
        renew.controller.setDone(null);
        renew.done.run(ScanResponse.getDefaultInstance());
      }

      // Complete the resumed scan RPC with the second row carried in the controller cellblock.
      PendingCall next = nextCalls.poll(30, TimeUnit.SECONDS);
      assertNotNull(next, "no scan RPC after resume");
      assertNotSame(renew.controller, next.controller);
      assertEquals(renew.request.getNextCallSeq() + 1, next.request.getNextCallSeq());
      next.controller.setDone(
        PrivateCellUtil.createExtendedCellScanner(new ExtendedCell[] { createCell("row2") }));
      next.done.run(ScanResponse.newBuilder().addCellsPerResult(1).setMoreResultsInRegion(false)
        .setMoreResults(false).build());

      assertFalse(future.get(30, TimeUnit.SECONDS));
      assertEquals(List.of("row1", "row2"), new ArrayList<>(consumer.rows));
    }
  }

  @TestTemplate
  public void testResumeDuringLeaseRenewal() throws Exception {
    assertResumeDuringLeaseRenewal(false);
  }

  @TestTemplate
  public void testResumeDuringFailedLeaseRenewal() throws Exception {
    assertResumeDuringLeaseRenewal(true);
  }
}
