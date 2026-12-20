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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellBuilderFactory;
import org.apache.hadoop.hbase.CellBuilderType;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.Waiter;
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

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;
import org.apache.hbase.thirdparty.io.netty.util.Timer;
import org.apache.hbase.thirdparty.io.netty.util.TimerTask;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ClientService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanResponse;

/**
 * Verifies TIMELINE read replica coordination and scanner cleanup for hedged scans.
 */
@Tag(ClientTests.TAG)
@Tag(MediumTests.TAG)
public class TestTimelineConsistentRead {

  private static final TableName TABLE_NAME = TableName.valueOf("timeline");

  private static final byte[] ROW = Bytes.toBytes("row");

  private static final int REPLICA_COUNT = 3;

  private static final String ATTR_KEY = "attr";

  private static final byte[] ATTR_VALUE = Bytes.toBytes("value");

  private static final long HEDGE_DELAY_NS = TimeUnit.HOURS.toNanos(1);

  private final RegionLocations locs = createLocations();

  private AsyncRegionLocator locator;

  private CompletableFuture<RegionLocations> locateFuture;

  private Timer timer;

  private final List<TimerTask> hedgeTasks = new ArrayList<>();

  private final Map<Integer, CompletableFuture<String>> requests = new ConcurrentHashMap<>();

  private AsyncConnectionImpl conn;

  private static RegionLocations createLocations() {
    RegionInfo primary = RegionInfoBuilder.newBuilder(TABLE_NAME).build();
    HRegionLocation[] locs = new HRegionLocation[REPLICA_COUNT];
    for (int i = 0; i < REPLICA_COUNT; i++) {
      locs[i] = new HRegionLocation(RegionReplicaUtil.getRegionInfoForReplica(primary, i),
        ServerName.valueOf("rs" + i, 16020, 12345));
    }
    return new RegionLocations(locs);
  }

  @BeforeEach
  public void setUp() {
    locateFuture = new CompletableFuture<>();
    locator = mock(AsyncRegionLocator.class);
    when(locator.getRegionLocations(any(TableName.class), any(byte[].class),
      any(RegionLocateType.class), anyBoolean(), anyLong())).thenReturn(locateFuture);
    timer = mock(Timer.class);
    doAnswer(invocation -> {
      hedgeTasks.add(invocation.getArgument(0));
      return null;
    }).when(timer).newTimeout(any(TimerTask.class), anyLong(), any(TimeUnit.class));
  }

  @AfterEach
  public void tearDown() throws IOException {
    Closeables.close(conn, true);
  }

  private CompletableFuture<String> read() {
    return ConnectionUtils.timelineConsistentRead(locator, TABLE_NAME,
      new Get(ROW).setConsistency(Consistency.TIMELINE), ROW, RegionLocateType.CURRENT,
      replicaId -> requests.computeIfAbsent(replicaId, k -> new CompletableFuture<>()),
      TimeUnit.SECONDS.toNanos(1), HEDGE_DELAY_NS, timer, Optional.empty());
  }

  private void fireHedge() throws Exception {
    assertEquals(1, hedgeTasks.size());
    hedgeTasks.get(0).run(null);
  }

  @Test
  public void testSecondaryFailureDoesNotFailRead() throws Exception {
    CompletableFuture<String> future = read();
    locateFuture.complete(locs);
    fireHedge();
    assertEquals(REPLICA_COUNT, requests.size());
    requests.get(1).completeExceptionally(new DoNotRetryIOException("replica 1"));
    requests.get(2).completeExceptionally(new DoNotRetryIOException("replica 2"));
    assertFalse(future.isDone());
    requests.get(0).complete("primary");
    assertEquals("primary", future.get());
  }

  @Test
  public void testPrimaryFailureBeforeHedgeSendsToSecondaries() throws Exception {
    CompletableFuture<String> future = read();
    locateFuture.complete(locs);
    assertEquals(1, requests.size());
    requests.get(0).completeExceptionally(new DoNotRetryIOException("primary"));
    // Early primary failure dispatches secondary requests without waiting for the hedge delay.
    assertEquals(REPLICA_COUNT, requests.size());
    assertFalse(future.isDone());
    requests.get(2).complete("replica 2");
    assertEquals("replica 2", future.get());
    assertTrue(requests.get(1).isCancelled());
    // Firing the scheduled hedge timer afterwards must be a no-op.
    fireHedge();
    assertEquals(REPLICA_COUNT, requests.size());
  }

  @Test
  public void testPrimaryFailureBeforeLocate() throws Exception {
    CompletableFuture<String> future = read();
    requests.get(0).completeExceptionally(new DoNotRetryIOException("primary"));
    assertFalse(future.isDone());
    locateFuture.complete(locs);
    assertTrue(hedgeTasks.isEmpty());
    assertEquals(REPLICA_COUNT, requests.size());
    requests.get(1).complete("replica 1");
    assertEquals("replica 1", future.get());
  }

  @Test
  public void testAllReplicasFail() throws Exception {
    CompletableFuture<String> future = read();
    locateFuture.complete(locs);
    fireHedge();
    requests.get(1).completeExceptionally(new DoNotRetryIOException("replica 1"));
    DoNotRetryIOException primaryError = new DoNotRetryIOException("primary");
    requests.get(0).completeExceptionally(primaryError);
    assertFalse(future.isDone());
    requests.get(2).completeExceptionally(new DoNotRetryIOException("replica 2"));
    ExecutionException e = assertThrows(ExecutionException.class, future::get);
    assertSame(primaryError, e.getCause());
  }

  @Test
  public void testPrimaryFailureWithoutSecondaries() throws Exception {
    CompletableFuture<String> future = read();
    DoNotRetryIOException primaryError = new DoNotRetryIOException("primary");
    requests.get(0).completeExceptionally(primaryError);
    assertFalse(future.isDone());
    locateFuture.complete(new RegionLocations(locs.getDefaultRegionLocation()));
    ExecutionException e = assertThrows(ExecutionException.class, future::get);
    assertSame(primaryError, e.getCause());
    assertEquals(1, requests.size());
  }

  @Test
  public void testPrimaryFailureAfterLocateFailure() throws Exception {
    CompletableFuture<String> future = read();
    locateFuture.completeExceptionally(new IOException("locate"));
    assertFalse(future.isDone());
    DoNotRetryIOException primaryError = new DoNotRetryIOException("primary");
    requests.get(0).completeExceptionally(primaryError);
    ExecutionException e = assertThrows(ExecutionException.class, future::get);
    assertSame(primaryError, e.getCause());
    assertEquals(1, requests.size());
  }

  /**
   * Mock regionserver stub that defers open scanner callbacks so tests can control response
   * ordering and inspect subsequent close requests.
   */
  private static final class ScanStub {

    final ClientService.Interface stub = mock(ClientService.Interface.class);

    final CompletableFuture<RpcCallback<ScanResponse>> openCallback = new CompletableFuture<>();

    final List<ScanRequest> closeRequests = new CopyOnWriteArrayList<>();

    final List<Map<String, byte[]>> closeAttributes = new CopyOnWriteArrayList<>();

    ScanStub() {
      doAnswer(invocation -> {
        HBaseRpcController controller = invocation.getArgument(0);
        ScanRequest req = invocation.getArgument(1);
        RpcCallback<ScanResponse> done = invocation.getArgument(2);
        if (req.hasCloseScanner() && req.getCloseScanner()) {
          closeRequests.add(req);
          closeAttributes.add(controller.getRequestAttributes());
          done.run(ScanResponse.getDefaultInstance());
        } else {
          assertFalse(req.hasScannerId(), "unexpected scan next request");
          openCallback.complete(done);
        }
        return null;
      }).when(stub).scan(any(HBaseRpcController.class), any(ScanRequest.class), any());
    }

    void open(long scannerId, boolean moreResults, Result... results) throws Exception {
      open(scannerId, moreResults, moreResults, results);
    }

    void open(long scannerId, boolean moreResults, boolean moreResultsInRegion, Result... results)
      throws Exception {
      ScanResponse.Builder builder = ScanResponse.newBuilder().setScannerId(scannerId).setTtl(60000)
        .setMoreResults(moreResults).setMoreResultsInRegion(moreResultsInRegion);
      for (Result result : results) {
        builder.addResults(ProtobufUtil.toResult(result));
      }
      openCallback.get(30, TimeUnit.SECONDS).run(builder.build());
    }
  }

  @Test
  public void testHedgedScanClosesLosingScanners() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setLong(ConnectionConfiguration.PRIMARY_SCAN_TIMEOUT_MICROSECOND, 1000);
    ScanStub[] stubs = new ScanStub[REPLICA_COUNT];
    for (int i = 0; i < REPLICA_COUNT; i++) {
      stubs[i] = new ScanStub();
    }
    AsyncRegionLocator scanLocator = mock(AsyncRegionLocator.class);
    when(scanLocator.getRegionLocations(any(TableName.class), any(byte[].class),
      any(RegionLocateType.class), anyBoolean(), anyLong()))
      .thenReturn(CompletableFuture.completedFuture(locs));
    doAnswer(invocation -> CompletableFuture
      .completedFuture(locs.getRegionLocation(invocation.<Integer> getArgument(2))))
      .when(scanLocator).getRegionLocation(any(TableName.class), any(byte[].class), anyInt(),
        any(RegionLocateType.class), anyLong());
    User user = UserProvider.instantiate(conf).getCurrent();
    conn = new AsyncConnectionImpl(conf, new DoNothingConnectionRegistry(conf, user), "test", null,
      user) {

      @Override
      AsyncRegionLocator getLocator() {
        return scanLocator;
      }

      @Override
      ClientService.Interface getRegionServerStub(ServerName serverName) throws IOException {
        for (int i = 0; i < REPLICA_COUNT; i++) {
          if (locs.getRegionLocation(i).getServerName().equals(serverName)) {
            return stubs[i].stub;
          }
        }
        throw new IOException("unknown server " + serverName);
      }
    };
    Cell cell = CellBuilderFactory.create(CellBuilderType.SHALLOW_COPY).setType(Cell.Type.Put)
      .setRow(ROW).setFamily(Bytes.toBytes("cf")).setQualifier(Bytes.toBytes("cq"))
      .setValue(Bytes.toBytes("v")).build();
    Scan scan = new Scan().setConsistency(Consistency.TIMELINE);
    try (ResultScanner scanner = conn.getTableBuilder(TABLE_NAME)
      .setRequestAttribute(ATTR_KEY, ATTR_VALUE).build().getScanner(scan)) {
      // Complete replica 1 first as the winning scanner with no remaining results (already closed
      // server side), while primary and replica 2 remain pending.
      stubs[1].open(1, false, Result.create(Arrays.asList(cell)));
      Result result = scanner.next();
      assertNotNull(result);
      assertArrayEquals(ROW, result.getRow());
      assertNull(scanner.next());
    }
    // Deliver late losing responses. Replica 2's scanner is already closed server side, so only
    // the primary's still open scanner should be closed.
    stubs[2].open(102, true, false);
    stubs[0].open(100, true);
    Waiter.waitFor(conf, 30000, () -> stubs[0].closeRequests.size() == 1);
    assertEquals(100, stubs[0].closeRequests.get(0).getScannerId());
    // Scanner close RPCs must preserve the scan's request attributes.
    assertArrayEquals(ATTR_VALUE, stubs[0].closeAttributes.get(0).get(ATTR_KEY));
    assertTrue(stubs[1].closeRequests.isEmpty());
    assertTrue(stubs[2].closeRequests.isEmpty());
  }

  /**
   * Verifies that concurrent losing open responses recorded prior to completion are closed once the
   * winning scanner completes the combined open, and that late arrivals are closed immediately.
   */
  @Test
  public void testOpenedScannersClosesRecordedLosers() {
    List<String> closed = new ArrayList<>();
    AsyncClientScanner.OpenedScanners<String> scanners =
      new AsyncClientScanner.OpenedScanners<>(closed::add);
    scanners.add("replica 2");
    scanners.add("replica 1");
    assertTrue(closed.isEmpty());
    scanners.complete("replica 1");
    assertEquals(Arrays.asList("replica 2"), closed);
    // Any scanner arriving after completion is closed immediately.
    scanners.add("primary");
    assertEquals(Arrays.asList("replica 2", "primary"), closed);
  }

  @Test
  public void testOpenedScannersClosesAllOnFailure() {
    List<String> closed = new ArrayList<>();
    AsyncClientScanner.OpenedScanners<String> scanners =
      new AsyncClientScanner.OpenedScanners<>(closed::add);
    scanners.add("replica 1");
    scanners.add("replica 2");
    scanners.complete(null);
    assertEquals(Arrays.asList("replica 1", "replica 2"), closed);
  }
}
