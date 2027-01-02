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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.exceptions.OutOfOrderScannerNextException;
import org.apache.hadoop.hbase.ipc.BlockingRpcCallback;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.ipc.HBaseRpcControllerImpl;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.ipc.RemoteException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;

import org.apache.hadoop.hbase.shaded.protobuf.RequestConverter;
import org.apache.hadoop.hbase.shaded.protobuf.ResponseConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ScanResponse;

/**
 * Verifies call sequence validation for scan requests arriving at a recently exhausted region
 * scanner, ensuring trailing requests with the next expected sequence number return empty results
 * while retries of the closing call fail with {@link OutOfOrderScannerNextException}.
 */
@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestScanClosedScannerCallSeq {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  private static final TableName TABLE_NAME = TableName.valueOf("test");

  private static final byte[] CF = Bytes.toBytes("cf");

  private static final byte[] CQ = Bytes.toBytes("cq");

  private static final int COUNT = 10;

  private static RegionInfo HRI;

  private static AsyncConnectionImpl CONN;

  private static ClientProtos.ClientService.Interface STUB;

  @BeforeAll
  public static void setUp() throws Exception {
    UTIL.startMiniCluster(1);
    try (Table table = UTIL.createTable(TABLE_NAME, CF)) {
      for (int i = 0; i < COUNT; i++) {
        table.put(new Put(Bytes.toBytes(i)).addColumn(CF, CQ, Bytes.toBytes(i)));
      }
    }
    HRI = UTIL.getAdmin().getRegions(TABLE_NAME).get(0);
    CONN =
      (AsyncConnectionImpl) ConnectionFactory.createAsyncConnection(UTIL.getConfiguration()).get();
    STUB = CONN.getRegionServerStub(UTIL.getHBaseCluster().getRegionServer(0).getServerName());
  }

  @AfterAll
  public static void tearDown() throws Exception {
    Closeables.close(CONN, true);
    UTIL.shutdownMiniCluster();
  }

  private ScanResponse scan(HBaseRpcController hrc, ScanRequest req) throws IOException {
    BlockingRpcCallback<ScanResponse> callback = new BlockingRpcCallback<>();
    STUB.scan(hrc, req, callback);
    return callback.get();
  }

  private ScanResponse next(long scannerId, long nextCallSeq) throws IOException {
    HBaseRpcController hrc = new HBaseRpcControllerImpl();
    ScanResponse resp = scan(hrc,
      RequestConverter.buildScanRequest(scannerId, COUNT, false, nextCallSeq, false, false, -1));
    assertFalse(hrc.failed(), () -> "Unexpected failure: " + hrc.getFailed());
    assertNotNull(resp);
    assertEquals(0, ResponseConverter.getResults(hrc.cellScanner(), resp).length);
    assertFalse(resp.getMoreResults());
    return resp;
  }

  private void assertOutOfOrder(long scannerId, long nextCallSeq) throws IOException {
    HBaseRpcController hrc = new HBaseRpcControllerImpl();
    scan(hrc,
      RequestConverter.buildScanRequest(scannerId, COUNT, false, nextCallSeq, false, false, -1));
    assertTrue(hrc.failed());
    IOException error = hrc.getFailed();
    assertInstanceOf(RemoteException.class, error);
    assertEquals(OutOfOrderScannerNextException.class.getName(),
      ((RemoteException) error).getClassName());
  }

  @Test
  public void testScannerClosedByNextCall() throws IOException {
    HBaseRpcController hrc = new HBaseRpcControllerImpl();
    ScanResponse resp =
      scan(hrc, RequestConverter.buildScanRequest(HRI.getRegionName(), new Scan(), 0, false));
    assertFalse(hrc.failed());
    assertTrue(resp.getMoreResultsInRegion());
    long scannerId = resp.getScannerId();
    // Consume half the rows to keep the scanner open.
    hrc.reset();
    resp = scan(hrc,
      RequestConverter.buildScanRequest(scannerId, COUNT / 2, false, 0, false, false, -1));
    assertFalse(hrc.failed());
    assertEquals(COUNT / 2, ResponseConverter.getResults(hrc.cellScanner(), resp).length);
    assertTrue(resp.getMoreResultsInRegion());
    // Consume the remaining rows, exhausting and closing the scanner.
    hrc.reset();
    resp = scan(hrc,
      RequestConverter.buildScanRequest(scannerId, COUNT + 1, false, 1, false, false, -1));
    assertFalse(hrc.failed());
    assertEquals(COUNT / 2, ResponseConverter.getResults(hrc.cellScanner(), resp).length);
    assertFalse(resp.getMoreResultsInRegion());
    // Retrying the closing call sequence must fail so clients do not silently miss its rows.
    assertOutOfOrder(scannerId, 1);
    // A trailing request with the next expected sequence number succeeds with an empty response.
    next(scannerId, 2);
    // Sequence numbers beyond the expected next call are rejected as out of order.
    assertOutOfOrder(scannerId, 3);
  }

  @Test
  public void testScannerClosedByOpenCall() throws IOException {
    HBaseRpcController hrc = new HBaseRpcControllerImpl();
    ScanResponse resp = scan(hrc,
      RequestConverter.buildScanRequest(HRI.getRegionName(), new Scan(), COUNT + 1, false));
    assertFalse(hrc.failed());
    assertEquals(COUNT, ResponseConverter.getResults(hrc.cellScanner(), resp).length);
    assertFalse(resp.getMoreResultsInRegion());
    assertTrue(resp.hasScannerId());
    long scannerId = resp.getScannerId();
    // Open requests carry no call sequence number, so the first trailing next call expects 0.
    next(scannerId, 0);
    assertOutOfOrder(scannerId, 1);
  }
}
