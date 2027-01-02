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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.RequestConverter;
import org.apache.hadoop.hbase.shaded.protobuf.ResponseConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MultiRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionAction;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;

/**
 * Verifies that {@link org.apache.hadoop.hbase.regionserver.RSRpcServices} rejects empty atomic or
 * conditional {@link RegionAction}s.
 */
@Tag(MediumTests.TAG)
@Tag(ClientTests.TAG)
public class TestMultiEmptyRowMutations {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final TableName TABLE_NAME = TableName.valueOf("TestMultiEmptyRowMutations");
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");
  private static final byte[] ROW = Bytes.toBytes("row");
  private static final byte[] GOOD_ROW = Bytes.toBytes("good");
  private static final byte[] VALUE = Bytes.toBytes("value");

  private static HRegion region;
  private static HRegionServer rs;

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.createTable(TABLE_NAME, FAMILY);
    region = TEST_UTIL.getMiniHBaseCluster().getRegions(TABLE_NAME).get(0);
    rs = TEST_UTIL.getMiniHBaseCluster().getRegionServer(
      TEST_UTIL.getMiniHBaseCluster().getServerHoldingRegion(TABLE_NAME, regionName()));
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    TEST_UTIL.shutdownMiniCluster();
  }

  private static byte[] regionName() {
    return region.getRegionInfo().getRegionName();
  }

  private static RegionAction.Builder regionActionBuilder() {
    return RequestConverter.getRegionActionBuilderWithRegion(RegionAction.newBuilder(),
      regionName());
  }

  private static RegionAction goodPut() throws Exception {
    Put put = new Put(GOOD_ROW).addColumn(FAMILY, QUALIFIER, VALUE);
    return regionActionBuilder()
      .addAction(ClientProtos.Action.newBuilder().setIndex(0)
        .setMutation(ProtobufUtil.toMutation(ClientProtos.MutationProto.MutationType.PUT, put)))
      .build();
  }

  // Condition targeting a nonexistent row so it always evaluates to false.
  private static ClientProtos.Condition falseCondition() throws Exception {
    return ProtobufUtil.toCondition(ROW, FAMILY, QUALIFIER, CompareOperator.EQUAL, VALUE,
      TimeRange.allTime());
  }

  private static void assertRejected(RegionActionResult result) throws Exception {
    assertTrue(result.hasException(), result.toString());
    assertEquals(0, result.getResultOrExceptionCount());
    assertFalse(result.getProcessed());
    Throwable t = ProtobufUtil.toException(result.getException());
    assertInstanceOf(DoNotRetryIOException.class, t);
  }

  /**
   * Verifies that the response decodes cleanly and that rejecting an empty {@link RegionAction}
   * does not affect sibling actions in the same multi request.
   */
  private static void assertOtherActionSucceeds(MultiRequest request,
    ClientProtos.MultiResponse response) throws Exception {
    assertEquals(2, response.getRegionActionResultCount());
    RegionActionResult good = response.getRegionActionResult(1);
    assertFalse(good.hasException());
    assertEquals(1, good.getResultOrExceptionCount());
    MultiResponse results = ResponseConverter.getResults(request, response, null);
    assertInstanceOf(DoNotRetryIOException.class, results.getException(regionName()));
    Map<Integer, Object> regionResults = results.getResults().get(regionName()).result;
    assertInstanceOf(Result.class, regionResults.get(0));
    try (Table table = TEST_UTIL.getConnection().getTable(TABLE_NAME)) {
      assertTrue(table.exists(new Get(GOOD_ROW)));
      table.delete(new Delete(GOOD_ROW));
    }
  }

  @Test
  public void testEmptyAtomicRegionAction() throws Exception {
    MultiRequest request = MultiRequest.newBuilder()
      .addRegionAction(regionActionBuilder().setAtomic(true)).addRegionAction(goodPut()).build();

    ClientProtos.MultiResponse response = rs.getRSRpcServices().multi(null, request);

    assertRejected(response.getRegionActionResult(0));
    assertOtherActionSucceeds(request, response);
  }

  @Test
  public void testEmptyConditionalRegionAction() throws Exception {
    MultiRequest request = MultiRequest.newBuilder()
      .addRegionAction(regionActionBuilder().setAtomic(true).setCondition(falseCondition()))
      .addRegionAction(goodPut()).build();

    ClientProtos.MultiResponse response = rs.getRSRpcServices().multi(null, request);

    // Reject rather than reporting success without evaluating the condition.
    assertRejected(response.getRegionActionResult(0));
    assertOtherActionSucceeds(request, response);
  }

  @Test
  public void testEmptyConditionalRegionActionFromOldClient() throws Exception {
    // Legacy clients attach the condition to MultiRequest rather than RegionAction.
    MultiRequest request = MultiRequest.newBuilder().setCondition(falseCondition())
      .addRegionAction(regionActionBuilder().setAtomic(true)).build();

    ClientProtos.MultiResponse response = rs.getRSRpcServices().multi(null, request);

    assertFalse(response.getProcessed());
    assertEquals(1, response.getRegionActionResultCount());
    assertRejected(response.getRegionActionResult(0));
  }
}
