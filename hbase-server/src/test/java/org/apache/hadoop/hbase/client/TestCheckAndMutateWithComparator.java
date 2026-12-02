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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Collections;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.filter.ByteArrayComparable;
import org.apache.hadoop.hbase.filter.RegexStringComparator;
import org.apache.hadoop.hbase.filter.SubstringComparator;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.ipc.BlockingRpcCallback;
import org.apache.hadoop.hbase.ipc.HBaseRpcControllerImpl;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;
import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.RequestConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos.RegionSpecifier.RegionSpecifierType;

/**
 * Verifies that server side checkAndMutate execution honors the comparator type supplied in column
 * conditions, exercising patterns that match under the specified comparator semantics but would
 * fail plain binary equality.
 */
@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestCheckAndMutateWithComparator {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  private static final TableName TABLE_NAME =
    TableName.valueOf(TestCheckAndMutateWithComparator.class.getSimpleName());

  private static final byte[] CF = Bytes.toBytes("cf");

  private static final byte[] CQ = Bytes.toBytes("cq");

  private static final byte[] OLD_VALUE = Bytes.toBytes("abcd");

  private static final byte[] NEW_VALUE = Bytes.toBytes("new");

  private static Table TABLE;

  private static HRegion REGION;

  private static AsyncConnectionImpl CONN;

  private static ClientProtos.ClientService.Interface STUB;

  @BeforeAll
  public static void setUp() throws Exception {
    UTIL.startMiniCluster(1);
    TABLE = UTIL.createTable(TABLE_NAME, CF);
    UTIL.waitTableAvailable(TABLE_NAME);
    REGION = UTIL.getHBaseCluster().getRegions(TABLE_NAME).get(0);
    CONN =
      (AsyncConnectionImpl) ConnectionFactory.createAsyncConnection(UTIL.getConfiguration()).get();
    STUB = CONN.getRegionServerStub(UTIL.getHBaseCluster().getRegionServer(0).getServerName());
  }

  @AfterAll
  public static void tearDown() throws Exception {
    Closeables.close(TABLE, true);
    Closeables.close(CONN, true);
    UTIL.shutdownMiniCluster();
  }

  private static byte[] prepareRow(String name) throws IOException {
    byte[] row = Bytes.toBytes(name);
    TABLE.put(new Put(row).addColumn(CF, CQ, OLD_VALUE));
    return row;
  }

  private static byte[] getValue(byte[] row) throws IOException {
    return TABLE.get(new Get(row).addColumn(CF, CQ)).getValue(CF, CQ);
  }

  private static ClientProtos.Condition condition(byte[] row, HBaseProtos.CompareType compareType,
    ByteArrayComparable comparator) {
    return ClientProtos.Condition.newBuilder().setRow(ByteString.copyFrom(row))
      .setFamily(ByteString.copyFrom(CF)).setQualifier(ByteString.copyFrom(CQ))
      .setCompareType(compareType).setComparator(ProtobufUtil.toComparator(comparator)).build();
  }

  private static HBaseProtos.RegionSpecifier regionSpecifier() {
    return RequestConverter.buildRegionSpecifier(RegionSpecifierType.REGION_NAME,
      REGION.getRegionInfo().getRegionName());
  }

  private static boolean mutate(byte[] row, ClientProtos.Condition condition) throws IOException {
    ClientProtos.MutateRequest request =
      ClientProtos.MutateRequest.newBuilder().setRegion(regionSpecifier()).setCondition(condition)
        .setMutation(
          ProtobufUtil.toMutation(MutationType.PUT, new Put(row).addColumn(CF, CQ, NEW_VALUE)))
        .build();
    BlockingRpcCallback<ClientProtos.MutateResponse> callback = new BlockingRpcCallback<>();
    HBaseRpcControllerImpl controller = new HBaseRpcControllerImpl();
    STUB.mutate(controller, request, callback);
    ClientProtos.MutateResponse response = callback.get();
    if (controller.failed()) {
      throw controller.getFailed();
    }
    return response.getProcessed();
  }

  private static boolean multi(byte[] row, ClientProtos.Condition condition) throws IOException {
    ClientProtos.Action action = ClientProtos.Action.newBuilder().setIndex(0)
      .setMutation(
        ProtobufUtil.toMutation(MutationType.PUT, new Put(row).addColumn(CF, CQ, NEW_VALUE)))
      .build();
    ClientProtos.RegionAction regionAction =
      ClientProtos.RegionAction.newBuilder().setRegion(regionSpecifier()).setAtomic(true)
        .setCondition(condition).addAction(action).build();
    ClientProtos.MultiRequest request =
      ClientProtos.MultiRequest.newBuilder().addRegionAction(regionAction).build();
    BlockingRpcCallback<ClientProtos.MultiResponse> callback = new BlockingRpcCallback<>();
    HBaseRpcControllerImpl controller = new HBaseRpcControllerImpl();
    STUB.multi(controller, request, callback);
    ClientProtos.MultiResponse response = callback.get();
    if (controller.failed()) {
      throw controller.getFailed();
    }
    ClientProtos.RegionActionResult result = response.getRegionActionResult(0);
    assertFalse(result.hasException(), () -> "unexpected exception " + result.getException());
    return result.getProcessed();
  }

  @Test
  public void testMutateWithSubstringComparator() throws IOException {
    byte[] row = prepareRow("mutateSubstring");
    assertTrue(
      mutate(row, condition(row, HBaseProtos.CompareType.EQUAL, new SubstringComparator("bc"))));
    assertArrayEquals(NEW_VALUE, getValue(row));
  }

  @Test
  public void testMutateWithRegexStringComparator() throws IOException {
    byte[] row = prepareRow("mutateRegex");
    assertTrue(
      mutate(row, condition(row, HBaseProtos.CompareType.EQUAL, new RegexStringComparator("^ab"))));
    assertArrayEquals(NEW_VALUE, getValue(row));
  }

  @Test
  public void testMutateWithSubstringComparatorNoMatch() throws IOException {
    byte[] row = prepareRow("mutateSubstringNoMatch");
    assertFalse(
      mutate(row, condition(row, HBaseProtos.CompareType.EQUAL, new SubstringComparator("zz"))));
    assertArrayEquals(OLD_VALUE, getValue(row));
  }

  @Test
  public void testMultiWithSubstringComparator() throws IOException {
    byte[] row = prepareRow("multiSubstring");
    assertTrue(
      multi(row, condition(row, HBaseProtos.CompareType.EQUAL, new SubstringComparator("bc"))));
    assertArrayEquals(NEW_VALUE, getValue(row));
  }

  @SuppressWarnings("deprecation")
  @Test
  public void testRegionApiWithSubstringComparator() throws IOException {
    byte[] row = prepareRow("regionSubstring");
    assertTrue(
      REGION.checkAndMutate(row, CF, CQ, CompareOperator.EQUAL, new SubstringComparator("bc"),
        TimeRange.allTime(), new Put(row).addColumn(CF, CQ, NEW_VALUE)));
    assertArrayEquals(NEW_VALUE, getValue(row));

    row = prepareRow("regionRowMutationsSubstring");
    assertTrue(REGION.checkAndRowMutate(row, CF, CQ, CompareOperator.EQUAL,
      new SubstringComparator("bc"), TimeRange.allTime(),
      RowMutations.of(Collections.singletonList(new Put(row).addColumn(CF, CQ, NEW_VALUE)))));
    assertArrayEquals(NEW_VALUE, getValue(row));
  }
}
