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
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseIOException;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.ResponseConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MultiRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionAction;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ResultOrException;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos.NameBytesPair;

/**
 * Verifies that an unresolvable exception class in a {@link ClientProtos.MultiResponse} entry is
 * isolated to its action or region rather than aborting response decoding.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestMultiResponseExceptionDecoding {

  private static final String UNKNOWN_CLASS = "org.example.NoSuchServerException";

  private static final byte[] REGION_1 = Bytes.toBytes("region1");

  private static final byte[] REGION_2 = Bytes.toBytes("region2");

  private static RegionAction regionAction(byte[] regionName, int actionCount) {
    RegionAction.Builder builder = RegionAction.newBuilder()
      .setRegion(HBaseProtos.RegionSpecifier.newBuilder()
        .setType(HBaseProtos.RegionSpecifier.RegionSpecifierType.REGION_NAME)
        .setValue(ByteString.copyFrom(regionName)));
    for (int i = 0; i < actionCount; i++) {
      builder.addAction(ClientProtos.Action.newBuilder().setIndex(i)
        .setGet(ClientProtos.Get.newBuilder().setRow(ByteString.copyFromUtf8("row" + i))));
    }
    return builder.build();
  }

  private static NameBytesPair exception(String className, String message) {
    return NameBytesPair.newBuilder().setName(className).setValue(ByteString.copyFromUtf8(message))
      .build();
  }

  private static ResultOrException result(int index) {
    return ResultOrException.newBuilder().setIndex(index)
      .setResult(ProtobufUtil.toResult(Result.EMPTY_RESULT)).build();
  }

  private static void assertUndecodable(Throwable t, String message) {
    assertInstanceOf(HBaseIOException.class, t);
    // Unknown remote exceptions remain retriable since permanence cannot be determined.
    assertFalse(t instanceof DoNotRetryIOException, "Unexpected do-not-retry type: " + t);
    assertTrue(t.getMessage().contains(UNKNOWN_CLASS), t.getMessage());
    assertTrue(t.getMessage().contains(message), t.getMessage());
  }

  @Test
  public void testUnknownActionExceptionFailsOnlyItsAction() throws Exception {
    MultiRequest request = MultiRequest.newBuilder().addRegionAction(regionAction(REGION_1, 3))
      .addRegionAction(regionAction(REGION_2, 1)).build();
    ClientProtos.MultiResponse response = ClientProtos.MultiResponse.newBuilder()
      .addRegionActionResult(RegionActionResult.newBuilder().addResultOrException(result(0))
        .addResultOrException(ResultOrException.newBuilder().setIndex(1)
          .setException(exception(UNKNOWN_CLASS, "action failed")))
        .addResultOrException(result(2)))
      .addRegionActionResult(RegionActionResult.newBuilder().addResultOrException(result(0)))
      .build();

    MultiResponse results = ResponseConverter.getResults(request, response, null);

    assertTrue(results.getExceptions().isEmpty());
    Map<Integer, Object> region1 = results.getResults().get(REGION_1).result;
    assertEquals(3, region1.size());
    assertInstanceOf(Result.class, region1.get(0));
    assertUndecodable((Throwable) region1.get(1), "action failed");
    assertInstanceOf(Result.class, region1.get(2));
    Map<Integer, Object> region2 = results.getResults().get(REGION_2).result;
    assertEquals(1, region2.size());
    assertInstanceOf(Result.class, region2.get(0));
  }

  @Test
  public void testUnknownRegionExceptionFailsOnlyItsRegion() throws Exception {
    MultiRequest request = MultiRequest.newBuilder().addRegionAction(regionAction(REGION_1, 1))
      .addRegionAction(regionAction(REGION_2, 1)).build();
    ClientProtos.MultiResponse response = ClientProtos.MultiResponse.newBuilder()
      .addRegionActionResult(
        RegionActionResult.newBuilder().setException(exception(UNKNOWN_CLASS, "region failed")))
      .addRegionActionResult(RegionActionResult.newBuilder().addResultOrException(result(0)))
      .build();

    MultiResponse results = ResponseConverter.getResults(request, response, null);

    assertEquals(1, results.getExceptions().size());
    assertUndecodable(results.getException(REGION_1), "region failed");
    assertInstanceOf(Result.class, results.getResults().get(REGION_2).result.get(0));
  }
}
