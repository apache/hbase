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

import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.quotas.SpaceLimitingException;
import org.apache.hadoop.hbase.quotas.SpaceViolationPolicy;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;

import org.apache.hadoop.hbase.shaded.protobuf.ResponseConverter;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MultiRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionAction;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.ResultOrException;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;

/**
 * Verifies that {@link SpaceLimitingException} is resolvable from {@code hbase-client} alone and
 * decodes to its concrete nonretryable type in multi responses.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestSpaceLimitingExceptionDecoding {

  private static final byte[] REGION_1 = Bytes.toBytes("region1");

  @Test
  public void testSpaceLimitingExceptionDecodes() throws Exception {
    // Ensure space quota rejections decode as SpaceLimitingException (a DoNotRetryIOException)
    // rather than falling back to a retriable generic exception.
    SpaceLimitingException sent = new SpaceLimitingException(SpaceViolationPolicy.NO_INSERTS.name(),
      "Puts are disallowed due to a space quota.");
    MultiRequest request = MultiRequest.newBuilder()
      .addRegionAction(RegionAction.newBuilder()
        .setRegion(HBaseProtos.RegionSpecifier.newBuilder()
          .setType(HBaseProtos.RegionSpecifier.RegionSpecifierType.REGION_NAME)
          .setValue(ByteString.copyFrom(REGION_1)))
        .addAction(ClientProtos.Action.newBuilder().setIndex(0)
          .setGet(ClientProtos.Get.newBuilder().setRow(ByteString.copyFromUtf8("row0")))))
      .build();
    ClientProtos.MultiResponse response = ClientProtos.MultiResponse.newBuilder()
      .addRegionActionResult(RegionActionResult.newBuilder().addResultOrException(ResultOrException
        .newBuilder().setIndex(0).setException(ResponseConverter.buildException(sent))))
      .build();

    MultiResponse results = ResponseConverter.getResults(request, response, null);

    Object decoded = results.getResults().get(REGION_1).result.get(0);
    SpaceLimitingException e = assertInstanceOf(SpaceLimitingException.class, decoded);
    assertInstanceOf(DoNotRetryIOException.class, e);
    assertEquals(SpaceViolationPolicy.NO_INSERTS.name(), e.getViolationPolicy());
  }
}
