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
package org.apache.hadoop.hbase.shaded.protobuf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Collections;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.ClientInternalHelper;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.filter.BinaryComparator;
import org.apache.hadoop.hbase.filter.ByteArrayComparable;
import org.apache.hadoop.hbase.filter.SubstringComparator;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;

import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.MutationProto.MutationType;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;

/** Verifies ProtobufUtil conversion of checkAndMutate conditions. */
@Tag(SmallTests.TAG)
public class TestProtobufUtilCheckAndMutate {

  /**
   * Verifies that deserialized checkAndMutate conditions retain their original comparator type.
   */
  @Test
  public void testToCheckAndMutateKeepsComparator() throws IOException {
    byte[] row = Bytes.toBytes("row");
    byte[] family = Bytes.toBytes("f");
    byte[] qualifier = Bytes.toBytes("q");
    ClientProtos.Condition condition = ClientProtos.Condition.newBuilder()
      .setRow(ByteString.copyFrom(row)).setFamily(ByteString.copyFrom(family))
      .setQualifier(ByteString.copyFrom(qualifier)).setCompareType(HBaseProtos.CompareType.EQUAL)
      .setComparator(ProtobufUtil.toComparator(new SubstringComparator("bc"))).build();
    Put put = new Put(row).addColumn(family, qualifier, Bytes.toBytes("v"));

    CheckAndMutate fromProto = ProtobufUtil.toCheckAndMutate(condition,
      ProtobufUtil.toMutation(MutationType.PUT, put), null);
    assertSubstringComparator(fromProto);
    CheckAndMutate fromList =
      ProtobufUtil.toCheckAndMutate(condition, Collections.singletonList(put));
    assertSubstringComparator(fromList);

    // Conditions constructed from raw value bytes default to BinaryComparator.
    CheckAndMutate plain = CheckAndMutate.newBuilder(row)
      .ifMatches(family, qualifier, CompareOperator.EQUAL, Bytes.toBytes("bc")).build(put);
    ByteArrayComparable comparator = ClientInternalHelper.getComparator(plain);
    assertTrue(comparator instanceof BinaryComparator);
    assertArrayEquals(Bytes.toBytes("bc"), comparator.getValue());
  }

  private static void assertSubstringComparator(CheckAndMutate checkAndMutate) {
    ByteArrayComparable comparator = ClientInternalHelper.getComparator(checkAndMutate);
    assertTrue(comparator instanceof SubstringComparator, "comparator is " + comparator);
    assertEquals(0, comparator.compareTo(Bytes.toBytes("abcd")));
    assertArrayEquals(comparator.getValue(), checkAndMutate.getValue());
  }
}
