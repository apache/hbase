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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.filter.BinaryComparator;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.PrefixFilter;
import org.apache.hadoop.hbase.filter.SkipFilter;
import org.apache.hadoop.hbase.filter.WhileMatchFilter;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;
import org.apache.hbase.thirdparty.com.google.protobuf.CodedOutputStream;
import org.apache.hbase.thirdparty.com.google.protobuf.WireFormat;

import org.apache.hadoop.hbase.shaded.protobuf.generated.ComparatorProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.FilterProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;

/**
 * Verifies type validation, nesting depth bounds, and cumulative byte limits enforced by
 * ProtobufUtil during filter, comparator, and exception deserialization.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestProtobufUtilFilterDeserialization {

  static volatile boolean notAFilterInitialized = false;
  static volatile boolean notAFilterParsed = false;
  static volatile boolean notAThrowableInitialized = false;
  static volatile boolean notAThrowableConstructed = false;

  /**
   * Unrelated class exposing a static parseFrom method, used to verify that deserialization rejects
   * invalid types prior to static initialization or invocation.
   */
  public static class NotAFilter {
    static {
      notAFilterInitialized = true;
    }

    public static Filter parseFrom(byte[] bytes) {
      notAFilterParsed = true;
      return new PrefixFilter(bytes);
    }
  }

  /**
   * Non-Throwable class with a String constructor, used to verify that exception decoding rejects
   * invalid types before initialization or instantiation.
   */
  public static class NotAThrowable {
    static {
      notAThrowableInitialized = true;
    }

    public NotAThrowable(String message) {
      notAThrowableConstructed = true;
    }
  }

  @AfterEach
  public void tearDown() {
    ProtobufUtil.setFilterMaxNestingDepth(ProtobufUtil.DEFAULT_FILTER_MAX_NESTING_DEPTH);
    ProtobufUtil.setFilterMaxNestedBytes(ProtobufUtil.DEFAULT_FILTER_MAX_NESTED_BYTES);
    ProtobufUtil.setAllowFastReflectionFallthrough(true);
  }

  private static FilterProtos.Filter leaf() throws Exception {
    return ProtobufUtil.toFilter(new PrefixFilter(Bytes.toBytes("row")));
  }

  /**
   * Constructs a protobuf wire representation of nested FilterLists by concatenating immutable
   * ByteStrings so deep test trees build in linear time.
   */
  private static FilterProtos.Filter nestedFilterLists(int depth) throws Exception {
    return nestedFilterLists(depth, leaf().toByteString());
  }

  private static FilterProtos.Filter nestedFilterLists(int depth, ByteString leaf)
    throws Exception {
    // Filter wire fields: 1 = class name, 2 = serialized filter bytes
    ByteString name = FilterProtos.Filter.newBuilder().setName(FilterList.class.getName())
      .buildPartial().toByteString();
    ByteString filter = leaf;
    for (int i = 0; i < depth; i++) {
      filter = name.concat(lengthDelimited(2, filterList(filter)));
    }
    return FilterProtos.Filter.parseFrom(filter);
  }

  /** Encodes a FilterList wrapping the given serialized child filters. */
  private static ByteString filterList(ByteString... children) throws Exception {
    // FilterList wire fields: 1 = operator, 2 = repeated child filters
    ByteString list = FilterProtos.FilterList.newBuilder()
      .setOperator(FilterProtos.FilterList.Operator.MUST_PASS_ALL).build().toByteString();
    for (ByteString child : children) {
      list = list.concat(lengthDelimited(2, child));
    }
    return list;
  }

  private static ByteString prefixFilter(int prefixLength) throws Exception {
    return ProtobufUtil.toFilter(new PrefixFilter(new byte[prefixLength])).toByteString();
  }

  private static ByteString lengthDelimited(int field, ByteString payload) throws Exception {
    ByteString.Output out = ByteString.newOutput();
    CodedOutputStream cos = CodedOutputStream.newInstance(out);
    cos.writeTag(field, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    cos.writeUInt32NoTag(payload.size());
    cos.flush();
    return out.toByteString().concat(payload);
  }

  @Test
  public void testFilterFallthroughRejectsOtherClasses() throws Exception {
    FilterProtos.Filter proto = leaf().toBuilder().setName(NotAFilter.class.getName()).build();
    assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toFilter(proto));
    assertFalse(notAFilterInitialized, "Deserialization must not initialize the class");
    assertFalse(notAFilterParsed, "Deserialization must not call parseFrom");
  }

  @Test
  public void testComparatorFallthroughRejectsOtherClasses() throws Exception {
    ComparatorProtos.Comparator proto =
      ProtobufUtil.toComparator(new BinaryComparator(Bytes.toBytes("v"))).toBuilder()
        .setName(NotAFilter.class.getName()).build();
    assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toComparator(proto));
    assertFalse(notAFilterInitialized, "Deserialization must not initialize the class");
    assertFalse(notAFilterParsed, "Deserialization must not call parseFrom");
  }

  @Test
  public void testUnknownComparatorIsNotRetried() throws Exception {
    ComparatorProtos.Comparator proto =
      ProtobufUtil.toComparator(new BinaryComparator(Bytes.toBytes("v"))).toBuilder()
        .setName("org.example.NoSuchComparator").build();
    assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toComparator(proto));
  }

  @Test
  public void testNestingDepthLimit() throws Exception {
    ProtobufUtil.setFilterMaxNestingDepth(10);
    // Nine wrapping FilterLists plus the leaf filter reach the depth limit of 10.
    assertNotNull(ProtobufUtil.toFilter(nestedFilterLists(9)));

    DoNotRetryIOException e =
      assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toFilter(nestedFilterLists(10)));
    assertSame(DoNotRetryIOException.class, e.getClass());
    assertTrue(e.getMessage().contains(ProtobufUtil.FILTER_MAX_NESTING_DEPTH_KEY), e.getMessage());

    // Exception messages should remain constant regardless of excess nesting depth.
    DoNotRetryIOException deep = assertThrows(DoNotRetryIOException.class,
      () -> ProtobufUtil.toFilter(nestedFilterLists(1000)));
    assertEquals(e.getMessage(), deep.getMessage());

    // ThreadLocal depth tracking must reset cleanly after a rejected deserialization.
    assertNotNull(ProtobufUtil.toFilter(nestedFilterLists(9)));
  }

  @Test
  public void testNestingDepthLimitCountsAllWrappers() throws Exception {
    ProtobufUtil.setFilterMaxNestingDepth(3);
    Filter ok = new SkipFilter(new WhileMatchFilter(new PrefixFilter(Bytes.toBytes("row"))));
    assertNotNull(ProtobufUtil.toFilter(ProtobufUtil.toFilter(ok)));
    Filter tooDeep = new FilterList(ok);
    assertThrows(DoNotRetryIOException.class,
      () -> ProtobufUtil.toFilter(ProtobufUtil.toFilter(tooDeep)));
  }

  /**
   * Verifies that cumulative byte accounting rejects deep filters with large leaves before repeated
   * unpacking amplifies allocation within the depth limit.
   */
  @Test
  public void testNestedBytesLimit() throws Exception {
    // 99 levels around a 512 KB leaf stay within the depth limit but would copy ~50 MB without a
    // byte budget.
    FilterProtos.Filter deep = nestedFilterLists(98, prefixFilter(512 * 1024));
    DoNotRetryIOException e =
      assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toFilter(deep));
    assertSame(DoNotRetryIOException.class, e.getClass());
    assertTrue(e.getMessage().contains(ProtobufUtil.FILTER_MAX_NESTED_BYTES_KEY), e.getMessage());

    // Raising the byte allowance permits deserializing the same filter.
    ProtobufUtil.setFilterMaxNestedBytes(Long.MAX_VALUE);
    assertNotNull(ProtobufUtil.toFilter(deep));
  }

  /**
   * Verifies that the byte budget accumulates across completed sibling subtrees so wide filter
   * trees cannot bypass allocation bounds.
   */
  @Test
  public void testNestedBytesLimitCountsSiblings() throws Exception {
    ProtobufUtil.setFilterMaxNestedBytes(0);
    ByteString chain = nestedFilterLists(6, prefixFilter(16 * 1024)).toByteString();
    ByteString[] chains = new ByteString[16];
    Arrays.fill(chains, chain);
    FilterProtos.Filter wide = FilterProtos.Filter.newBuilder().setName(FilterList.class.getName())
      .setSerializedFilter(filterList(chains)).build();
    // Any single root-to-leaf path fits well within the budget. The whole tree sum exceeds it.
    long outerSize = wide.getSerializedFilter().size();
    assertTrue(outerSize + 7L * chain.size() < 4L * outerSize);
    assertThrows(DoNotRetryIOException.class, () -> ProtobufUtil.toFilter(wide));

    // Byte accounting is scoped per deserialization call and resets after failure.
    ProtobufUtil.setFilterMaxNestedBytes(ProtobufUtil.DEFAULT_FILTER_MAX_NESTED_BYTES);
    assertNotNull(ProtobufUtil.toFilter(wide));
  }

  /**
   * Verifies that typical multi-level filter trees fit within the multiplier based budget even with
   * no fixed byte allowance.
   */
  @Test
  public void testNestedBytesLimitAcceptsTypicalFilters() throws Exception {
    ProtobufUtil.setFilterMaxNestedBytes(0);
    ByteString[] prefixes = new ByteString[64];
    Arrays.fill(prefixes, prefixFilter(1024));
    // Two FilterList levels over many leaves unpack roughly three times the root payload size.
    ByteString inner = FilterProtos.Filter.newBuilder().setName(FilterList.class.getName())
      .setSerializedFilter(filterList(prefixes)).build().toByteString();
    FilterProtos.Filter outer = FilterProtos.Filter.newBuilder().setName(FilterList.class.getName())
      .setSerializedFilter(filterList(inner)).build();
    assertNotNull(ProtobufUtil.toFilter(outer));
  }

  /**
   * Verifies that a StackOverflowError on a constrained thread stack is surfaced as a
   * DoNotRetryIOException rather than an Error or retryable IOException.
   */
  @Test
  public void testStackOverflowIsNotRetried() throws Exception {
    ProtobufUtil.setFilterMaxNestingDepth(Integer.MAX_VALUE);
    ProtobufUtil.setFilterMaxNestedBytes(Long.MAX_VALUE);
    FilterProtos.Filter proto = nestedFilterLists(5000);
    AtomicReference<Throwable> result = new AtomicReference<>();
    Thread t = new Thread(null, () -> {
      try {
        ProtobufUtil.toFilter(proto);
      } catch (Throwable e) {
        result.set(e);
      }
      // Use 5000 levels to ensure stack exhaustion even when the JVM rounds the requested 128 KB
      // stack size upward.
    }, "small-stack", 128 * 1024);
    t.start();
    t.join();
    assertNotNull(result.get(), "Expected deserialization to fail");
    assertSame(DoNotRetryIOException.class, result.get().getClass(), result.get().toString());
  }

  @Test
  public void testExceptionOfOtherClassIsNotConstructed() throws Exception {
    HBaseProtos.NameBytesPair parameter = HBaseProtos.NameBytesPair.newBuilder()
      .setName(NotAThrowable.class.getName()).setValue(ByteString.copyFromUtf8("message")).build();
    assertThrows(IOException.class, () -> ProtobufUtil.toException(parameter));
    assertFalse(notAThrowableInitialized, "Decoding must not initialize the class");
    assertFalse(notAThrowableConstructed, "Decoding must not construct the class");

    // Valid Throwable subclasses continue to deserialize normally.
    HBaseProtos.NameBytesPair valid =
      parameter.toBuilder().setName(DoNotRetryIOException.class.getName()).build();
    Throwable t = ProtobufUtil.toException(valid);
    assertSame(DoNotRetryIOException.class, t.getClass());
    assertEquals("message", t.getMessage());
  }
}
