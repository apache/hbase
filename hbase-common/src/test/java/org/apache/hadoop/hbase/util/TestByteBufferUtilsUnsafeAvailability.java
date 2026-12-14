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
package org.apache.hadoop.hbase.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mockStatic;

import java.nio.ByteBuffer;
import org.apache.hadoop.hbase.ByteBufferKeyValue;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.unsafe.HBasePlatformDependent;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import org.apache.hbase.thirdparty.io.netty.util.internal.PlatformDependent;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestByteBufferUtilsUnsafeAvailability {

  @BeforeAll
  public static void disableNettyUnsafe() {
    assumeTrue(HBasePlatformDependent.isUnsafeAvailable(),
      "This regression requires HBase Unsafe to remain available");
    assertTrue(UnsafeAccess.BYTE_ARRAY_BASE_OFFSET >= 0);
    try (MockedStatic<PlatformDependent> mocked = mockStatic(PlatformDependent.class)) {
      mocked.when(PlatformDependent::hasUnsafe).thenReturn(false);
      assertTrue(HBasePlatformDependent.isUnsafeAvailable());
      assertFalse(PlatformDependent.hasUnsafe());
      assertFalse(UnsafeAvailability.UNSAFE_AVAIL);
      assertFalse(UnsafeAvailability.UNSAFE_UNALIGNED);
    }
  }

  @Test
  public void testPrimitives() {
    for (ByteBuffer buffer : buffers()) {
      ByteBufferUtils.putByte(buffer, 1, (byte) 42);
      assertEquals((byte) 42, ByteBufferUtils.toByte(buffer, 1));
      ByteBufferUtils.putShort(buffer, 1, (short) 0x1234);
      assertEquals((short) 0x1234, ByteBufferUtils.toShort(buffer, 1));
      ByteBufferUtils.putInt(buffer, 3, 0x12345678);
      assertEquals(0x12345678, ByteBufferUtils.toInt(buffer, 3));
      assertEquals(0x78563412, LittleEndianBytes.toInt(buffer, 3));
      ByteBufferUtils.putLong(buffer, 9, 0x123456789abcdef0L);
      assertEquals(0x123456789abcdef0L, ByteBufferUtils.toLong(buffer, 9));
    }
  }

  @Test
  public void testCopyCompareAndCommonPrefix() {
    byte[] bytes = new byte[32];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (i * 3 + 7);
    }
    for (ByteBuffer buffer : buffers()) {
      ByteBufferUtils.copyFromArrayToBuffer(buffer, 3, bytes, 0, bytes.length);
      assertEquals(0, ByteBufferUtils.compareTo(bytes, 0, bytes.length, buffer, 3, bytes.length));
      assertEquals(bytes.length,
        ByteBufferUtils.findCommonPrefix(buffer, 3, bytes.length, bytes, 0, bytes.length));
      for (ByteBuffer other : buffers()) {
        ByteBufferUtils.copyFromBufferToBuffer(buffer, other, 3, 1, bytes.length);
        byte[] actual = new byte[bytes.length];
        ByteBufferUtils.copyFromBufferToArray(actual, other, 1, 0, actual.length);
        assertArrayEquals(bytes, actual);
        assertEquals(0, ByteBufferUtils.compareTo(buffer, 3, bytes.length, other, 1, bytes.length));
        assertEquals(bytes.length,
          ByteBufferUtils.findCommonPrefix(buffer, 3, bytes.length, other, 1, bytes.length));
        ByteBufferUtils.putByte(other, bytes.length, (byte) (bytes[bytes.length - 1] + 1));
        assertTrue(ByteBufferUtils.compareTo(buffer, 3, bytes.length, other, 1, bytes.length) < 0);
        assertEquals(bytes.length - 1,
          ByteBufferUtils.findCommonPrefix(buffer, 3, bytes.length, other, 1, bytes.length));
      }
    }
  }

  @Test
  public void testCellHashing() {
    KeyValue cell = new KeyValue(Bytes.toBytes("row-key-for-test"), Bytes.toBytes("f"),
      Bytes.toBytes("qualifier-for-test"), Bytes.toBytes("value"));
    ByteBuffer buffer = ByteBuffer.allocateDirect(cell.getLength() + 3);
    buffer.position(3);
    buffer.put(cell.getBuffer(), cell.getOffset(), cell.getLength());
    ByteBufferKeyValue directCell = new ByteBufferKeyValue(buffer, 3, cell.getLength());
    checkHashKey(new RowBloomHashKey(cell), new RowBloomHashKey(directCell));
    checkHashKey(new RowColBloomHashKey(cell), new RowColBloomHashKey(directCell));
  }

  private static void checkHashKey(CellHashKey expected, CellHashKey actual) {
    for (int i = 0; i <= expected.length() - Integer.BYTES; i++) {
      assertEquals(expected.getIntLE(i), actual.getIntLE(i));
    }
  }

  private static ByteBuffer[] buffers() {
    ByteBuffer heapSlice = ByteBuffer.allocate(43);
    heapSlice.position(3);
    ByteBuffer directSlice = ByteBuffer.allocateDirect(43);
    directSlice.position(3);
    return new ByteBuffer[] { ByteBuffer.allocate(40), ByteBuffer.allocateDirect(40),
      heapSlice.slice(), directSlice.slice() };
  }
}
