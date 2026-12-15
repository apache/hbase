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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.hadoop.io.WritableUtils;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BytesTestBase {

  private static final Logger LOG = LoggerFactory.getLogger(BytesTestBase.class);

  @Test
  public void testShort() throws Exception {
    for (short n : Arrays.asList(Short.MIN_VALUE, (short) -100, (short) -1, (short) 0, (short) 1,
      (short) 300, Short.MAX_VALUE)) {
      byte[] bytes = Bytes.toBytes(n);
      assertEquals(Bytes.toShort(bytes, 0, bytes.length), n);
    }
  }

  @Test
  public void testNullHashCode() {
    byte[] b = null;
    Exception ee = null;
    try {
      Bytes.hashCode(b);
    } catch (Exception e) {
      ee = e;
    }
    assertNotNull(ee);
  }

  @Test
  public void testAdd() {
    byte[] a = { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    byte[] b = { 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
    byte[] c = { 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2 };
    byte[] result1 = Bytes.add(a, b, c);
    byte[] result2 = Bytes.add(new byte[][] { a, b, c });
    assertEquals(0, Bytes.compareTo(result1, result2));
  }

  @Test
  public void testSplit() {
    byte[] lowest = Bytes.toBytes("AAA");
    byte[] middle = Bytes.toBytes("CCC");
    byte[] highest = Bytes.toBytes("EEE");
    byte[][] parts = Bytes.split(lowest, highest, 1);
    for (byte[] bytes : parts) {
      LOG.info(Bytes.toString(bytes));
    }
    assertEquals(3, parts.length);
    assertTrue(Bytes.equals(parts[1], middle));
    // Now divide into three parts. Change highest so split is even.
    highest = Bytes.toBytes("DDD");
    parts = Bytes.split(lowest, highest, 2);
    for (byte[] part : parts) {
      LOG.info(Bytes.toString(part));
    }
    assertEquals(4, parts.length);
    // Assert that 3rd part is 'CCC'.
    assertTrue(Bytes.equals(parts[2], middle));
  }

  @Test
  public void testSplit2() {
    // More split tests.
    byte[] lowest = Bytes.toBytes("http://A");
    byte[] highest = Bytes.toBytes("http://z");
    byte[] middle = Bytes.toBytes("http://]");
    byte[][] parts = Bytes.split(lowest, highest, 1);
    for (byte[] part : parts) {
      LOG.info(Bytes.toString(part));
    }
    assertEquals(3, parts.length);
    assertTrue(Bytes.equals(parts[1], middle));
  }

  @Test
  public void testSplit3() {
    // Test invalid split cases
    byte[] low = { 1, 1, 1 };
    byte[] high = { 1, 1, 3 };

    // If swapped, should throw IAE
    try {
      Bytes.split(high, low, 1);
      fail("Should not be able to split if low > high");
    } catch (IllegalArgumentException iae) {
      // Correct
    }

    // Single split should work
    byte[][] parts = Bytes.split(low, high, 1);
    for (int i = 0; i < parts.length; i++) {
      LOG.info("" + i + " -> " + Bytes.toStringBinary(parts[i]));
    }
    assertEquals(3, parts.length, "Returned split should have 3 parts but has " + parts.length);

    // If split more than once, use additional byte to split
    parts = Bytes.split(low, high, 2);
    assertNotNull(parts, "Split with an additional byte");
    assertEquals(parts.length, low.length + 1);

    // Split 0 times should throw IAE
    try {
      Bytes.split(low, high, 0);
      fail("Should not be able to split 0 times");
    } catch (IllegalArgumentException iae) {
      // Correct
    }
  }

  @Test
  public void testToInt() {
    int[] ints = { -1, 123, Integer.MIN_VALUE, Integer.MAX_VALUE };
    for (int anInt : ints) {
      byte[] b = Bytes.toBytes(anInt);
      assertEquals(anInt, Bytes.toInt(b));
      byte[] b2 = bytesWithOffset(b);
      assertEquals(anInt, Bytes.toInt(b2, 1));
      assertEquals(anInt, Bytes.toInt(b2, 1, Bytes.SIZEOF_INT));
    }
  }

  @Test
  public void testToLong() {
    long[] longs = { -1L, 123L, Long.MIN_VALUE, Long.MAX_VALUE };
    for (long aLong : longs) {
      byte[] b = Bytes.toBytes(aLong);
      assertEquals(aLong, Bytes.toLong(b));
      byte[] b2 = bytesWithOffset(b);
      assertEquals(aLong, Bytes.toLong(b2, 1));
      assertEquals(aLong, Bytes.toLong(b2, 1, Bytes.SIZEOF_LONG));
    }
  }

  @Test
  public void testToFloat() {
    float[] floats = { -1f, 123.123f, Float.MAX_VALUE };
    for (float aFloat : floats) {
      byte[] b = Bytes.toBytes(aFloat);
      assertEquals(aFloat, Bytes.toFloat(b), 0.0f);
      byte[] b2 = bytesWithOffset(b);
      assertEquals(aFloat, Bytes.toFloat(b2, 1), 0.0f);
    }
  }

  @Test
  public void testToDouble() {
    double[] doubles = { Double.MIN_VALUE, Double.MAX_VALUE };
    for (double aDouble : doubles) {
      byte[] b = Bytes.toBytes(aDouble);
      assertEquals(aDouble, Bytes.toDouble(b), 0.0);
      byte[] b2 = bytesWithOffset(b);
      assertEquals(aDouble, Bytes.toDouble(b2, 1), 0.0);
    }
  }

  @Test
  public void testToBigDecimal() {
    BigDecimal[] decimals =
      { new BigDecimal("-1"), new BigDecimal("123.123"), new BigDecimal("123123123123") };
    for (BigDecimal decimal : decimals) {
      byte[] b = Bytes.toBytes(decimal);
      assertEquals(decimal, Bytes.toBigDecimal(b));
      byte[] b2 = bytesWithOffset(b);
      assertEquals(decimal, Bytes.toBigDecimal(b2, 1, b.length));
    }
  }

  private byte[] bytesWithOffset(byte[] src) {
    // add one byte in front to test offset
    byte[] result = new byte[src.length + 1];
    result[0] = (byte) 0xAA;
    System.arraycopy(src, 0, result, 1, src.length);
    return result;
  }

  @Test
  public void testToBytesForByteBuffer() {
    byte[] array = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    ByteBuffer target = ByteBuffer.wrap(array);
    target.position(2);
    target.limit(7);

    byte[] actual = Bytes.toBytes(target);
    byte[] expected = { 0, 1, 2, 3, 4, 5, 6 };
    assertArrayEquals(expected, actual);
    assertEquals(2, target.position());
    assertEquals(7, target.limit());

    ByteBuffer target2 = target.slice();
    assertEquals(0, target2.position());
    assertEquals(5, target2.limit());

    byte[] actual2 = Bytes.toBytes(target2);
    byte[] expected2 = { 2, 3, 4, 5, 6 };
    assertArrayEquals(expected2, actual2);
    assertEquals(0, target2.position());
    assertEquals(5, target2.limit());
  }

  @Test
  public void testGetBytesForByteBuffer() {
    byte[] array = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    ByteBuffer target = ByteBuffer.wrap(array);
    target.position(2);
    target.limit(7);

    byte[] actual = Bytes.getBytes(target);
    byte[] expected = { 2, 3, 4, 5, 6 };
    assertArrayEquals(expected, actual);
    assertEquals(2, target.position());
    assertEquals(7, target.limit());
  }

  @Test
  public void testReadAsVLong() throws Exception {
    long[] longs = { -1L, 123L, Long.MIN_VALUE, Long.MAX_VALUE };
    for (long aLong : longs) {
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      DataOutputStream output = new DataOutputStream(baos);
      WritableUtils.writeVLong(output, aLong);
      byte[] long_bytes_no_offset = baos.toByteArray();
      assertEquals(aLong, Bytes.readAsVLong(long_bytes_no_offset, 0));
      byte[] long_bytes_with_offset = bytesWithOffset(long_bytes_no_offset);
      assertEquals(aLong, Bytes.readAsVLong(long_bytes_with_offset, 1));
    }
  }

  @Test
  public void testToStringBinaryForBytes() {
    byte[] array = { '0', '9', 'a', 'z', 'A', 'Z', '@', 1 };
    String actual = Bytes.toStringBinary(array);
    String expected = "09azAZ@\\x01";
    assertEquals(expected, actual);

    String actual2 = Bytes.toStringBinary(array, 2, 3);
    String expected2 = "azA";
    assertEquals(expected2, actual2);
  }

  @Test
  public void testToStringBinaryForArrayBasedByteBuffer() {
    byte[] array = { '0', '9', 'a', 'z', 'A', 'Z', '@', 1 };
    ByteBuffer target = ByteBuffer.wrap(array);
    String actual = Bytes.toStringBinary(target);
    String expected = "09azAZ@\\x01";
    assertEquals(expected, actual);
  }

  @Test
  public void testToStringBinaryForReadOnlyByteBuffer() {
    byte[] array = { '0', '9', 'a', 'z', 'A', 'Z', '@', 1 };
    ByteBuffer target = ByteBuffer.wrap(array).asReadOnlyBuffer();
    String actual = Bytes.toStringBinary(target);
    String expected = "09azAZ@\\x01";
    assertEquals(expected, actual);
  }

  @Test
  public void testBinarySearch() {
    byte[][] arr = { { 1 }, { 3 }, { 5 }, { 7 }, { 9 }, { 11 }, { 13 }, { 15 }, };
    byte[] key1 = { 3, 1 };
    byte[] key2 = { 4, 9 };
    byte[] key2_2 = { 4 };
    byte[] key3 = { 5, 11 };
    byte[] key4 = { 0 };
    byte[] key5 = { 2 };

    assertEquals(1, Bytes.binarySearch(arr, key1, 0, 1));
    assertEquals(0, Bytes.binarySearch(arr, key1, 1, 1));
    assertEquals(-(2 + 1), Arrays.binarySearch(arr, key2_2, Bytes.BYTES_COMPARATOR));
    assertEquals(-(2 + 1), Bytes.binarySearch(arr, key2, 0, 1));
    assertEquals(4, Bytes.binarySearch(arr, key2, 1, 1));
    assertEquals(2, Bytes.binarySearch(arr, key3, 0, 1));
    assertEquals(5, Bytes.binarySearch(arr, key3, 1, 1));
    assertEquals(-1, Bytes.binarySearch(arr, key4, 0, 1));
    assertEquals(-2, Bytes.binarySearch(arr, key5, 0, 1));

    // Search for values to the left and to the right of each item in the array.
    for (int i = 0; i < arr.length; ++i) {
      assertEquals(-(i + 1), Bytes.binarySearch(arr, new byte[] { (byte) (arr[i][0] - 1) }, 0, 1));
      assertEquals(-(i + 2), Bytes.binarySearch(arr, new byte[] { (byte) (arr[i][0] + 1) }, 0, 1));
    }
  }

  @Test
  public void testToStringBytesBinaryReversible() {
    byte[] randomBytes = new byte[1000];
    for (int i = 0; i < 1000; i++) {
      Bytes.random(randomBytes);
      verifyReversibleForBytes(randomBytes);
    }
    // some specific cases
    verifyReversibleForBytes(new byte[] {});
    verifyReversibleForBytes(new byte[] { '\\', 'x', 'A', 'D' });
    verifyReversibleForBytes(new byte[] { '\\', 'x', 'A', 'D', '\\' });
  }

  private void verifyReversibleForBytes(byte[] originalBytes) {
    String convertedString = Bytes.toStringBinary(originalBytes);
    byte[] convertedBytes = Bytes.toBytesBinary(convertedString);
    if (Bytes.compareTo(originalBytes, convertedBytes) != 0) {
      fail("Not reversible for\nbyte[]: " + Arrays.toString(originalBytes) + ",\nStringBinary: "
        + convertedString);
    }
  }

  @Test
  public void testStartsWith() {
    assertTrue(Bytes.startsWith(Bytes.toBytes("hello"), Bytes.toBytes("h")));
    assertTrue(Bytes.startsWith(Bytes.toBytes("hello"), Bytes.toBytes("")));
    assertTrue(Bytes.startsWith(Bytes.toBytes("hello"), Bytes.toBytes("hello")));
    assertFalse(Bytes.startsWith(Bytes.toBytes("hello"), Bytes.toBytes("helloworld")));
    assertFalse(Bytes.startsWith(Bytes.toBytes(""), Bytes.toBytes("hello")));
  }

  @Test
  public void testIncrementBytes() {
    assertTrue(checkTestIncrementBytes(10, 1));
    assertTrue(checkTestIncrementBytes(12, 123435445));
    assertTrue(checkTestIncrementBytes(124634654, 1));
    assertTrue(checkTestIncrementBytes(10005460, 5005645));
    assertTrue(checkTestIncrementBytes(1, -1));
    assertTrue(checkTestIncrementBytes(10, -1));
    assertTrue(checkTestIncrementBytes(10, -5));
    assertTrue(checkTestIncrementBytes(1005435000, -5));
    assertTrue(checkTestIncrementBytes(10, -43657655));
    assertTrue(checkTestIncrementBytes(-1, 1));
    assertTrue(checkTestIncrementBytes(-26, 5034520));
    assertTrue(checkTestIncrementBytes(-10657200, 5));
    assertTrue(checkTestIncrementBytes(-12343250, 45376475));
    assertTrue(checkTestIncrementBytes(-10, -5));
    assertTrue(checkTestIncrementBytes(-12343250, -5));
    assertTrue(checkTestIncrementBytes(-12, -34565445));
    assertTrue(checkTestIncrementBytes(-1546543452, -34565445));
  }

  private static boolean checkTestIncrementBytes(long val, long amount) {
    byte[] value = Bytes.toBytes(val);
    byte[] testValue = { -1, -1, -1, -1, -1, -1, -1, -1 };
    if (value[0] > 0) {
      testValue = new byte[Bytes.SIZEOF_LONG];
    }
    System.arraycopy(value, 0, testValue, testValue.length - value.length, value.length);

    long incrementResult = Bytes.toLong(Bytes.incrementBytes(value, amount));

    return (Bytes.toLong(testValue) + amount) == incrementResult;
  }

  @Test
  public void testFixedSizeString() throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    Bytes.writeStringFixedSize(dos, "Hello", 5);
    Bytes.writeStringFixedSize(dos, "World", 18);
    Bytes.writeStringFixedSize(dos, "", 9);

    try {
      // Use a long dash which is three bytes in UTF-8. If encoding happens
      // using ISO-8859-1, this will fail.
      Bytes.writeStringFixedSize(dos, "Too\u2013Long", 9);
      fail("Exception expected");
    } catch (IOException ex) {
      assertEquals(
        "Trying to write 10 bytes (Too\\xE2\\x80\\x93Long) into a field of " + "length 9",
        ex.getMessage());
    }

    ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
    DataInputStream dis = new DataInputStream(bais);
    assertEquals("Hello", Bytes.readStringFixedSize(dis, 5));
    assertEquals("World", Bytes.readStringFixedSize(dis, 18));
    assertEquals("", Bytes.readStringFixedSize(dis, 9));
  }

  @Test
  public void testCopy() {
    byte[] bytes = Bytes.toBytes("ABCDEFGHIJKLMNOPQRSTUVWXYZ");
    byte[] copy = Bytes.copy(bytes);
    assertNotSame(bytes, copy);
    assertTrue(Bytes.equals(bytes, copy));
  }

  @Test
  public void testToBytesBinaryTruncatedHexDigit() {
    try {
      Bytes.toBytesBinary("abc\\x00\\x01\\");
      Bytes.toBytesBinary("abc\\x00\\x01\\x");
      Bytes.toBytesBinary("abc\\x00\\x01\\x0");
    } catch (StringIndexOutOfBoundsException ex) {
      fail("Illegal string access: " + ex.getMessage());
    }
  }

  @Test
  public void testToStringBinary_toBytesBinary_Reversable() {
    String bytes = Bytes.toStringBinary(Bytes.toBytes(2.17));
    assertEquals(2.17, Bytes.toDouble(Bytes.toBytesBinary(bytes)), 0);
  }

  @Test
  public void testPutAtNegativeOffset() {
    byte[] bytes = new byte[16];
    assertThrows(IllegalArgumentException.class, () -> Bytes.putLong(bytes, -1, 1L));
    assertThrows(IllegalArgumentException.class, () -> Bytes.putInt(bytes, -1, 1));
    assertThrows(IllegalArgumentException.class, () -> Bytes.putShort(bytes, -1, (short) 1));
    assertArrayEquals(new byte[16], bytes);
  }

  @Test
  public void testUnsignedBinarySearch() {
    byte[] bytes = new byte[] { 0, 5, 123, 127, -128, -100, -1 };
    assertEquals(1, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) 5));
    assertEquals(3, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) 127));
    assertEquals(4, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) -128));
    assertEquals(5, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) -100));
    assertEquals(6, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) -1));
    assertEquals(-1 - 1, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) 2));
    assertEquals(-6 - 1, Bytes.unsignedBinarySearch(bytes, 0, bytes.length, (byte) -5));
  }

  @Test
  public void testUnsignedIncrement() {
    byte[] a = Bytes.toBytes(0);
    int a2 = Bytes.toInt(Bytes.unsignedCopyAndIncrement(a), 0);
    assertEquals(1, a2);

    byte[] b = Bytes.toBytes(-1);
    byte[] actual = Bytes.unsignedCopyAndIncrement(b);
    assertNotSame(b, actual);
    byte[] expected = new byte[] { 1, 0, 0, 0, 0 };
    assertArrayEquals(expected, actual);

    byte[] c = Bytes.toBytes(255);// should wrap to the next significant byte
    int c2 = Bytes.toInt(Bytes.unsignedCopyAndIncrement(c), 0);
    assertEquals(256, c2);
  }

  @Test
  public void testIndexOf() {
    byte[] array = Bytes.toBytes("hello");
    assertEquals(1, Bytes.indexOf(array, (byte) 'e'));
    assertEquals(4, Bytes.indexOf(array, (byte) 'o'));
    assertEquals(-1, Bytes.indexOf(array, (byte) 'a'));
    assertEquals(0, Bytes.indexOf(array, Bytes.toBytes("hel")));
    assertEquals(2, Bytes.indexOf(array, Bytes.toBytes("ll")));
    assertEquals(-1, Bytes.indexOf(array, Bytes.toBytes("hll")));
  }

  @Test
  public void testContains() {
    byte[] array = Bytes.toBytes("hello world");
    assertTrue(Bytes.contains(array, (byte) 'e'));
    assertTrue(Bytes.contains(array, (byte) 'd'));
    assertFalse(Bytes.contains(array, (byte) 'a'));
    assertTrue(Bytes.contains(array, Bytes.toBytes("world")));
    assertTrue(Bytes.contains(array, Bytes.toBytes("ello")));
    assertFalse(Bytes.contains(array, Bytes.toBytes("owo")));
  }

  @Test
  public void testZero() {
    byte[] array = Bytes.toBytes("hello");
    Bytes.zero(array);
    for (byte b : array) {
      assertEquals(0, b);
    }
    array = Bytes.toBytes("hello world");
    Bytes.zero(array, 2, 7);
    assertFalse(array[0] == 0);
    assertFalse(array[1] == 0);
    for (int i = 2; i < 9; i++) {
      assertEquals(0, array[i]);
    }
    for (int i = 9; i < array.length; i++) {
      assertFalse(array[i] == 0);
    }
  }

  @Test
  public void testPutBuffer() {
    byte[] b = new byte[100];
    for (byte i = 0; i < 100; i++) {
      Bytes.putByteBuffer(b, i, ByteBuffer.wrap(new byte[] { i }));
    }
    for (byte i = 0; i < 100; i++) {
      assertEquals(i, b[i]);
    }
  }

  @Test
  public void testToFromHex() {
    List<String> testStrings = new ArrayList<>(8);
    testStrings.addAll(Arrays.asList("", "00", "A0", "ff", "FFffFFFFFFFFFF", "12",
      "0123456789abcdef", "283462839463924623984692834692346ABCDFEDDCA0"));
    for (String testString : testStrings) {
      byte[] byteData = Bytes.fromHex(testString);
      assertEquals(testString.length() / 2, byteData.length);
      String result = Bytes.toHex(byteData);
      assertTrue(testString.equalsIgnoreCase(result));
    }

    List<byte[]> testByteData = new ArrayList<>(5);
    testByteData.addAll(Arrays.asList(new byte[0], new byte[1], new byte[10],
      new byte[] { 1, 2, 3, 4, 5 }, new byte[] { (byte) 0xFF }));
    Random rand = ThreadLocalRandom.current();
    for (int i = 0; i < 20; i++) {
      byte[] bytes = new byte[rand.nextInt(100)];
      Bytes.random(bytes);
      testByteData.add(bytes);
    }

    for (byte[] testData : testByteData) {
      String hexString = Bytes.toHex(testData);
      assertEquals(testData.length * 2, hexString.length());
      byte[] result = Bytes.fromHex(hexString);
      assertArrayEquals(testData, result);
    }
  }

  @Test
  public void testFindCommonPrefix() throws Exception {
    // tests for common prefixes less than 8 bytes in length (i.e. using non-vectorized path)
    byte[] hello = Bytes.toBytes("hello");
    byte[] helloWorld = Bytes.toBytes("helloworld");

    assertEquals(5,
      Bytes.findCommonPrefix(hello, helloWorld, hello.length, helloWorld.length, 0, 0));
    assertEquals(5, Bytes.findCommonPrefix(hello, hello, hello.length, hello.length, 0, 0));
    assertEquals(3, Bytes.findCommonPrefix(hello, hello, hello.length - 2, hello.length - 2, 2, 2));
    assertEquals(0, Bytes.findCommonPrefix(hello, hello, 0, 0, 0, 0));

    // tests for common prefixes greater than 8 bytes in length which may use the vectorized path
    byte[] hellohello = Bytes.toBytes("hellohello");
    byte[] hellohellohi = Bytes.toBytes("hellohellohi");

    assertEquals(10, Bytes.findCommonPrefix(hellohello, hellohellohi, hellohello.length,
      hellohellohi.length, 0, 0));
    assertEquals(10, Bytes.findCommonPrefix(hellohellohi, hellohello, hellohellohi.length,
      hellohello.length, 0, 0));
    assertEquals(10,
      Bytes.findCommonPrefix(hellohello, hellohello, hellohello.length, hellohello.length, 0, 0));

    hellohello[2] = 0;
    assertEquals(2, Bytes.findCommonPrefix(hellohello, hellohellohi, hellohello.length,
      hellohellohi.length, 0, 0));
  }

  @Test
  public void testConverterToShort() {
    byte[] array = new byte[20];

    short[] testValues =
      { 0, 1, -1, Short.MIN_VALUE, Short.MAX_VALUE, 127, -128, 255, -255, 1000, -1000 };

    for (short value : testValues) {
      Arrays.fill(array, (byte) 0);

      Bytes.putShort(array, 0, value);
      Bytes.putShort(array, 5, value);
      Bytes.putShort(array, 10, value);

      assertEquals(value, Bytes.toShort(array, 0));
      assertEquals(value, Bytes.toShort(array, 5));
      assertEquals(value, Bytes.toShort(array, 10));
    }
  }

  @Test
  public void testConverterToInt() {
    byte[] array = new byte[20];

    int[] testValues = { 0, 1, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 127, -128, 65535, -65535,
      1000000, -1000000 };

    for (int value : testValues) {
      Arrays.fill(array, (byte) 0);

      Bytes.putInt(array, 0, value);
      Bytes.putInt(array, 4, value);
      Bytes.putInt(array, 12, value);

      assertEquals(value, Bytes.toInt(array, 0));
      assertEquals(value, Bytes.toInt(array, 4));
      assertEquals(value, Bytes.toInt(array, 12));
    }
  }

  @Test
  public void testConverterToLong() {
    byte[] array = new byte[32];

    long[] testValues = { 0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 127L, -128L, 65535L, -65535L,
      Integer.MAX_VALUE + 1L, Integer.MIN_VALUE - 1L, 1000000000000L, -1000000000000L };

    for (long value : testValues) {
      Arrays.fill(array, (byte) 0);

      Bytes.putLong(array, 0, value);
      Bytes.putLong(array, 8, value);
      Bytes.putLong(array, 16, value);

      assertEquals(value, Bytes.toLong(array, 0));
      assertEquals(value, Bytes.toLong(array, 8));
      assertEquals(value, Bytes.toLong(array, 16));
    }
  }

  @Test
  public void testConverterPutShort() {
    byte[] array = new byte[20];

    short[] testValues =
      { 0, 1, -1, Short.MIN_VALUE, Short.MAX_VALUE, 127, -128, 255, -255, 1000, -1000 };

    for (short value : testValues) {
      Arrays.fill(array, (byte) 0);

      int newIndex = Bytes.putShort(array, 0, value);
      assertEquals(Short.BYTES, newIndex);
      assertEquals(value, Bytes.toShort(array, 0));

      newIndex = Bytes.putShort(array, 5, (short) (value + 1));
      assertEquals(5 + Short.BYTES, newIndex);
      assertEquals((short) (value + 1), Bytes.toShort(array, 5));
    }
  }

  @Test
  public void testConverterPutInt() {
    byte[] array = new byte[20];

    int[] testValues = { 0, 1, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 127, -128, 65535, -65535,
      1000000, -1000000 };

    for (int value : testValues) {
      Arrays.fill(array, (byte) 0);

      int newIndex = Bytes.putInt(array, 0, value);
      assertEquals(Integer.BYTES, newIndex);
      assertEquals(value, Bytes.toInt(array, 0));

      newIndex = Bytes.putInt(array, 5, value + 1);
      assertEquals(5 + Integer.BYTES, newIndex);
      assertEquals(value + 1, Bytes.toInt(array, 5));
    }
  }

  @Test
  public void testConverterPutLong() {
    byte[] array = new byte[32];

    long[] testValues = { 0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 127L, -128L, 65535L, -65535L,
      Integer.MAX_VALUE + 1L, Integer.MIN_VALUE - 1L, 1000000000000L, -1000000000000L };

    for (long value : testValues) {
      Arrays.fill(array, (byte) 0);

      int newIndex = Bytes.putLong(array, 0, value);
      assertEquals(Long.BYTES, newIndex);
      assertEquals(value, Bytes.toLong(array, 0));

      newIndex = Bytes.putLong(array, 8, value + 1);
      assertEquals(8 + Long.BYTES, newIndex);
      assertEquals(value + 1, Bytes.toLong(array, 8));
    }
  }

  @Test
  public void testConverterRoundTrip() {
    byte[] array = new byte[50];

    short shortValue = 12345;
    int intValue = 200000;
    long longValue = 3000000000L;

    int offset = 0;
    offset = Bytes.putShort(array, offset, shortValue);
    offset = Bytes.putInt(array, offset, intValue);
    offset = Bytes.putLong(array, offset, longValue);
    offset = Bytes.putShort(array, offset, Short.MIN_VALUE);
    offset = Bytes.putInt(array, offset, Integer.MAX_VALUE);
    offset = Bytes.putLong(array, offset, Long.MIN_VALUE);

    assertEquals(28, offset);

    assertEquals(shortValue, Bytes.toShort(array, 0));
    assertEquals(intValue, Bytes.toInt(array, 2));
    assertEquals(longValue, Bytes.toLong(array, 6));
    assertEquals(Short.MIN_VALUE, Bytes.toShort(array, 14));
    assertEquals(Integer.MAX_VALUE, Bytes.toInt(array, 16));
    assertEquals(Long.MIN_VALUE, Bytes.toLong(array, 20));
  }

  @Test
  public void testConverterBigEndianByteOrder() {
    byte[] array = new byte[20];

    Bytes.putInt(array, 0, 0x01020304);
    assertEquals((byte) 0x01, array[0]);
    assertEquals((byte) 0x02, array[1]);
    assertEquals((byte) 0x03, array[2]);
    assertEquals((byte) 0x04, array[3]);

    Bytes.putShort(array, 0, (short) 0x0102);
    assertEquals((byte) 0x01, array[0]);
    assertEquals((byte) 0x02, array[1]);

    Bytes.putLong(array, 0, 0x0102030405060708L);
    assertEquals((byte) 0x01, array[0]);
    assertEquals((byte) 0x02, array[1]);
    assertEquals((byte) 0x03, array[2]);
    assertEquals((byte) 0x04, array[3]);
    assertEquals((byte) 0x05, array[4]);
    assertEquals((byte) 0x06, array[5]);
    assertEquals((byte) 0x07, array[6]);
    assertEquals((byte) 0x08, array[7]);
  }

  @Test
  public void testCommonPrefixerIdenticalSequences() {
    byte[] array1 = new byte[100];
    byte[] array2 = new byte[100];

    for (int i = 0; i < 100; i++) {
      array1[i] = (byte) i;
      array2[i] = (byte) i;
    }

    assertEquals(100, Bytes.findCommonPrefix(array1, array2, array1.length, array2.length, 0, 0));
  }

  @Test
  public void testCommonPrefixerEmptySequences() {
    byte[] array1 = new byte[10];
    byte[] array2 = new byte[10];

    assertEquals(0, Bytes.findCommonPrefix(array1, array2, 0, 0, 0, 0));
  }

  @Test
  public void testCommonPrefixerDifferentLengths() {
    byte[] shortArray = new byte[50];
    byte[] longArray = new byte[100];

    for (int i = 0; i < 100; i++) {
      byte value = (byte) i;
      if (i < 50) {
        shortArray[i] = value;
      }
      longArray[i] = value;
    }

    assertEquals(50, Bytes.findCommonPrefix(longArray, shortArray, 100, 50, 0, 0));
    assertEquals(50, Bytes.findCommonPrefix(shortArray, longArray, 50, 100, 0, 0));
  }

  @Test
  public void testCommonPrefixerDifferenceAtStrideBoundaries() {
    byte[] array1 = new byte[100];
    byte[] array2 = new byte[100];

    int[] boundaryPositions = { 0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 31, 32 };

    for (int diffPos : boundaryPositions) {
      Arrays.fill(array1, (byte) 5);
      Arrays.fill(array2, (byte) 5);

      array2[diffPos] = (byte) 99;

      assertEquals(diffPos, Bytes.findCommonPrefix(array1, array2, 100, 100, 0, 0));
    }
  }

  @Test
  public void testCommonPrefixerWithOffsets() {
    byte[] array = new byte[120];

    for (int i = 0; i < 120; i++) {
      array[i] = (byte) 42;
    }

    array[70] = (byte) 99;

    assertEquals(50, Bytes.findCommonPrefix(array, array, 60, 60, 10, 20));
  }

  @Test
  public void testCommonPrefixerSingleByteDifferences() {
    byte[] array1 = new byte[50];
    byte[] array2 = new byte[50];

    for (int diffPos = 0; diffPos < 50; diffPos++) {
      Arrays.fill(array1, (byte) 10);
      Arrays.fill(array2, (byte) 10);

      array2[diffPos] = (byte) 20;

      assertEquals(diffPos, Bytes.findCommonPrefix(array1, array2, 50, 50, 0, 0));
    }
  }

  @Test
  public void testCommonPrefixerEpilogueBytes() {
    for (int length = 1; length <= 15; length++) {
      byte[] array1 = new byte[length];
      byte[] array2 = new byte[length];

      for (int i = 0; i < length; i++) {
        array1[i] = (byte) i;
        array2[i] = (byte) i;
      }

      assertEquals(length, Bytes.findCommonPrefix(array1, array2, length, length, 0, 0));
    }
  }

  @Test
  public void testCommonPrefixerEpilogueDifference() {
    for (int length = 9; length <= 15; length++) {
      for (int diffPos = 8; diffPos < length; diffPos++) {
        byte[] array1 = new byte[length];
        byte[] array2 = new byte[length];

        for (int i = 0; i < length; i++) {
          array1[i] = (byte) 5;
          array2[i] = (byte) 5;
        }

        array2[diffPos] = (byte) 99;

        assertEquals(diffPos, Bytes.findCommonPrefix(array1, array2, length, length, 0, 0));
      }
    }
  }

  @Test
  public void testCommonPrefixerExtremeValues() {
    byte[] array1 = new byte[50];
    byte[] array2 = new byte[50];

    byte[] extremeValues = { Byte.MIN_VALUE, Byte.MAX_VALUE, 0, -1, 1, 127, -128, (byte) 0xFF };

    for (byte value : extremeValues) {
      Arrays.fill(array1, value);
      Arrays.fill(array2, value);

      assertEquals(50, Bytes.findCommonPrefix(array1, array2, 50, 50, 0, 0));
    }
  }

  @Test
  public void testCommonPrefixerMultipleStrides() {
    byte[] array1 = new byte[100];
    byte[] array2 = new byte[100];

    for (int i = 0; i < 100; i++) {
      array1[i] = (byte) (i % 10);
      array2[i] = (byte) (i % 10);
    }

    int[] diffPositions = { 72, 73, 74, 75, 76, 77, 78, 79, 80 };

    for (int diffPos : diffPositions) {
      array2[diffPos] = (byte) 99;

      assertEquals(diffPos, Bytes.findCommonPrefix(array1, array2, 100, 100, 0, 0));

      array2[diffPos] = (byte) (diffPos % 10);
    }
  }

  @Test
  public void testCommonPrefixerPartialMatches() {
    byte[] array1 = new byte[64];
    byte[] array2 = new byte[64];

    for (int i = 0; i < 32; i++) {
      array1[i] = (byte) i;
      array2[i] = (byte) i;
    }
    for (int i = 32; i < 64; i++) {
      array1[i] = (byte) (i + 100);
      array2[i] = (byte) (i + 200);
    }

    assertEquals(32, Bytes.findCommonPrefix(array1, array2, 64, 64, 0, 0));
  }

  /**
   * Comparisons whose offset/length extend past the end of an array must fail rather than read
   * adjacent memory. Both the 8-byte stride loop and the single-byte epilogue are covered.
   */
  @Test
  public void testCompareToOutOfBoundsThrows() {
    assumeFalse(Bytes.UNSAFE_UNALIGNED, "Unsafe access does not check array bounds");
    byte[] a = new byte[20];
    byte[] b = new byte[20];

    // In range: succeeds
    assertEquals(0, Bytes.compareTo(a, 4, 16, b, 4, 16));

    // Overrun reached in the stride loop
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 8, 16, b, 0, 16));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 0, 16, b, 8, 16));
    // Overrun reached in the epilogue
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 15, 6, b, 0, 6));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 0, 6, b, 15, 6));
    // Negative offset
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, -1, 8, b, 0, 8));
  }

  /**
   * Covers segments longer than one long whose length is not a multiple of eight, where the final
   * partial long decides the result.
   */
  @Test
  public void testCompareToSubLongTail() {
    // Equal common prefix with differing lengths is ordered by length
    byte[] a = Bytes.toBytes("aaaaaaaa");
    byte[] b = Bytes.toBytes("aaaaaaaab");
    assertTrue(Bytes.compareTo(a, b) < 0);
    assertTrue(Bytes.compareTo(b, a) > 0);
    byte[] c = Bytes.toBytes("aaaaaaaaaaa");
    byte[] d = Bytes.toBytes("aaaaaaaaaaab");
    assertTrue(Bytes.compareTo(c, d) < 0);
    assertTrue(Bytes.compareTo(d, c) > 0);

    // Multiple differing bytes in the tail: the first difference decides
    byte[] e = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 2, 0 };
    byte[] f = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 1, 5 };
    assertTrue(Bytes.compareTo(e, f) > 0);
    assertTrue(Bytes.compareTo(f, e) < 0);

    // Unsigned byte ordering in the tail
    byte[] g = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0x80 };
    byte[] h = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x7F };
    assertTrue(Bytes.compareTo(g, h) > 0);
    assertTrue(Bytes.compareTo(h, g) < 0);

    // Exhaustive check against a byte-by-byte reference for small lengths
    Random rand = new Random(42);
    for (int iter = 0; iter < 20000; iter++) {
      int len1 = rand.nextInt(24);
      int len2 = rand.nextInt(24);
      byte[] x = new byte[len1];
      byte[] y = new byte[len2];
      rand.nextBytes(x);
      rand.nextBytes(y);
      int common = Math.min(len1, len2);
      System.arraycopy(x, 0, y, 0, common);
      // Perturb up to two bytes so that differences land in the tail
      for (int k = 0; k < 2 && common > 0; k++) {
        if (rand.nextBoolean()) {
          y[rand.nextInt(common)] = (byte) rand.nextInt(256);
        }
      }
      String msg = "x=" + Bytes.toStringBinary(x) + " y=" + Bytes.toStringBinary(y);
      int expected = Integer.signum(referenceCompare(x, y));
      assertEquals(expected, Integer.signum(Bytes.compareTo(x, y)), msg);

      // Same segments embedded at different non-zero offsets, surrounded by random bytes so that
      // any read outside the segment can change the result
      byte[] px = embedWithRandomPadding(rand, x, 3);
      byte[] py = embedWithRandomPadding(rand, y, 5);
      assertEquals(expected, Integer.signum(Bytes.compareTo(px, 3, len1, py, 5, len2)), msg);
      assertEquals(-expected, Integer.signum(Bytes.compareTo(py, 5, len2, px, 3, len1)), msg);
    }
  }

  /**
   * For every segment length up to three longs and every pair of positions, places two differences
   * that order the segments in opposite directions. Only the first difference in memory order may
   * decide the result, regardless of where the positions fall within a word or the sub-long tail.
   */
  @Test
  public void testCompareAndCommonPrefixFirstDifferenceWins() {
    for (int len = 1; len <= 24; len++) {
      for (int p = 0; p < len; p++) {
        for (int q = p; q < len; q++) {
          byte[] x = new byte[3 + len];
          byte[] y = new byte[5 + len];
          Arrays.fill(x, (byte) 0x80);
          Arrays.fill(y, (byte) 0x80);
          x[3 + p] = (byte) 0x7F;
          y[5 + p] = (byte) 0xFF;
          if (q != p) {
            x[3 + q] = (byte) 0xFF;
            y[5 + q] = (byte) 0x00;
          }
          String msg = "len=" + len + " p=" + p + " q=" + q;
          assertTrue(Bytes.compareTo(x, 3, len, y, 5, len) < 0, msg);
          assertTrue(Bytes.compareTo(y, 5, len, x, 3, len) > 0, msg);
          assertFalse(Bytes.equals(x, 3, len, y, 5, len), msg);
          assertEquals(p, Bytes.findCommonPrefix(x, y, len, len, 3, 5), msg);
        }
      }
    }
  }

  /**
   * Returns a copy of the segment placed at the given offset, with random bytes before it and
   * random trailing bytes after it.
   */
  private static byte[] embedWithRandomPadding(Random rand, byte[] segment, int offset) {
    byte[] padded = new byte[offset + segment.length + 1 + rand.nextInt(8)];
    rand.nextBytes(padded);
    System.arraycopy(segment, 0, padded, offset, segment.length);
    return padded;
  }

  /**
   * Covers segments longer than one long whose length is not a multiple of eight, where the final
   * partial long decides the result.
   */
  @Test
  public void testFindCommonPrefixSubLongTail() {
    // Identical segments longer than one long
    byte[] a = Bytes.toBytes("aaaaaaaaaaa");
    byte[] b = Bytes.toBytes("aaaaaaaaaaab");
    assertEquals(11, Bytes.findCommonPrefix(a, b, a.length, b.length, 0, 0));
    // Multiple differing bytes in the tail: the first difference is reported
    byte[] c = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0 };
    byte[] d = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 5 };
    assertEquals(9, Bytes.findCommonPrefix(c, d, c.length, d.length, 0, 0));
    // Difference in the last byte
    byte[] e = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    byte[] f = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    assertEquals(9, Bytes.findCommonPrefix(e, f, e.length, f.length, 0, 0));

    // Randomized check against a byte-by-byte reference, at non-zero offsets
    Random rand = new Random(42);
    for (int iter = 0; iter < 20000; iter++) {
      int len1 = rand.nextInt(24);
      int len2 = rand.nextInt(24);
      byte[] x = new byte[3 + len1];
      byte[] y = new byte[5 + len2];
      rand.nextBytes(x);
      rand.nextBytes(y);
      int common = Math.min(len1, len2);
      System.arraycopy(x, 3, y, 5, common);
      // Perturb up to two bytes so that differences land in the tail
      for (int k = 0; k < 2 && common > 0; k++) {
        if (rand.nextBoolean()) {
          y[5 + rand.nextInt(common)] = (byte) rand.nextInt(256);
        }
      }
      int expected = 0;
      while (expected < common && x[3 + expected] == y[5 + expected]) {
        expected++;
      }
      assertEquals(expected, Bytes.findCommonPrefix(x, y, len1, len2, 3, 5),
        "x=" + Bytes.toStringBinary(x) + " y=" + Bytes.toStringBinary(y));
    }
  }

  /**
   * The read covering the sub-long tail of a segment must stay within the arrays.
   */
  @Test
  public void testSubLongTailOutOfBoundsThrows() {
    assumeFalse(Bytes.UNSAFE_UNALIGNED, "Unsafe access does not check array bounds");
    byte[] a = new byte[16];
    byte[] b = new byte[16];

    // Segments ending exactly at the end of the array succeed
    assertEquals(0, Bytes.compareTo(a, 4, 12, b, 4, 12));
    assertEquals(12, Bytes.findCommonPrefix(a, b, 12, 12, 4, 4));

    // A 13-byte segment starting at 4 ends one byte past the array, inside the tail read
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 4, 13, b, 0, 13));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.compareTo(a, 0, 13, b, 4, 13));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 13, 13, 4, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 13, 13, 0, 4));
  }

  private static int referenceCompare(byte[] x, byte[] y) {
    int n = Math.min(x.length, y.length);
    for (int i = 0; i < n; i++) {
      int a = x[i] & 0xFF;
      int b = y[i] & 0xFF;
      if (a != b) {
        return a - b;
      }
    }
    return x.length - y.length;
  }

  @Test
  public void testFindCommonPrefixOutOfBoundsThrows() {
    assumeFalse(Bytes.UNSAFE_UNALIGNED, "Unsafe access does not check array bounds");
    byte[] a = new byte[20];
    byte[] b = new byte[20];

    // In range: succeeds
    assertEquals(16, Bytes.findCommonPrefix(a, b, 16, 16, 4, 4));

    // Overrun reached in the stride loop
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 16, 16, 8, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 16, 16, 0, 8));
    // Overrun reached in the epilogue
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 6, 6, 15, 0));
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 6, 6, 0, 15));
    // Negative offset
    assertThrows(IndexOutOfBoundsException.class, () -> Bytes.findCommonPrefix(a, b, 8, 8, -1, 0));
  }
}
