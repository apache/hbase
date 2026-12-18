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
package org.apache.hadoop.hbase.io.hfile;

import static org.apache.hadoop.hbase.io.ByteBuffAllocator.MIN_ALLOCATE_SIZE_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.ArrayBackedTag;
import org.apache.hadoop.hbase.ByteBufferKeyValue;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.io.ByteBuffAllocator;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.ChecksumType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Tests cell bounds, internal key/tag layout validation, and unsigned tags length handling in the
 * unencoded HFile scanner across heap and direct block buffers.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileUnencodedCellBounds {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");
  private static final byte[] ROW1 = Bytes.toBytes("row1");
  private static final byte[] ROW2 = Bytes.toBytes("row2Marker");
  private static final byte[] ROW3 = Bytes.toBytes("row3");
  private static final byte[] VALUE1 = Bytes.toBytes("value1");
  private static final byte[] VALUE2 = Bytes.toBytes("value2Marker");
  private static final byte[] VALUE3 = Bytes.toBytes("value3");
  private static final byte[] TAG_VALUE = Bytes.toBytes("tagValue");

  private static Configuration conf;
  private static FileSystem fs;

  @BeforeAll
  public static void setUp() throws IOException {
    conf = new Configuration(TEST_UTIL.getConfiguration());
    conf.setLong(MIN_ALLOCATE_SIZE_KEY, 0);
    fs = TEST_UTIL.getTestFileSystem();
  }

  @FunctionalInterface
  private interface ScannerAction {
    void run(HFileScanner scanner) throws IOException;
  }

  private static KeyValue cell(byte[] row, byte[] value, long seqId, byte[] tagValue) {
    KeyValue kv = tagValue == null
      ? new KeyValue(row, FAMILY, QUALIFIER, 1L, value)
      : new KeyValue(row, FAMILY, QUALIFIER, 1L, value,
        new org.apache.hadoop.hbase.Tag[] { new ArrayBackedTag((byte) 1, tagValue) });
    kv.setSequenceId(seqId);
    return kv;
  }

  private static Path writeFile(TestInfo testInfo, String name, boolean tags, boolean mvcc,
    KeyValue... cells) throws IOException {
    Path path = new Path(TEST_UTIL.getDataTestDir(testInfo.getTestMethod().get().getName()), name);
    HFileContext context = new HFileContextBuilder().withChecksumType(ChecksumType.NULL)
      .withIncludesTags(tags).withIncludesMvcc(mvcc).build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, new CacheConfig(conf))
      .withPath(fs, path).withFileContext(context).create()) {
      for (KeyValue kv : cells) {
        writer.append(kv);
      }
    }
    return path;
  }

  private static byte[] readBytes(Path path) throws IOException {
    byte[] file = new byte[(int) fs.getFileStatus(path).getLen()];
    try (FSDataInputStream in = fs.open(path)) {
      in.readFully(file);
    }
    return file;
  }

  private static void writeBytes(Path path, byte[] file) throws IOException {
    try (FSDataOutputStream out = fs.create(path, true)) {
      out.write(file);
    }
  }

  /** Returns the byte offset of the first occurrence of {@code target} in {@code array}. */
  private static int indexOf(byte[] array, byte[] target) {
    outer: for (int i = 0; i <= array.length - target.length; i++) {
      for (int j = 0; j < target.length; j++) {
        if (array[i + j] != target[j]) {
          continue outer;
        }
      }
      return i;
    }
    throw new AssertionError("marker not found");
  }

  /** Returns the file offset of the key length field for the cell matching {@code row}. */
  private static int keyLengthOffset(byte[] file, byte[] row) {
    return indexOf(file, row) - Bytes.SIZEOF_SHORT - 2 * Bytes.SIZEOF_INT;
  }

  /** Runs {@code action} against a scanner backed by either heap or pooled direct buffers. */
  private static void read(Path path, boolean direct, ScannerAction action) throws IOException {
    ByteBuffAllocator allocator = direct ? ByteBuffAllocator.create(conf, true) : null;
    CacheConfig cacheConf =
      direct ? new CacheConfig(conf, null, null, allocator) : new CacheConfig(conf);
    try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf);
      HFileScanner scanner = reader.getScanner(conf, false, true)) {
      action.run(scanner);
    }
    if (direct) {
      // Verify all pooled direct buffers were released, including blocks rejected as corrupt.
      assertTrue(allocator.getUsedBufferCount() > 0);
      assertEquals(allocator.getUsedBufferCount(), allocator.getFreeBufferCount());
    }
  }

  /** Verifies that {@code action} fails on both heap and direct blocks with the expected error. */
  private static void assertRefused(Path path, String problem, ScannerAction action)
    throws IOException {
    // Test direct blocks first since ByteBufferKeyValue skips heap KeyValue constructor checks.
    for (boolean direct : new boolean[] { true, false }) {
      read(path, direct, scanner -> {
        IllegalStateException e =
          assertThrows(IllegalStateException.class, () -> action.run(scanner));
        assertTrue(e.getMessage().contains(problem), e.getMessage());
        assertTrue(e.getMessage().contains(path.getName()), e.getMessage());
      });
    }
  }

  /** Verifies that both sequential stepping and seeking to the second cell fail. */
  private static void assertSecondCellRefused(Path path, String problem) throws IOException {
    assertRefused(path, problem, scanner -> {
      assertTrue(scanner.seekTo());
      scanner.next();
      scanner.getCell();
    });
    assertRefused(path, problem, scanner -> {
      scanner.seekTo(cell(ROW2, VALUE2, 0, null));
      scanner.getCell();
    });
  }

  @Test
  public void testValidFile(TestInfo testInfo) throws IOException {
    KeyValue[] cells = { cell(ROW1, VALUE1, 5, TAG_VALUE), cell(ROW2, VALUE2, 6, null),
      cell(ROW3, VALUE3, 7, TAG_VALUE) };
    Path path = writeFile(testInfo, "valid", true, true, cells);
    for (boolean direct : new boolean[] { false, true }) {
      read(path, direct, scanner -> {
        assertTrue(scanner.seekTo());
        for (int i = 0; i < cells.length; i++) {
          ExtendedCell cell = scanner.getCell();
          assertEquals(direct, cell instanceof ByteBufferKeyValue);
          assertTrue(PrivateCellUtil.equals(cells[i], cell));
          assertArrayEquals(CellUtil.cloneValue(cells[i]), CellUtil.cloneValue(cell));
          assertArrayEquals(PrivateCellUtil.cloneTags(cells[i]), PrivateCellUtil.cloneTags(cell));
          assertEquals(cells[i].getSequenceId(), cell.getSequenceId());
          assertEquals(i < cells.length - 1, scanner.next());
        }
        assertEquals(0, scanner.seekTo(cells[1]));
        assertTrue(scanner.seekBefore(cells[2]));
        assertArrayEquals(ROW2, CellUtil.cloneRow(scanner.getCell()));
      });
    }
  }

  @Test
  public void testValueLengthPastBlock(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "value", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    int vlenOffset = keyLengthOffset(file, ROW2) + Bytes.SIZEOF_INT;
    Bytes.putInt(file, vlenOffset, VALUE2.length + 4);
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid klen");
  }

  @Test
  public void testKeyLengthPastBlock(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "key", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    int klenOffset = keyLengthOffset(file, ROW2);
    Bytes.putInt(file, klenOffset, Bytes.toInt(file, klenOffset) + VALUE2.length + 1);
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid klen");
  }

  @Test
  public void testRowLengthPastKey(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "row", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    int klenOffset = keyLengthOffset(file, ROW2);
    int rowLengthOffset = indexOf(file, ROW2) - Bytes.SIZEOF_SHORT;
    // Row length leaves no room for family length, timestamp, and type.
    int klen = Bytes.toInt(file, klenOffset);
    Bytes.putShort(file, rowLengthOffset, (short) (klen - KeyValue.ROW_LENGTH_SIZE));
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid row length");
    Bytes.putShort(file, rowLengthOffset, (short) -1);
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid row length");
  }

  @Test
  public void testFamilyLengthPastKey(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "family", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    int familyLengthOffset = indexOf(file, ROW2) + ROW2.length;
    assertEquals(FAMILY.length, file[familyLengthOffset]);
    file[familyLengthOffset] = 100;
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid family length");
    file[familyLengthOffset] = (byte) 0x80;
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid family length");
  }

  @Test
  public void testTagsLengthPastBlock(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "tags", true, false, cell(ROW1, VALUE1, 0, TAG_VALUE),
      cell(ROW2, VALUE2, 0, TAG_VALUE));
    byte[] file = readBytes(path);
    int tagsLengthOffset = indexOf(file, VALUE2) + VALUE2.length;
    int tagsLength = Bytes.toShort(file, tagsLengthOffset);
    assertEquals(Bytes.SIZEOF_SHORT + 1 + TAG_VALUE.length, tagsLength);
    Bytes.putShort(file, tagsLengthOffset, (short) (tagsLength + 3));
    writeBytes(path, file);
    assertSecondCellRefused(path, "Invalid tlen");
  }

  @Test
  public void testMemstoreTimestampPastBlock(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "mvcc", false, true, cell(ROW1, VALUE1, 5, null),
      cell(ROW2, VALUE2, 7, null));
    byte[] file = readBytes(path);
    int mvccOffset = indexOf(file, VALUE2) + VALUE2.length;
    assertEquals(7, file[mvccOffset]);
    // Write the leading byte of a 9-byte vlong at the final byte of the block.
    file[mvccOffset] = (byte) -120;
    writeBytes(path, file);
    assertSecondCellRefused(path, "Truncated memstore timestamp");
  }

  @Test
  public void testTruncatedKeyValueLengths(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "truncated", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    // Shorten value length by 3 bytes so the block ends with a truncated next cell header.
    int vlenOffset = keyLengthOffset(file, ROW2) + Bytes.SIZEOF_INT;
    Bytes.putInt(file, vlenOffset, VALUE2.length - 3);
    writeBytes(path, file);
    String problem = "Truncated key and value lengths";
    assertRefused(path, problem, scanner -> {
      assertTrue(scanner.seekTo());
      assertTrue(scanner.next());
      scanner.next();
    });
    assertRefused(path, problem, scanner -> scanner.seekTo(cell(ROW3, VALUE3, 0, null)));
  }

  @Test
  public void testFirstKeyLengthPastBlock(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "firstKey", false, false, cell(ROW1, VALUE1, 0, null),
      cell(ROW2, VALUE2, 0, null));
    byte[] file = readBytes(path);
    int klen = 1000;
    // Match the first cell's row, family, and trailing file bytes so key comparison would read
    // past the block limit if the inflated key length were not rejected first.
    int qualifierOffset =
      indexOf(file, ROW1) + ROW1.length + KeyValue.FAMILY_LENGTH_SIZE + FAMILY.length;
    byte[] qualifier = Arrays.copyOfRange(file, qualifierOffset,
      qualifierOffset + klen - KeyValue.KEY_INFRASTRUCTURE_SIZE - ROW1.length - FAMILY.length);
    Bytes.putInt(file, keyLengthOffset(file, ROW1), klen);
    writeBytes(path, file);
    assertRefused(path, "of the first cell",
      scanner -> scanner.seekBefore(new KeyValue(ROW1, FAMILY, qualifier, 1L, VALUE1)));
  }

  /**
   * Verifies that direct buffer cells reject individual tag lengths exceeding the tags slice.
   */
  @Test
  public void testTagLengthPastTags(TestInfo testInfo) throws IOException {
    Path path = writeFile(testInfo, "tag", true, false, cell(ROW1, VALUE1, 0, TAG_VALUE),
      cell(ROW2, VALUE2, 0, TAG_VALUE));
    byte[] file = readBytes(path);
    int tagLengthOffset = indexOf(file, VALUE2) + VALUE2.length + Bytes.SIZEOF_SHORT;
    assertEquals(1 + TAG_VALUE.length, Bytes.toShort(file, tagLengthOffset));
    for (short tagLength : new short[] { 100, 0, -1 }) {
      Bytes.putShort(file, tagLengthOffset, tagLength);
      writeBytes(path, file);
      read(path, true, scanner -> {
        assertTrue(scanner.seekTo());
        assertTrue(scanner.next());
        IllegalStateException e = assertThrows(IllegalStateException.class, scanner::getCell);
        assertTrue(e.getMessage().contains("Invalid tag length"), e.getMessage());
      });
    }
  }

  /**
   * Verifies that cells with more than 32,767 bytes of tags are decoded and navigated correctly
   * using unsigned 16-bit tags lengths.
   */
  @Test
  public void testUnsignedTagsLength(TestInfo testInfo) throws IOException {
    byte[] bigTag = new byte[40000 - Bytes.SIZEOF_SHORT - 1];
    KeyValue big = cell(ROW2, VALUE2, 0, bigTag);
    assertEquals(40000, big.getTagsLength());
    KeyValue[] cells = { cell(ROW1, VALUE1, 0, TAG_VALUE), big, cell(ROW3, VALUE3, 0, null) };
    Path path = writeFile(testInfo, "unsigned", true, false, cells);
    for (boolean direct : new boolean[] { false, true }) {
      read(path, direct, scanner -> {
        assertTrue(scanner.seekTo());
        for (int i = 0; i < cells.length; i++) {
          assertArrayEquals(CellUtil.cloneRow(cells[i]), CellUtil.cloneRow(scanner.getKey()));
          assertEquals(i < cells.length - 1, scanner.next());
        }
        assertEquals(0, scanner.seekTo(cells[2]));
        assertTrue(scanner.seekBefore(cells[2]));
        assertArrayEquals(ROW2, CellUtil.cloneRow(scanner.getKey()));
        assertFalse(scanner.seekBefore(cells[0]));
      });
    }
  }
}
