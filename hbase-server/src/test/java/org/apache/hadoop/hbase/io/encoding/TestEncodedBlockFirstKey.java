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
package org.apache.hadoop.hbase.io.encoding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.hfile.BlockType;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.CorruptHFileException;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.io.hfile.HFileScanner;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.nio.MultiByteBuff;
import org.apache.hadoop.hbase.nio.SingleByteBuff;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.ByteBufferUtils;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.ChecksumType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Tests first-key validation in PREFIX, DIFF, FAST_DIFF, and ROW_INDEX_V1 encoders across heap,
 * direct, and multi-buffer layouts, and verifies HFile reader error reporting on corrupt blocks.
 */
@org.junit.jupiter.api.Tag(IOTests.TAG)
@org.junit.jupiter.api.Tag(SmallTests.TAG)
public class TestEncodedBlockFirstKey {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  // Extra capacity beyond buffer limit to catch reads past limit on direct buffers
  private static final int SLACK = 4096;
  private static final byte[] ROW = Bytes.toBytes("row1");
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q1");
  private static final byte[] VALUE = Bytes.toBytes("value");
  private static final KeyValue FIRST =
    new KeyValue(ROW, FAMILY, QUALIFIER, 1L, KeyValue.Type.Put, VALUE);
  private static final byte[] KEY = FIRST.getKey();
  private static final DataBlockEncoding[] ENCODINGS = { DataBlockEncoding.PREFIX,
    DataBlockEncoding.DIFF, DataBlockEncoding.FAST_DIFF, DataBlockEncoding.ROW_INDEX_V1 };

  private static Configuration conf;
  private static FileSystem fs;

  @BeforeAll
  public static void setUp() throws IOException {
    conf = TEST_UTIL.getConfiguration();
    fs = TEST_UTIL.getTestFileSystem();
  }

  /** Builder for synthetic encoded data blocks. */
  private static final class Block {
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    Block vint(int value) throws IOException {
      ByteBufferUtils.putCompressedInt(out, value);
      return this;
    }

    Block i(int value) {
      return bytes(Bytes.toBytes(value));
    }

    Block b(int value) {
      out.write(value);
      return this;
    }

    Block bytes(byte[] bytes) {
      out.write(bytes, 0, bytes.length);
      return this;
    }

    byte[] toArray() {
      return out.toByteArray();
    }
  }

  /**
   * Builds a single cell encoded block using the given key length, common prefix, and key bytes.
   * For DIFF, the family and row length are placed in the block header and cell prefix fields.
   */
  private static byte[] block(DataBlockEncoding encoding, int keyLength, int commonPrefix,
    byte[] key) throws IOException {
    switch (encoding) {
      case PREFIX:
        return new Block().i(0).vint(keyLength).vint(VALUE.length).vint(commonPrefix).bytes(key)
          .bytes(VALUE).toArray();
      case FAST_DIFF:
        return new Block().i(0).b(0).vint(keyLength).vint(VALUE.length).vint(commonPrefix)
          .bytes(key).bytes(VALUE).toArray();
      case DIFF:
        return diffBlock(key[Bytes.SIZEOF_SHORT + ROW.length], FAMILY, keyLength, commonPrefix,
          Bytes.toShort(key, 0), 0);
      case ROW_INDEX_V1:
        return new Block().i(keyLength).i(VALUE.length).bytes(key).bytes(VALUE).toArray();
      default:
        throw new IllegalArgumentException(encoding.name());
    }
  }

  /**
   * Builds a single cell DIFF block whose flag declares {@code timestampLength + 1} timestamp bytes
   * while only writing a single timestamp byte.
   */
  private static byte[] diffBlock(int familyLength, byte[] family, int keyLength, int commonPrefix,
    short rowLength, int timestampLength) throws IOException {
    int flag = timestampLength << DiffKeyDeltaEncoder.SHIFT_TIMESTAMP_LENGTH;
    return new Block().i(0).b(familyLength).bytes(family).b(flag).vint(keyLength).vint(VALUE.length)
      .vint(commonPrefix).bytes(Bytes.toBytes(rowLength)).bytes(ROW).bytes(QUALIFIER).b(1)
      .b(KeyValue.Type.Put.getCode()).bytes(VALUE).toArray();
  }

  private static byte[] keyWithRowLength(int rowLength) {
    byte[] key = KEY.clone();
    Bytes.putShort(key, 0, (short) rowLength);
    return key;
  }

  private static byte[] keyWithFamilyLength(int familyLength) {
    byte[] key = KEY.clone();
    key[Bytes.SIZEOF_SHORT + ROW.length] = (byte) familyLength;
    return key;
  }

  /** Backing buffer layout used to exercise heap, direct, and multi-buffer inputs. */
  private enum BufferKind {
    HEAP,
    DIRECT,
    MULTI
  }

  private static ByteBuff wrap(byte[] block, BufferKind kind) {
    switch (kind) {
      case HEAP:
        return new SingleByteBuff(ByteBuffer.wrap(block));
      case DIRECT:
        ByteBuffer bb = ByteBuffer.allocateDirect(block.length + SLACK);
        bb.put(block);
        bb.flip();
        return new SingleByteBuff(bb);
      default:
        // Split across a heap first half and a direct second half.
        int split = block.length / 2;
        ByteBuffer second = ByteBuffer.allocateDirect(block.length - split);
        second.put(block, split, block.length - split);
        second.flip();
        return new MultiByteBuff(ByteBuffer.wrap(Arrays.copyOf(block, split)), second);
    }
  }

  private static void assertFirstKey(DataBlockEncoding encoding, byte[] block) {
    for (BufferKind kind : BufferKind.values()) {
      ExtendedCell key = encoding.getEncoder().getFirstKeyCellInBlock(wrap(block, kind));
      assertEquals(0,
        PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR, FIRST, key),
        encoding + ", " + kind);
      assertEquals(ROW.length, key.getRowLength(), encoding + ", " + kind);
      assertEquals(FAMILY.length, key.getFamilyLength(), encoding + ", " + kind);
    }
  }

  private static void assertCorrupt(DataBlockEncoding encoding, byte[] block, String expected) {
    for (BufferKind kind : BufferKind.values()) {
      IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
        () -> encoding.getEncoder().getFirstKeyCellInBlock(wrap(block, kind)),
        encoding + ", " + kind);
      assertTrue(e.getMessage().startsWith("Corrupt encoded data block: first key "),
        encoding + ", " + kind + ": " + e.getMessage());
      assertTrue(e.getMessage().contains(expected), encoding + ", " + kind + ": " + e.getMessage());
    }
  }

  @Test
  public void testValidFirstKey() throws IOException {
    for (DataBlockEncoding encoding : ENCODINGS) {
      assertFirstKey(encoding, block(encoding, KEY.length, 0, KEY));
    }
  }

  @Test
  public void testEncodedFirstKey() throws IOException {
    // Exercise rows larger than the initial seeker key buffer, with and without tags.
    byte[] row = new byte[600];
    Arrays.fill(row, (byte) 'r');
    for (boolean includesTags : new boolean[] { false, true }) {
      List<KeyValue> kvs =
        Arrays.asList(new KeyValue(row, FAMILY, QUALIFIER, 2L, KeyValue.Type.Put, VALUE),
          new KeyValue(row, FAMILY, Bytes.toBytes("q2"), 1L, KeyValue.Type.Put, VALUE));
      HFileContext meta = new HFileContextBuilder().withHBaseCheckSum(false).withIncludesMvcc(false)
        .withIncludesTags(includesTags).withCompression(Compression.Algorithm.NONE).build();
      for (DataBlockEncoding encoding : ENCODINGS) {
        DataBlockEncoder encoder = encoding.getEncoder();
        for (boolean direct : new boolean[] { false, true }) {
          HFileBlockEncodingContext ctx = encoder.newDataBlockEncodingContext(conf, encoding,
            TestDataBlockEncoders.HFILEBLOCK_DUMMY_HEADER, meta);
          ByteBuffer encoded = TestDataBlockEncoders.encodeKeyValues(encoding, kvs, ctx, direct);
          ExtendedCell key = encoder.getFirstKeyCellInBlock(new SingleByteBuff(encoded));
          assertEquals(0,
            PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR, kvs.get(0), key),
            encoding + ", direct=" + direct);
        }
      }
    }
  }

  @Test
  public void testKeyLengthOutOfRange() throws IOException {
    for (DataBlockEncoding encoding : ENCODINGS) {
      // Negative, smaller than minimum key infrastructure, and exceeding block bounds.
      for (int keyLength : new int[] { -1, 4, KEY.length + 100, 1 << 20 }) {
        assertCorrupt(encoding, block(encoding, keyLength, 0, KEY), "key length " + keyLength);
      }
    }
  }

  @Test
  public void testRowLengthOutOfRange() throws IOException {
    for (DataBlockEncoding encoding : ENCODINGS) {
      // Exceeding key length, overflowing past remaining key fields, and negative.
      for (int rowLength : new int[] { 30000, KEY.length - 11, -32768 }) {
        assertCorrupt(encoding, block(encoding, KEY.length, 0, keyWithRowLength(rowLength)),
          "row length " + rowLength);
      }
    }
  }

  @Test
  public void testFamilyLengthOutOfRange() throws IOException {
    for (DataBlockEncoding encoding : new DataBlockEncoding[] { DataBlockEncoding.PREFIX,
      DataBlockEncoding.FAST_DIFF, DataBlockEncoding.ROW_INDEX_V1 }) {
      for (int familyLength : new int[] { 100, KEY.length, -1 }) {
        assertCorrupt(encoding, block(encoding, KEY.length, 0, keyWithFamilyLength(familyLength)),
          "family length " + familyLength);
      }
    }
    // DIFF stores the shared family length in the block header.
    for (int familyLength : new int[] { 100, -1 }) {
      assertCorrupt(DataBlockEncoding.DIFF,
        diffBlock(familyLength, FAMILY, KEY.length, 0, (short) ROW.length, 0),
        "family length " + familyLength);
    }
    // Family fits in the block header but exceeds the declared key length.
    byte[] family = new byte[20];
    assertCorrupt(DataBlockEncoding.DIFF,
      diffBlock(family.length, family, KEY.length, 0, (short) ROW.length, 0),
      "key length " + KEY.length + " and family length " + family.length);
  }

  @Test
  public void testNonZeroCommonPrefix() throws IOException {
    for (DataBlockEncoding encoding : new DataBlockEncoding[] { DataBlockEncoding.PREFIX,
      DataBlockEncoding.DIFF, DataBlockEncoding.FAST_DIFF }) {
      assertCorrupt(encoding, block(encoding, KEY.length, 3, KEY), "common prefix length 3");
    }
  }

  @Test
  public void testDiffTimestampOutsideBlock() throws IOException {
    // Flag declares an 8-byte timestamp, but the block terminates after 1 byte plus type.
    byte[] block = diffBlock(FAMILY.length, FAMILY, KEY.length, 0, (short) ROW.length, 7);
    block = Arrays.copyOf(block, block.length - VALUE.length);
    assertCorrupt(DataBlockEncoding.DIFF, block, "timestamp and type");
  }

  /**
   * Verifies that {@link HFileScanner#seekBefore} translates a corrupt first key into a
   * {@link CorruptHFileException} with file context.
   */
  @Test
  public void testReaderReportsCorruptFirstKey(TestInfo testInfo) throws IOException {
    byte[] marker = Bytes.toBytes("firstKeyRowMarker");
    KeyValue last = new KeyValue(Bytes.toBytes("zz"), FAMILY, QUALIFIER, 1L, VALUE);
    for (DataBlockEncoding encoding : ENCODINGS) {
      Path path = new Path(TEST_UTIL.getDataTestDir(testInfo.getTestMethod().get().getName()),
        encoding.name());
      HFileContext context = new HFileContextBuilder().withDataBlockEncoding(encoding)
        .withChecksumType(ChecksumType.NULL).withIncludesTags(false).build();
      CacheConfig cacheConf = new CacheConfig(conf);
      try (HFile.Writer writer = HFile.getWriterFactory(conf, cacheConf).withPath(fs, path)
        .withFileContext(context).create()) {
        writer.append(new KeyValue(marker, FAMILY, QUALIFIER, 1L, VALUE));
        writer.append(last);
      }
      try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf);
        HFileScanner scanner = reader.getScanner(conf, false, false)) {
        assertTrue(scanner.seekBefore(last), encoding.name());
        assertTrue(Bytes.equals(marker, 0, marker.length, scanner.getCell().getRowArray(),
          scanner.getCell().getRowOffset(), scanner.getCell().getRowLength()), encoding.name());
      }
      // Corrupt the 2-byte row length preceding the first key's row in the data block.
      byte[] file = new byte[(int) fs.getFileStatus(path).getLen()];
      try (FSDataInputStream in = fs.open(path)) {
        in.readFully(file);
      }
      int rowOffset = indexOf(file, marker);
      assertTrue(rowOffset > 0, encoding.name());
      assertEquals(marker.length, Bytes.toShort(file, rowOffset - Bytes.SIZEOF_SHORT));
      Bytes.putShort(file, rowOffset - Bytes.SIZEOF_SHORT, (short) 30000);
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(file);
      }
      try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf);
        HFileScanner scanner = reader.getScanner(conf, false, false)) {
        CorruptHFileException e =
          assertThrows(CorruptHFileException.class, () -> scanner.seekBefore(last));
        assertTrue(e.getMessage().contains("row length 30000"), e.getMessage());
        assertTrue(e.getMessage().contains(path.getName()), e.getMessage());
      }
    }
  }

  /**
   * Verifies that {@link HFileScanner#seekBefore} reports a block that ends inside its first key as
   * a {@link CorruptHFileException} with file context.
   */
  @Test
  public void testReaderReportsBlockEndingInFirstKey(TestInfo testInfo) throws IOException {
    KeyValue last = new KeyValue(Bytes.toBytes("zz"), FAMILY, QUALIFIER, 1L, VALUE);
    for (DataBlockEncoding encoding : new DataBlockEncoding[] { DataBlockEncoding.PREFIX,
      DataBlockEncoding.FAST_DIFF }) {
      Path path = new Path(TEST_UTIL.getDataTestDir(testInfo.getTestMethod().get().getName()),
        encoding.name());
      HFileContext context = new HFileContextBuilder().withDataBlockEncoding(encoding)
        .withChecksumType(ChecksumType.NULL).withIncludesTags(false).build();
      CacheConfig cacheConf = new CacheConfig(conf);
      try (HFile.Writer writer = HFile.getWriterFactory(conf, cacheConf).withPath(fs, path)
        .withFileContext(context).create()) {
        writer.append(FIRST);
        writer.append(last);
      }
      byte[] file = new byte[(int) fs.getFileStatus(path).getLen()];
      try (FSDataInputStream in = fs.open(path)) {
        in.readFully(file);
      }
      // The data block is the first block of the file. Turn everything from the key length of
      // its first cell to the end of the block into a variable length integer that never ends.
      int blockEnd = HConstants.HFILEBLOCK_HEADER_SIZE + Bytes.toInt(file, BlockType.MAGIC_LENGTH);
      int keyLengthOffset = HConstants.HFILEBLOCK_HEADER_SIZE + DataBlockEncoding.ID_SIZE
        + Bytes.SIZEOF_INT + (encoding == DataBlockEncoding.FAST_DIFF ? Bytes.SIZEOF_BYTE : 0);
      assertTrue(keyLengthOffset < blockEnd && blockEnd < file.length, encoding.name());
      Arrays.fill(file, keyLengthOffset, blockEnd, (byte) 0xff);
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(file);
      }
      try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf);
        HFileScanner scanner = reader.getScanner(conf, false, false)) {
        CorruptHFileException e =
          assertThrows(CorruptHFileException.class, () -> scanner.seekBefore(last));
        assertTrue(e.getMessage().contains("the block ends inside its first key"), e.getMessage());
        assertTrue(e.getMessage().contains(path.getName()), e.getMessage());
      }
    }
  }

  private static int indexOf(byte[] array, byte[] target) {
    outer: for (int i = 0; i <= array.length - target.length; i++) {
      for (int j = 0; j < target.length; j++) {
        if (array[i + j] != target[j]) {
          continue outer;
        }
      }
      return i;
    }
    return -1;
  }
}
