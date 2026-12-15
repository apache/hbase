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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.ArrayBackedTag;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.Tag;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.CorruptHFileException;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.io.hfile.HFileScanner;
import org.apache.hadoop.hbase.io.util.Dictionary;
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
import org.junit.jupiter.api.function.Executable;

/**
 * Tests length and bounds validation in PREFIX, DIFF, and FAST_DIFF data block seekers across heap,
 * direct, and multi-buffer inputs, along with valid round trip decoding.
 */
@org.junit.jupiter.api.Tag(IOTests.TAG)
@org.junit.jupiter.api.Tag(SmallTests.TAG)
public class TestCorruptEncodedDataBlocks {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  // Extra capacity beyond buffer limit to catch reads past limit on direct buffers
  private static final int SLACK = 4096;
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] VALUE = Bytes.toBytes("value");
  private static final byte[] K1 = key("row1", "q1");
  private static final byte[] K2 = key("row1", "q2");
  private static final KeyValue LAST_ROW =
    new KeyValue(Bytes.toBytes("row9"), FAMILY, Bytes.toBytes("q"), 1L, KeyValue.Type.Put);

  private static Configuration conf;
  private static FileSystem fs;

  @BeforeAll
  public static void setUp() throws IOException {
    conf = TEST_UTIL.getConfiguration();
    fs = TEST_UTIL.getTestFileSystem();
  }

  private static byte[] key(String row, String qualifier) {
    return new KeyValue(Bytes.toBytes(row), FAMILY, Bytes.toBytes(qualifier), 1L, KeyValue.Type.Put)
      .getKey();
  }

  /** Builder for synthetic encoded data blocks with the leading 4-byte size slot. */
  private static final class Block {
    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    Block() {
      out.write(new byte[Bytes.SIZEOF_INT], 0, Bytes.SIZEOF_INT);
    }

    Block vint(int value) throws IOException {
      ByteBufferUtils.putCompressedInt(out, value);
      return this;
    }

    Block b(int value) {
      out.write(value);
      return this;
    }

    Block bytes(byte[] bytes) {
      return bytes(bytes, 0, bytes.length);
    }

    Block bytes(byte[] bytes, int offset, int length) {
      out.write(bytes, offset, length);
      return this;
    }

    Block filler(int length) {
      return bytes(new byte[length]);
    }

    int size() {
      return out.size();
    }

    byte[] toArray() {
      return out.toByteArray();
    }
  }

  private static DataBlockEncoder.EncodedSeeker createSeeker(DataBlockEncoding encoding,
    boolean includesTags) {
    HFileContext meta = new HFileContextBuilder().withHBaseCheckSum(false).withIncludesMvcc(false)
      .withIncludesTags(includesTags).withCompression(Compression.Algorithm.NONE).build();
    DataBlockEncoder encoder = encoding.getEncoder();
    return encoder.createSeeker(encoder.newDataBlockDecodingContext(conf, meta));
  }

  /** Backing buffer layout used to exercise heap, direct, and multi-buffer seeker paths. */
  private enum BufferKind {
    HEAP,
    DIRECT,
    MULTI
  }

  private static ByteBuff wrap(byte[] block, boolean direct) {
    return wrap(block, direct ? BufferKind.DIRECT : BufferKind.HEAP);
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

  private interface SeekerAction {
    void run(DataBlockEncoder.EncodedSeeker seeker);
  }

  private static final SeekerAction NEXT_ALL = seeker -> {
    while (seeker.next()) {
      seeker.getCell();
    }
  };

  private static final SeekerAction SEEK_LAST_ROW =
    seeker -> seeker.seekToKeyInBlock(LAST_ROW, false);

  /**
   * Verifies that running {@code action} on {@code block} fails with
   * {@link CorruptEncodedBlockException} across all buffer layouts and clears seeker key state.
   */
  private static void assertCorrupt(DataBlockEncoding encoding, boolean includesTags, byte[] block,
    SeekerAction action, String expected) {
    for (BufferKind kind : BufferKind.values()) {
      DataBlockEncoder.EncodedSeeker seeker = createSeeker(encoding, includesTags);
      Executable load = () -> {
        seeker.setCurrentBuffer(wrap(block, kind));
        action.run(seeker);
      };
      CorruptEncodedBlockException e = assertTimeoutPreemptively(TIMEOUT,
        () -> assertThrows(CorruptEncodedBlockException.class, load));
      assertTrue(e.getMessage().contains(expected), encoding + ", " + kind + ": " + e.getMessage());
      // Cleared key state rejects further comparisons until the seeker is rewound.
      assertThrows(IllegalArgumentException.class,
        () -> seeker.compareKey(CellComparatorImpl.COMPARATOR, LAST_ROW), encoding + ", " + kind);
    }
  }

  private static int commonPrefix(byte[] a, byte[] b) {
    return Bytes.findCommonPrefix(a, b, a.length, b.length, 0, 0);
  }

  /** Appends a PREFIX-encoded cell, including tags when {@code tags} is non-null. */
  private static Block prefixCell(Block block, byte[] key, int common, int valueLength,
    byte[] value, byte[] tags) throws IOException {
    block.vint(key.length - common).vint(valueLength).vint(common);
    block.bytes(key, common, key.length - common).bytes(value);
    if (tags != null) {
      block.vint(tags.length).bytes(tags);
    }
    return block;
  }

  @Test
  public void testPrefixNegativeValueLength() throws IOException {
    Block block = prefixCell(new Block(), K1, 0, VALUE.length, VALUE, null);
    int common = commonPrefix(K1, K2);
    int keyRest = K2.length - common;
    block.vint(keyRest).vint(-1).vint(common).bytes(K2, common, keyRest);
    assertCorrupt(DataBlockEncoding.PREFIX, false, block.toArray(), SEEK_LAST_ROW,
      "value length -1");
  }

  @Test
  public void testPrefixNegativeTagsLength() throws IOException {
    byte[] tags = new byte[] { 0, 2, 1, 'x' };
    Block block = prefixCell(new Block(), K1, 0, VALUE.length, VALUE, tags);
    int common = commonPrefix(K1, K2);
    prefixCell(block, K2, common, VALUE.length, VALUE, null);
    block.vint(-1);
    assertCorrupt(DataBlockEncoding.PREFIX, true, block.toArray(), SEEK_LAST_ROW, "tags length -1");
  }

  @Test
  public void testPrefixCommonPrefixOutOfRange() throws IOException {
    // Nonzero common prefix on first cell
    byte[] block = prefixCell(new Block(), K1, 2, VALUE.length, VALUE, null).toArray();
    assertCorrupt(DataBlockEncoding.PREFIX, false, block, NEXT_ALL, "common prefix length 2");
    // Negative common prefix
    block =
      new Block().vint(K1.length).vint(VALUE.length).vint(-8).bytes(K1).bytes(VALUE).toArray();
    assertCorrupt(DataBlockEncoding.PREFIX, false, block, NEXT_ALL, "common prefix length -8");
    // Common prefix longer than the previous key
    Block b = prefixCell(new Block(), K1, 0, VALUE.length, VALUE, null);
    b.vint(1).vint(VALUE.length).vint(K1.length + 1).b(0).bytes(VALUE);
    assertCorrupt(DataBlockEncoding.PREFIX, false, b.toArray(), NEXT_ALL,
      "common prefix length " + (K1.length + 1));
  }

  @Test
  public void testPrefixRowLongerThanKey() throws IOException {
    byte[] key = K1.clone();
    Bytes.putShort(key, 0, (short) 30000);
    byte[] block = prefixCell(new Block(), key, 0, VALUE.length, VALUE, null).toArray();
    assertCorrupt(DataBlockEncoding.PREFIX, false, block, NEXT_ALL, "row length 30000");
  }

  @Test
  public void testPrefixKeyLongerThanBlock() throws IOException {
    // Declared key length exceeds both the initial key buffer and remaining block bytes
    byte[] block =
      new Block().vint(600).vint(VALUE.length).vint(0).bytes(K1).bytes(VALUE).toArray();
    assertCorrupt(DataBlockEncoding.PREFIX, false, block, NEXT_ALL, "key length 600");
  }

  @Test
  public void testPrefixValueLongerThanBlock() throws IOException {
    byte[] block = prefixCell(new Block(), K1, 0, 1000, VALUE, null).toArray();
    assertCorrupt(DataBlockEncoding.PREFIX, false, block, NEXT_ALL, "value length 1000");
  }

  /**
   * Verifies that compressed tags holding a tag length or a dictionary index that does not fit are
   * reported as a corrupt block.
   */
  @Test
  public void testPrefixCompressedTagsCannotBeUncompressed() throws IOException {
    HFileContext meta = new HFileContextBuilder().withHBaseCheckSum(false).withIncludesMvcc(false)
      .withIncludesTags(true).withCompressTags(true).withCompression(Compression.Algorithm.NONE)
      .build();
    DataBlockEncoder encoder = DataBlockEncoding.PREFIX.getEncoder();
    // One tag of type 1 and value x, stored in full
    byte[] valid = prefixCell(new Block(), K1, 0, VALUE.length, VALUE, null).vint(4)
      .b(Dictionary.NOT_IN_DICTIONARY).b(2).b(1).b('x').toArray();
    // The tag declares 100 bytes but the block ends after 2
    byte[] longTag = prefixCell(new Block(), K1, 0, VALUE.length, VALUE, null).vint(4)
      .b(Dictionary.NOT_IN_DICTIONARY).b(100).b(1).b('x').toArray();
    // The tag refers to a dictionary entry that was never added
    byte[] missingEntry =
      prefixCell(new Block(), K1, 0, VALUE.length, VALUE, null).vint(4).b(0).b(5).toArray();
    for (BufferKind kind : BufferKind.values()) {
      DataBlockEncoder.EncodedSeeker seeker =
        encoder.createSeeker(encoder.newDataBlockDecodingContext(conf, meta));
      seeker.setCurrentBuffer(wrap(valid, kind));
      assertEquals(4, seeker.getCell().getTagsLength(), kind.name());
      for (byte[] block : new byte[][] { longTag, missingEntry }) {
        CorruptEncodedBlockException e = assertThrows(CorruptEncodedBlockException.class,
          () -> seeker.setCurrentBuffer(wrap(block, kind)), kind.name());
        assertTrue(e.getMessage().contains("cannot be uncompressed"), kind + ": " + e.getMessage());
      }
    }
  }

  /** Starts a DIFF block with the shared column family and first cell header. */
  private static Block diffFirstCell(int keyLength, int commonPrefix) throws IOException {
    // Flag 0 encodes explicit lengths, cell type, and a 1-byte timestamp.
    return new Block().b(FAMILY.length).bytes(FAMILY).b(0).vint(keyLength).vint(VALUE.length)
      .vint(commonPrefix);
  }

  @Test
  public void testDiffRowLongerThanKey() throws IOException {
    byte[] block = diffFirstCell(K1.length, 0).b(30000 >> 8).b(30000 & 0xff).filler(64).toArray();
    assertCorrupt(DataBlockEncoding.DIFF, false, block, NEXT_ALL, "row length 30000");
  }

  @Test
  public void testDiffNegativeKeyLength() throws IOException {
    byte[] block = diffFirstCell(-5, 0).filler(64).toArray();
    assertCorrupt(DataBlockEncoding.DIFF, false, block, NEXT_ALL, "key length -5");
  }

  @Test
  public void testDiffCommonPrefixOutOfRange() throws IOException {
    byte[] block = diffFirstCell(K1.length, 4).filler(64).toArray();
    assertCorrupt(DataBlockEncoding.DIFF, false, block, NEXT_ALL, "common prefix length 4");
    block = diffFirstCell(K1.length, -3).filler(64).toArray();
    assertCorrupt(DataBlockEncoding.DIFF, false, block, NEXT_ALL, "common prefix length -3");
  }

  @Test
  public void testDiffNegativeFamilyLength() throws IOException {
    byte[] block = new Block().b(-2).filler(64).toArray();
    assertCorrupt(DataBlockEncoding.DIFF, false, block, NEXT_ALL, "family length -2");
  }

  /** Builds a FAST_DIFF first cell for K1 and VALUE. */
  private static Block fastDiffFirstCell(int flag, int keyLength, int commonPrefix)
    throws IOException {
    // First cell stores the full key (including 8-byte timestamp and type) followed by value.
    return new Block().b(flag).vint(keyLength).vint(VALUE.length).vint(commonPrefix).bytes(K1)
      .bytes(VALUE);
  }

  @Test
  public void testFastDiffSameValueWithNewLength() throws IOException {
    // Second cell sets FLAG_SAME_VALUE while declaring a mismatched value length.
    int flag = FastDiffDeltaEncoder.FLAG_SAME_KEY_LENGTH | FastDiffDeltaEncoder.FLAG_SAME_TYPE
      | FastDiffDeltaEncoder.FLAG_SAME_VALUE;
    int common = commonPrefix(K1, K2);
    int keyRest = K2.length - KeyValue.TIMESTAMP_TYPE_SIZE - common;
    byte[] block =
      fastDiffFirstCell(0, K1.length, 0).b(flag).vint(1000).vint(common).bytes(K2, common, keyRest)
        .bytes(K2, K2.length - KeyValue.TIMESTAMP_TYPE_SIZE, Bytes.SIZEOF_LONG).toArray();
    assertCorrupt(DataBlockEncoding.FAST_DIFF, false, block, NEXT_ALL, "value length 1000");

    // Reusing the previous value with FLAG_SAME_VALUE_LENGTH succeeds.
    block = fastDiffFirstCell(0, K1.length, 0).b(flag | FastDiffDeltaEncoder.FLAG_SAME_VALUE_LENGTH)
      .vint(common).bytes(K2, common, keyRest)
      .bytes(K2, K2.length - KeyValue.TIMESTAMP_TYPE_SIZE, Bytes.SIZEOF_LONG).toArray();
    for (boolean direct : new boolean[] { false, true }) {
      DataBlockEncoder.EncodedSeeker seeker = createSeeker(DataBlockEncoding.FAST_DIFF, false);
      seeker.setCurrentBuffer(wrap(block, direct));
      assertTrue(seeker.next());
      ExtendedCell cell = seeker.getCell();
      assertEquals(0, PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR,
        new KeyValue(Bytes.toBytes("row1"), FAMILY, Bytes.toBytes("q2"), 1L, VALUE), cell));
      assertEquals(Bytes.toString(VALUE), Bytes.toString(CellUtil.cloneValue(cell)));
      assertFalse(seeker.next());
    }
  }

  @Test
  public void testFastDiffFirstCellOutOfRange() throws IOException {
    // First cell cannot reference a prior value or common prefix.
    byte[] block = fastDiffFirstCell(FastDiffDeltaEncoder.FLAG_SAME_VALUE, K1.length, 0).toArray();
    assertCorrupt(DataBlockEncoding.FAST_DIFF, false, block, NEXT_ALL, "repeating the value");
    block = fastDiffFirstCell(0, K1.length, 8).toArray();
    assertCorrupt(DataBlockEncoding.FAST_DIFF, false, block, NEXT_ALL, "common prefix length 8");
  }

  @Test
  public void testFastDiffKeyLongerThanBlock() throws IOException {
    byte[] block = fastDiffFirstCell(0, 600, 0).toArray();
    assertCorrupt(DataBlockEncoding.FAST_DIFF, false, block, NEXT_ALL, "key length 600");
  }

  @Test
  public void testFastDiffRowLongerThanKey() throws IOException {
    byte[] key = K1.clone();
    Bytes.putShort(key, 0, (short) 30000);
    byte[] block = new Block().b(0).vint(key.length).vint(VALUE.length).vint(0).bytes(key)
      .bytes(VALUE).toArray();
    assertCorrupt(DataBlockEncoding.FAST_DIFF, false, block, NEXT_ALL, "row length 30000");
  }

  private static KeyValue cell(byte[] row, String qualifier, long ts, byte[] value, Tag[] tags) {
    return tags == null
      ? new KeyValue(row, FAMILY, Bytes.toBytes(qualifier), ts, value)
      : new KeyValue(row, FAMILY, Bytes.toBytes(qualifier), ts, value, tags);
  }

  private static List<KeyValue> sampleCells(boolean includesTags) {
    Tag[] tags =
      includesTags ? new Tag[] { new ArrayBackedTag((byte) 1, Bytes.toBytes("tag")) } : null;
    List<KeyValue> kvs = new ArrayList<>();
    for (String row : new String[] { "a", "aa", "aab", "b", "bb", "c" }) {
      for (int q = 0; q < 3; q++) {
        // Include repeated and empty values to cover FAST_DIFF value reuse.
        byte[] value = q == 2 ? HConstants.EMPTY_BYTE_ARRAY : VALUE;
        kvs.add(cell(Bytes.toBytes(row), "q" + q, 10L - q, value, tags));
      }
    }
    // Include a row larger than the initial seeker key buffer followed by a short row.
    byte[] longRow = new byte[700];
    Arrays.fill(longRow, (byte) 'd');
    kvs.add(cell(longRow, "q", 1L, VALUE, tags));
    kvs.add(cell(Bytes.toBytes("e"), "q", 1L, VALUE, tags));
    return kvs;
  }

  @Test
  public void testValidBlocksRoundTrip() throws IOException {
    for (DataBlockEncoding encoding : new DataBlockEncoding[] { DataBlockEncoding.PREFIX,
      DataBlockEncoding.DIFF, DataBlockEncoding.FAST_DIFF }) {
      for (boolean includesTags : new boolean[] { false, true }) {
        List<KeyValue> kvs = sampleCells(includesTags);
        DataBlockEncoder encoder = encoding.getEncoder();
        HFileContext meta =
          new HFileContextBuilder().withHBaseCheckSum(false).withIncludesMvcc(false)
            .withIncludesTags(includesTags).withCompression(Compression.Algorithm.NONE).build();
        for (boolean direct : new boolean[] { false, true }) {
          HFileBlockEncodingContext ctx = encoder.newDataBlockEncodingContext(conf, encoding,
            TestDataBlockEncoders.HFILEBLOCK_DUMMY_HEADER, meta);
          ByteBuffer encoded = TestDataBlockEncoders.encodeKeyValues(encoding, kvs, ctx, direct);
          DataBlockEncoder.EncodedSeeker seeker = createSeeker(encoding, includesTags);
          seeker.setCurrentBuffer(new SingleByteBuff(encoded));
          int i = 0;
          do {
            assertEquals(0, PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR,
              kvs.get(i), seeker.getCell()), encoding + " cell " + i);
            assertEquals(kvs.get(i).getValueLength(), seeker.getCell().getValueLength());
            assertEquals(kvs.get(i).getTagsLength(), seeker.getCell().getTagsLength());
            i++;
          } while (seeker.next());
          assertEquals(kvs.size(), i);
          for (KeyValue kv : kvs) {
            seeker.rewind();
            assertEquals(0, seeker.seekToKeyInBlock(kv, false));
            assertEquals(0, PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR, kv,
              seeker.getCell()));
          }
        }
      }
    }
  }

  /**
   * Verifies that HFile scanning translates a corrupt encoded block into a
   * {@link CorruptHFileException} with file context.
   */
  @Test
  public void testReaderReportsCorruptBlock(TestInfo testInfo) throws IOException {
    byte[] marker = Bytes.toBytes("encodedRowMarker");
    for (DataBlockEncoding encoding : new DataBlockEncoding[] { DataBlockEncoding.PREFIX,
      DataBlockEncoding.DIFF, DataBlockEncoding.FAST_DIFF }) {
      Path path = new Path(TEST_UTIL.getDataTestDir(testInfo.getTestMethod().get().getName()),
        encoding.name());
      HFileContext context = new HFileContextBuilder().withDataBlockEncoding(encoding)
        .withChecksumType(ChecksumType.NULL).withIncludesTags(false).build();
      CacheConfig cacheConf = new CacheConfig(conf);
      try (HFile.Writer writer = HFile.getWriterFactory(conf, cacheConf).withPath(fs, path)
        .withFileContext(context).create()) {
        writer.append(new KeyValue(marker, FAMILY, Bytes.toBytes("q"), 1L, VALUE));
        writer.append(new KeyValue(Bytes.toBytes("zz"), FAMILY, Bytes.toBytes("q"), 1L, VALUE));
      }
      // Corrupt the 2-byte row length preceding the first cell's row in the data block.
      byte[] file = new byte[(int) fs.getFileStatus(path).getLen()];
      try (FSDataInputStream in = fs.open(path)) {
        in.readFully(file);
      }
      int rowOffset = indexOf(file, marker);
      assertTrue(rowOffset > 0);
      assertEquals(marker.length, Bytes.toShort(file, rowOffset - Bytes.SIZEOF_SHORT));
      Bytes.putShort(file, rowOffset - Bytes.SIZEOF_SHORT, (short) 30000);
      try (FSDataOutputStream out = fs.create(path, true)) {
        out.write(file);
      }
      try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf);
        HFileScanner scanner = reader.getScanner(conf, false, false)) {
        CorruptHFileException e = assertThrows(CorruptHFileException.class, scanner::seekTo);
        assertTrue(e.getMessage().contains("row length 30000"), e.getMessage());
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
