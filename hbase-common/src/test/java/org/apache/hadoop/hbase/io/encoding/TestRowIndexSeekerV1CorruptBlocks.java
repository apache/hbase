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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.nio.MultiByteBuff;
import org.apache.hadoop.hbase.nio.SingleByteBuff;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.io.WritableUtils;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * Tests validation of ROW_INDEX_V1 row index metadata and cell lengths in {@link RowIndexSeekerV1}
 * across heap, direct, and multi-buffer inputs, along with valid block decoding.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestRowIndexSeekerV1CorruptBlocks {

  private static final Duration TIMEOUT = Duration.ofSeconds(60);
  // Extra capacity beyond buffer limit to catch reads past limit on direct buffers
  private static final int SLACK = 4096;
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] VALUE = Bytes.toBytes("value");
  private static final byte[] TAGS = new byte[] { 0, 2, 1, 'x' };
  private static final byte[] K1 = key("row1", "q1");
  private static final byte[] K2 = key("row1", "q2");
  private static final byte[] K3 = key("row2", "q1");
  private static final KeyValue LAST_ROW =
    new KeyValue(Bytes.toBytes("row9"), FAMILY, Bytes.toBytes("q"), 1L, KeyValue.Type.Put);

  private static byte[] key(String row, String qualifier) {
    return new KeyValue(Bytes.toBytes(row), FAMILY, Bytes.toBytes(qualifier), 1L, KeyValue.Type.Put)
      .getKey();
  }

  private static RowIndexSeekerV1 newSeeker(boolean includesTags, boolean includesMvcc) {
    HFileContext context = new HFileContextBuilder().withIncludesMvcc(includesMvcc)
      .withIncludesTags(includesTags).withCellComparator(CellComparatorImpl.COMPARATOR).build();
    return new RowIndexSeekerV1(new HFileBlockDefaultDecodingContext(new Configuration(), context));
  }

  /** Builder for the cell data section of a synthetic ROW_INDEX_V1 block. */
  private static final class Data {
    private final ByteArrayOutputStream baos = new ByteArrayOutputStream();
    private final DataOutputStream out = new DataOutputStream(baos);

    /** Appends explicit key/value length headers followed by the given key and value bytes. */
    Data kv(int keyLength, int valueLength, byte[] key, byte[] value) throws IOException {
      out.writeInt(keyLength);
      out.writeInt(valueLength);
      out.write(key);
      out.write(value);
      return this;
    }

    Data kv(byte[] key, byte[] value) throws IOException {
      return kv(key.length, value.length, key, value);
    }

    Data tags(int tagsLength, byte[] tags) throws IOException {
      out.writeShort(tagsLength);
      out.write(tags);
      return this;
    }

    Data tags(byte[] tags) throws IOException {
      return tags(tags.length, tags);
    }

    Data seqId(long seqId) throws IOException {
      WritableUtils.writeVLong(out, seqId);
      return this;
    }

    Data bytes(byte[] bytes) throws IOException {
      out.write(bytes);
      return this;
    }

    int size() {
      return baos.size();
    }

    byte[] toArray() {
      return baos.toByteArray();
    }
  }

  /** Assembles a ROW_INDEX_V1 block using explicit trailer metadata values. */
  private static byte[] block(byte[] data, int rowCount, int[] rowOffsets, int dataSize)
    throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    dos.write(data);
    dos.writeInt(rowCount);
    for (int offset : rowOffsets) {
      dos.writeInt(offset);
    }
    dos.writeInt(dataSize);
    return baos.toByteArray();
  }

  /** Assembles a well-formed ROW_INDEX_V1 block from cell data and row start offsets. */
  private static byte[] block(Data data, int... rowOffsets) throws IOException {
    return block(data.toArray(), rowOffsets.length, rowOffsets, data.size());
  }

  /** Backing buffer layout used to exercise heap, direct, and multi-buffer seeker paths. */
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

  private interface SeekerAction {
    void run(RowIndexSeekerV1 seeker);
  }

  private static final SeekerAction LOAD = seeker -> {
  };

  private static final SeekerAction NEXT_ALL = seeker -> {
    seeker.getCell();
    while (seeker.next()) {
      seeker.getCell();
    }
  };

  private static final SeekerAction SEEK_LAST_ROW =
    seeker -> seeker.seekToKeyInBlock(LAST_ROW, false);

  /**
   * Verifies that running {@code action} on {@code block} fails with {@link IllegalStateException}
   * across all buffer layouts and clears seeker cell state.
   */
  private static void assertCorrupt(boolean includesTags, boolean includesMvcc, byte[] block,
    SeekerAction action, String expected) {
    for (BufferKind kind : BufferKind.values()) {
      RowIndexSeekerV1 seeker = newSeeker(includesTags, includesMvcc);
      Executable load = () -> {
        seeker.setCurrentBuffer(wrap(block, kind));
        action.run(seeker);
      };
      IllegalStateException e = assertTimeoutPreemptively(TIMEOUT,
        () -> assertThrows(IllegalStateException.class, load), kind.toString());
      assertTrue(e.getMessage().startsWith("Corrupt ROW_INDEX_V1 data block: "),
        kind + ": " + e.getMessage());
      assertTrue(e.getMessage().contains(expected), kind + ": " + e.getMessage());
      // Cleared cell state rejects further access until the seeker is rewound.
      assertThrows(RuntimeException.class, seeker::getCell, kind.toString());
      assertThrows(RuntimeException.class,
        () -> seeker.compareKey(CellComparatorImpl.COMPARATOR, LAST_ROW), kind.toString());
    }
  }

  private static void assertCellEquals(byte[] key, byte[] value, int tagsLength, long seqId,
    ExtendedCell cell) {
    assertEquals(0, PrivateCellUtil.compareKeyIgnoresMvcc(CellComparatorImpl.COMPARATOR,
      new KeyValue.KeyOnlyKeyValue(key), cell));
    assertArrayEquals(value, CellUtil.cloneValue(cell));
    assertEquals(tagsLength, cell.getTagsLength());
    assertEquals(seqId, cell.getSequenceId());
  }

  @Test
  public void testValidBlock() throws IOException {
    Data data = new Data();
    data.kv(K1, VALUE).tags(TAGS).seqId(10);
    data.kv(K2, VALUE).tags(new byte[0]).seqId(1L << 40);
    int row2 = data.size();
    data.kv(K3, VALUE).tags(TAGS).seqId(0);
    byte[] block = block(data, 0, row2);
    for (BufferKind kind : BufferKind.values()) {
      RowIndexSeekerV1 seeker = newSeeker(true, true);
      seeker.setCurrentBuffer(wrap(block, kind));
      assertCellEquals(K1, VALUE, TAGS.length, 10, seeker.getCell());
      assertTrue(seeker.next());
      assertCellEquals(K2, VALUE, 0, 1L << 40, seeker.getCell());
      assertTrue(seeker.next());
      assertCellEquals(K3, VALUE, TAGS.length, 0, seeker.getCell());
      assertFalse(seeker.next());
      // Verify seeking to individual cells and past the end of the block.
      seeker.rewind();
      assertEquals(0, seeker.seekToKeyInBlock(new KeyValue.KeyOnlyKeyValue(K2), false));
      assertCellEquals(K2, VALUE, 0, 1L << 40, seeker.getCell());
      assertEquals(0, seeker.seekToKeyInBlock(new KeyValue.KeyOnlyKeyValue(K3), false));
      assertCellEquals(K3, VALUE, TAGS.length, 0, seeker.getCell());
      seeker.rewind();
      assertEquals(1, seeker.seekToKeyInBlock(LAST_ROW, false));
      assertCellEquals(K3, VALUE, TAGS.length, 0, seeker.getCell());
    }
  }

  @Test
  public void testTagsLengthIsUnsigned() throws IOException {
    // Tags lengths above Short.MAX_VALUE must be decoded as unsigned 16-bit values.
    byte[] tags = new byte[40000];
    Bytes.putShort(tags, 0, (short) (tags.length - Bytes.SIZEOF_SHORT));
    tags[Bytes.SIZEOF_SHORT] = 1;
    Data data = new Data();
    data.kv(K1, VALUE).tags(tags);
    data.kv(K2, VALUE).tags(TAGS);
    byte[] block = block(data, 0);
    for (BufferKind kind : BufferKind.values()) {
      RowIndexSeekerV1 seeker = newSeeker(true, false);
      assertTimeoutPreemptively(TIMEOUT, () -> {
        seeker.setCurrentBuffer(wrap(block, kind));
        assertEquals(0,
          seeker.compareKey(CellComparatorImpl.COMPARATOR, new KeyValue.KeyOnlyKeyValue(K1)),
          kind.toString());
        if (kind == BufferKind.DIRECT) {
          ExtendedCell cell = seeker.getCell();
          assertEquals(tags.length, cell.getTagsLength());
          assertEquals(tags.length - org.apache.hadoop.hbase.Tag.INFRASTRUCTURE_SIZE,
            PrivateCellUtil.tagsIterator(cell).next().getValueLength());
        }
        assertTrue(seeker.next(), kind.toString());
        assertCellEquals(K2, VALUE, TAGS.length, 0, seeker.getCell());
        assertFalse(seeker.next(), kind.toString());
      });
    }
  }

  @Test
  public void testRowCountOverflowingOffsetsSize() throws IOException {
    int rowCount = (1 << 30) + 1;
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), rowCount, new int[] { 0 }, data.size()), LOAD,
      "row count " + rowCount);
  }

  @Test
  public void testRowCountLargerThanBlock() throws IOException {
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), 1000, new int[] { 0 }, data.size()), LOAD,
      "row count 1000");
  }

  @Test
  public void testNegativeRowCount() throws IOException {
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), -1, new int[] { 0 }, data.size()), LOAD,
      "row count -1");
  }

  @Test
  public void testNoRowsWithCellData() throws IOException {
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), 0, new int[0], data.size()), LOAD,
      "row count 0");
  }

  @Test
  public void testDataSizeLargerThanBlock() throws IOException {
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), 1, new int[] { 0 }, 1000), LOAD,
      "data size 1000");
  }

  @Test
  public void testNegativeDataSize() throws IOException {
    Data data = new Data().kv(K1, VALUE);
    assertCorrupt(false, false, block(data.toArray(), 1, new int[] { 0 }, -4), LOAD,
      "data size -4");
  }

  @Test
  public void testBlockTooSmallForRowIndex() {
    assertCorrupt(false, false, new byte[3], LOAD, "too small");
  }

  @Test
  public void testEmptyCellData() throws IOException {
    assertCorrupt(false, false, block(new byte[0], 0, new int[0], 0), LOAD, "too few for a cell");
  }

  @Test
  public void testNegativeKeyLength() throws IOException {
    // Negative key length (-8) would rewind the buffer to the cell header and loop forever.
    Data data = new Data().kv(K1, VALUE);
    data.kv(-Bytes.SIZEOF_LONG, 0, new byte[0], new byte[0]);
    assertCorrupt(false, false, block(data, 0), NEXT_ALL, "key length -8");
    assertCorrupt(false, false, block(data, 0), SEEK_LAST_ROW, "key length -8");
  }

  @Test
  public void testNegativeValueLength() throws IOException {
    // Negative value length would rewind the buffer to the cell start and loop forever.
    Data data = new Data().kv(K1, VALUE);
    int valueLength = -(Bytes.SIZEOF_LONG + K2.length);
    data.kv(K2.length, valueLength, K2, new byte[0]);
    assertCorrupt(false, false, block(data, 0), NEXT_ALL, "value length " + valueLength);
    assertCorrupt(false, false, block(data, 0), SEEK_LAST_ROW, "value length " + valueLength);
  }

  @Test
  public void testTagsLengthAsNegativeShort() throws IOException {
    // Signed interpretation of this tags length would rewind the buffer to the cell start.
    Data data = new Data().kv(K1, VALUE).tags(TAGS);
    int signedTagsLength = -(Bytes.SIZEOF_LONG + K2.length + VALUE.length + Bytes.SIZEOF_SHORT);
    data.kv(K2, VALUE).tags(signedTagsLength, new byte[0]);
    int tagsLength = signedTagsLength & 0xffff;
    assertCorrupt(true, false, block(data, 0), NEXT_ALL, "tags length " + tagsLength);
    assertCorrupt(true, false, block(data, 0), SEEK_LAST_ROW, "tags length " + tagsLength);
  }

  @Test
  public void testTagsLongerThanBlock() throws IOException {
    Data data = new Data().kv(K1, VALUE).tags(1000, TAGS);
    assertCorrupt(true, false, block(data, 0), LOAD, "tags length 1000");
  }

  @Test
  public void testTagLongerThanTags() throws IOException {
    // Single tag declares 64 bytes within a 4-byte tags section.
    Data data = new Data().kv(K1, VALUE).tags(new byte[] { 0, 0x40, 1, 'x' });
    assertCorrupt(true, false, block(data, 0), LOAD, "tag length 64 at offset 0");
    // Overflowing second tag in a subsequent cell.
    data = new Data().kv(K1, VALUE).tags(TAGS);
    data.kv(K2, VALUE).tags(new byte[] { 0, 2, 1, 'x', 0, 3, 1, 'y' });
    assertCorrupt(true, false, block(data, 0), NEXT_ALL, "tag length 3 at offset 4");
  }

  @Test
  public void testTagWithoutType() throws IOException {
    Data data = new Data().kv(K1, VALUE).tags(new byte[] { 0, 0, 0, 1, 1 });
    assertCorrupt(true, false, block(data, 0), LOAD, "tag length 0 at offset 0");
  }

  @Test
  public void testTruncatedTagLength() throws IOException {
    // Complete tag followed by a single trailing byte (truncated next tag length).
    Data data = new Data().kv(K1, VALUE).tags(new byte[] { 0, 1, 1, 0 });
    assertCorrupt(true, false, block(data, 0), LOAD, "tag at offset 3 is truncated");
  }

  @Test
  public void testMissingTagsLength() throws IOException {
    Data data = new Data().kv(K1, VALUE).tags(TAGS).kv(K2, VALUE);
    assertCorrupt(true, false, block(data, 0), NEXT_ALL, "too few for a tags length");
  }

  @Test
  public void testKeyLengthTooSmall() throws IOException {
    Data data = new Data().kv(4, VALUE.length, Arrays.copyOf(K1, 4), VALUE);
    assertCorrupt(false, false, block(data, 0), LOAD, "key length 4");
  }

  @Test
  public void testValueLongerThanBlock() throws IOException {
    Data data = new Data().kv(K1.length, 1000, K1, VALUE);
    assertCorrupt(false, false, block(data, 0), LOAD, "value length 1000");
  }

  @Test
  public void testKeyLongerThanBlock() throws IOException {
    Data data = new Data().kv(1000, VALUE.length, K1, VALUE);
    assertCorrupt(false, false, block(data, 0), LOAD, "key length 1000");
  }

  @Test
  public void testRowLongerThanKey() throws IOException {
    byte[] key = K1.clone();
    Bytes.putShort(key, 0, (short) 30000);
    Data data = new Data().kv(K1, VALUE).kv(key, VALUE);
    assertCorrupt(false, false, block(data, 0), NEXT_ALL, "row length 30000");
    // First cell in the block.
    data = new Data().kv(key, VALUE);
    assertCorrupt(false, false, block(data, 0), LOAD, "row length 30000");
  }

  @Test
  public void testFamilyLongerThanKey() throws IOException {
    byte[] key = K1.clone();
    int rowLength = Bytes.toShort(key, 0);
    key[KeyValue.ROW_LENGTH_SIZE + rowLength] = 100;
    Data data = new Data().kv(key, VALUE);
    assertCorrupt(false, false, block(data, 0), LOAD, "family length 100");
  }

  @Test
  public void testTruncatedSequenceId() throws IOException {
    // Trailing varint header byte (-128) indicates 8 following bytes that are missing.
    Data data = new Data().kv(K1, VALUE).seqId(1).kv(K2, VALUE).bytes(new byte[] { -128 });
    assertCorrupt(false, true, block(data, 0), NEXT_ALL, "sequence id");
  }

  @Test
  public void testRowOffsetOutsideCellData() throws IOException {
    Data data = new Data().kv(K1, VALUE).kv(K3, VALUE);
    assertCorrupt(false, false, block(data, 0, 5000), SEEK_LAST_ROW, "offset 5000 of row 1");
    assertCorrupt(false, false, block(data, 0, -1), SEEK_LAST_ROW, "offset -1 of row 1");
  }

  @Test
  public void testRowOffsetToRowLongerThanKey() throws IOException {
    // Point row 1 into the first cell's value, where a forged header declares a 30000-byte row.
    byte[] fake = new byte[Bytes.SIZEOF_LONG + KeyValue.ROW_LENGTH_SIZE];
    Bytes.putInt(fake, 0, KeyValue.KEY_INFRASTRUCTURE_SIZE);
    Bytes.putInt(fake, Bytes.SIZEOF_INT, 0);
    Bytes.putShort(fake, Bytes.SIZEOF_LONG, (short) 30000);
    Data data = new Data().kv(K1, fake).kv(K3, VALUE);
    int fakeOffset = Bytes.SIZEOF_LONG + K1.length;
    assertCorrupt(false, false, block(data, 0, fakeOffset), SEEK_LAST_ROW, "row length 30000");
  }
}
