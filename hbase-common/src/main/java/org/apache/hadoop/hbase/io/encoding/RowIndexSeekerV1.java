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

import java.nio.ByteBuffer;
import org.apache.hadoop.hbase.ByteBufferKeyOnlyKeyValue;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.SizeCachedByteBufferKeyValue;
import org.apache.hadoop.hbase.SizeCachedKeyValue;
import org.apache.hadoop.hbase.SizeCachedNoTagsByteBufferKeyValue;
import org.apache.hadoop.hbase.SizeCachedNoTagsKeyValue;
import org.apache.hadoop.hbase.Tag;
import org.apache.hadoop.hbase.io.encoding.AbstractDataBlockEncoder.AbstractEncodedSeeker;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.util.ByteBufferUtils;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.ObjectIntPair;
import org.apache.hadoop.io.WritableUtils;
import org.apache.yetus.audience.InterfaceAudience;

@InterfaceAudience.Private
public class RowIndexSeekerV1 extends AbstractEncodedSeeker {

  // A temp pair object which will be reused by ByteBuff#asSubByteBuffer calls. This avoids too
  // many object creations.
  protected final ObjectIntPair<ByteBuffer> tmpPair = new ObjectIntPair<>();

  private ByteBuff currentBuffer;
  private SeekerState current = new SeekerState(); // always valid
  private SeekerState previous = new SeekerState(); // may not be valid

  private int rowNumber;
  private ByteBuff rowOffsets = null;
  private final CellComparator cellComparator;

  public RowIndexSeekerV1(HFileBlockDecodingContext decodingCtx) {
    super(decodingCtx);
    this.cellComparator = decodingCtx.getHFileContext().getCellComparator();
  }

  @Override
  public void setCurrentBuffer(ByteBuff buffer) {
    // Block layout: [cell data][row count][row offsets][cell data size].
    // Clear prior block state first and validate all trailer fields before slicing.
    currentBuffer = null;
    rowOffsets = null;
    rowNumber = 0;
    int blockSize = buffer.remaining();
    if (blockSize < 2 * Bytes.SIZEOF_INT) {
      throw corrupt("block of " + blockSize + " bytes is too small to hold its row index");
    }
    int onDiskSize = buffer.getInt(buffer.limit() - Bytes.SIZEOF_INT);
    if (onDiskSize < 0 || onDiskSize > blockSize - 2 * Bytes.SIZEOF_INT) {
      throw corrupt(
        "data size " + onDiskSize + " does not fit in a block of " + blockSize + " bytes");
    }
    int rowCount = buffer.getInt(buffer.position() + onDiskSize);
    int rowOffsetsSpace = blockSize - onDiskSize - 2 * Bytes.SIZEOF_INT;
    if (rowCount < 0 || (long) rowCount * Bytes.SIZEOF_INT > rowOffsetsSpace) {
      throw corrupt("row count " + rowCount + " does not fit in the " + rowOffsetsSpace
        + " bytes left for row offsets");
    }
    if (rowCount == 0 && onDiskSize > 0) {
      throw corrupt("row count 0 with " + onDiskSize + " bytes of cell data");
    }

    // Data part
    ByteBuff dup = buffer.duplicate();
    dup.position(buffer.position());
    dup.limit(buffer.position() + onDiskSize);
    currentBuffer = dup.slice();
    current.currentBuffer = currentBuffer;
    buffer.skip(onDiskSize);

    // Row offset
    rowNumber = buffer.getInt();
    int totalRowOffsetsLength = Bytes.SIZEOF_INT * rowNumber;
    ByteBuff rowDup = buffer.duplicate();
    rowDup.position(buffer.position());
    rowDup.limit(buffer.position() + totalRowOffsetsLength);
    rowOffsets = rowDup.slice();

    decodeFirst();
  }

  @Override
  @SuppressWarnings("ByteBufferBackingArray")
  public ExtendedCell getKey() {
    if (current.keyBuffer.hasArray()) {
      return new KeyValue.KeyOnlyKeyValue(current.keyBuffer.array(),
        current.keyBuffer.arrayOffset() + current.keyOffset, current.keyLength);
    } else {
      final byte[] key = new byte[current.keyLength];
      ByteBufferUtils.copyFromBufferToArray(key, current.keyBuffer, current.keyOffset, 0,
        current.keyLength);
      return new KeyValue.KeyOnlyKeyValue(key, 0, current.keyLength);
    }
  }

  @Override
  public ByteBuffer getValueShallowCopy() {
    currentBuffer.asSubByteBuffer(current.valueOffset, current.valueLength, tmpPair);
    ByteBuffer dup = tmpPair.getFirst().duplicate();
    dup.position(tmpPair.getSecond());
    dup.limit(tmpPair.getSecond() + current.valueLength);
    return dup.slice();
  }

  @Override
  public ExtendedCell getCell() {
    return current.toCell();
  }

  @Override
  public void rewind() {
    currentBuffer.rewind();
    decodeFirst();
  }

  @Override
  public boolean next() {
    if (!currentBuffer.hasRemaining()) {
      return false;
    }
    decodeNext();
    previous.invalidate();
    return true;
  }

  private int binarySearch(Cell seekCell, boolean seekBefore) {
    int low = 0;
    int high = rowNumber - 1;
    int mid = low + ((high - low) >> 1);
    int comp = 0;
    while (low <= high) {
      mid = low + ((high - low) >> 1);
      comp = this.cellComparator.compareRows(getRow(mid), seekCell);
      if (comp < 0) {
        low = mid + 1;
      } else if (comp > 0) {
        high = mid - 1;
      } else {
        // key found
        if (seekBefore) {
          return mid - 1;
        } else {
          return mid;
        }
      }
    }
    // key not found.
    if (comp > 0) {
      return mid - 1;
    } else {
      return mid;
    }
  }

  private ByteBuffer getRow(int index) {
    int offset = rowOffsets.getIntAfterPosition(index * Bytes.SIZEOF_INT);
    checkRowOffset(index, offset);
    ByteBuff block = currentBuffer.duplicate();
    block.position(offset + Bytes.SIZEOF_LONG);
    short rowLen = block.getShort();
    block.asSubByteBuffer(block.position(), rowLen, tmpPair);
    ByteBuffer row = tmpPair.getFirst();
    row.position(tmpPair.getSecond()).limit(tmpPair.getSecond() + rowLen);
    return row;
  }

  @Override
  public int seekToKeyInBlock(ExtendedCell seekCell, boolean seekBefore) {
    previous.invalidate();
    int index = binarySearch(seekCell, seekBefore);
    if (index < 0) {
      return HConstants.INDEX_KEY_MAGIC; // using optimized index key
    } else {
      int offset = rowOffsets.getIntAfterPosition(index * Bytes.SIZEOF_INT);
      if (offset != 0) {
        decodeAtPosition(offset);
      }
    }
    do {
      int comp =
        PrivateCellUtil.compareKeyIgnoresMvcc(this.cellComparator, seekCell, current.currentKey);
      if (comp == 0) { // exact match
        if (seekBefore) {
          if (!previous.isValid()) {
            // The caller (seekBefore) has to ensure that we are not at the
            // first key in the block.
            throw new IllegalStateException(
              "Cannot seekBefore if " + "positioned at the first key in the block: key="
                + Bytes.toStringBinary(seekCell.getRowArray()));
          }
          moveToPrevious();
          return 1;
        }
        return 0;
      }

      if (comp < 0) { // already too large, check previous
        if (previous.isValid()) {
          moveToPrevious();
        } else {
          return HConstants.INDEX_KEY_MAGIC; // using optimized index key
        }
        return 1;
      }

      // move to next, if more data is available
      if (currentBuffer.hasRemaining()) {
        previous.copyFromNext(current);
        decodeNext();
      } else {
        break;
      }
    } while (true);

    // we hit the end of the block, not an exact match
    return 1;
  }

  private void moveToPrevious() {
    if (!previous.isValid()) {
      throw new IllegalStateException("Can move back only once and not in first key in the block.");
    }

    SeekerState tmp = previous;
    previous = current;
    current = tmp;

    // move after last key value
    currentBuffer.position(current.nextKvOffset);
    previous.invalidate();
  }

  @Override
  public int compareKey(CellComparator comparator, ExtendedCell key) {
    return PrivateCellUtil.compareKeyIgnoresMvcc(comparator, key, current.currentKey);
  }

  protected void decodeFirst() {
    decodeNext();
    previous.invalidate();
  }

  protected void decodeAtPosition(int position) {
    if (position < 0 || position >= currentBuffer.limit()) {
      throw corrupt("cell offset " + position + " is outside the " + currentBuffer.limit()
        + " bytes of cell data");
    }
    currentBuffer.position(position);
    decodeNext();
    previous.invalidate();
  }

  protected void decodeNext() {
    current.currentBuffer = currentBuffer;
    current.startOffset = currentBuffer.position();
    int remaining = currentBuffer.remaining();
    if (remaining < Bytes.SIZEOF_LONG) {
      throw corrupt(remaining + " bytes left in the block, too few for a cell");
    }
    long ll = currentBuffer.getLongAfterPosition(0);
    // Read top half as an int of key length and bottom int as value length
    current.keyLength = (int) (ll >> Integer.SIZE);
    current.valueLength = (int) (Bytes.MASK_FOR_LOWER_INT_IN_LONG ^ ll);
    checkCell(remaining);
    currentBuffer.skip(Bytes.SIZEOF_LONG);
    // key part
    currentBuffer.asSubByteBuffer(currentBuffer.position(), current.keyLength, tmpPair);
    current.keyBuffer = tmpPair.getFirst();
    current.keyOffset = tmpPair.getSecond();
    currentBuffer.skip(current.keyLength);
    // value part
    current.valueOffset = currentBuffer.position();
    currentBuffer.skip(current.valueLength);
    if (includesTags()) {
      decodeTags();
    }
    if (includesMvcc()) {
      checkMemstoreTS();
      current.memstoreTS = ByteBufferUtils.readVLong(currentBuffer);
    } else {
      current.memstoreTS = 0;
    }
    current.nextKvOffset = currentBuffer.position();
    current.currentKey.setKey(current.keyBuffer, current.keyOffset, current.keyLength);
  }

  protected void decodeTags() {
    int remaining = currentBuffer.remaining();
    if (remaining < Bytes.SIZEOF_SHORT) {
      throw corrupt(remaining + " bytes left in the block, too few for a tags length");
    }
    // Tags length is an unsigned short.
    current.tagsLength = currentBuffer.getShortAfterPosition(0) & 0xffff;
    if (current.tagsLength > remaining - Bytes.SIZEOF_SHORT) {
      throw corrupt("tags length " + current.tagsLength + " with "
        + (remaining - Bytes.SIZEOF_SHORT) + " bytes left in the block");
    }
    checkTagsStructure(currentBuffer.position() + Bytes.SIZEOF_SHORT, current.tagsLength);
    currentBuffer.skip(Bytes.SIZEOF_SHORT);
    currentBuffer.skip(current.tagsLength);
  }

  /**
   * Validates that all serialized tags within [{@code tagsOffset}, {@code tagsOffset + tagsLength})
   * have complete headers, include at least a type byte, and stay within the tags slice.
   */
  private void checkTagsStructure(int tagsOffset, int tagsLength) {
    int pos = tagsOffset;
    int end = tagsOffset + tagsLength;
    while (pos < end) {
      if (end - pos < Tag.TAG_LENGTH_SIZE) {
        throw corrupt(
          "tag at offset " + (pos - tagsOffset) + " is truncated in tags length " + tagsLength);
      }
      int tagLength = currentBuffer.getShort(pos) & 0xffff;
      pos += Tag.TAG_LENGTH_SIZE;
      if (tagLength < Tag.TYPE_LENGTH_SIZE || tagLength > end - pos) {
        throw corrupt(
          "tag length " + tagLength + " at offset " + (pos - Tag.TAG_LENGTH_SIZE - tagsOffset)
            + " does not fit in tags length " + tagsLength);
      }
      pos += tagLength;
    }
  }

  /**
   * Validates the current cell's key and value lengths against the remaining block bytes, and
   * verifies that the embedded row and family lengths fit within the key.
   */
  private void checkCell(int remaining) {
    int keyLength = current.keyLength;
    int valueLength = current.valueLength;
    if (
      keyLength < KeyValue.KEY_INFRASTRUCTURE_SIZE || valueLength < 0
        || (long) Bytes.SIZEOF_LONG + keyLength + valueLength > remaining
    ) {
      throw corrupt("key length " + keyLength + ", value length " + valueLength + " with "
        + remaining + " bytes left in the block");
    }
    int keyOffset = currentBuffer.position() + Bytes.SIZEOF_LONG;
    int maxFamilyEnd = keyLength - KeyValue.TIMESTAMP_TYPE_SIZE;
    int rowLength = currentBuffer.getShort(keyOffset);
    int familyLengthOffset = KeyValue.ROW_LENGTH_SIZE + rowLength;
    if (rowLength < 0 || familyLengthOffset + KeyValue.FAMILY_LENGTH_SIZE > maxFamilyEnd) {
      throw corrupt("row length " + rowLength + " does not fit in key length " + keyLength);
    }
    int familyLength = currentBuffer.get(keyOffset + familyLengthOffset);
    if (
      familyLength < 0
        || familyLengthOffset + KeyValue.FAMILY_LENGTH_SIZE + familyLength > maxFamilyEnd
    ) {
      throw corrupt("family length " + familyLength + " after row length " + rowLength
        + " does not fit in key length " + keyLength);
    }
  }

  /** Validates that the cell's varint-encoded sequence id fits in the remaining block bytes. */
  private void checkMemstoreTS() {
    int remaining = currentBuffer.remaining();
    if (
      remaining < 1
        || WritableUtils.decodeVIntSize(currentBuffer.get(currentBuffer.position())) > remaining
    ) {
      throw corrupt("sequence id does not fit in the " + remaining + " bytes left in the block");
    }
  }

  /**
   * Validates a row index offset and the referenced cell's key and row lengths against the cell
   * data bounds.
   */
  private void checkRowOffset(int index, int offset) {
    int dataSize = currentBuffer.limit();
    if (offset < 0 || offset > dataSize - Bytes.SIZEOF_LONG - KeyValue.ROW_LENGTH_SIZE) {
      throw corrupt("offset " + offset + " of row " + index + " is outside the " + dataSize
        + " bytes of cell data");
    }
    int keyLength = currentBuffer.getInt(offset);
    int rowLength = currentBuffer.getShort(offset + Bytes.SIZEOF_LONG);
    if (
      keyLength < KeyValue.KEY_INFRASTRUCTURE_SIZE
        || keyLength > dataSize - offset - Bytes.SIZEOF_LONG || rowLength < 0
        || rowLength > keyLength - KeyValue.KEY_INFRASTRUCTURE_SIZE
    ) {
      throw corrupt("row length " + rowLength + " and key length " + keyLength + " of row " + index
        + " at offset " + offset + " do not fit in the " + dataSize + " bytes of cell data");
    }
  }

  /**
   * Invalidates seeker cell state and returns an {@link IllegalStateException} describing the
   * block corruption, preventing reuse of rejected state without a rewind.
   */
  private IllegalStateException corrupt(String detail) {
    IllegalStateException e = new IllegalStateException("Corrupt ROW_INDEX_V1 data block: " + detail
      + (currentBuffer != null ? ", at block position " + currentBuffer.position() : ""));
    current.invalidate();
    current.keyBuffer = null;
    current.keyLength = 0;
    current.valueLength = 0;
    current.tagsLength = 0;
    previous.invalidate();
    return e;
  }

  private class SeekerState {
    /**
     * The size of a (key length, value length) tuple that prefixes each entry in a data block.
     */
    public final static int KEY_VALUE_LEN_SIZE = 2 * Bytes.SIZEOF_INT;

    // RowIndexSeekerV1 reads one cell at a time from a ByteBuff and uses SeekerState's fields to
    // record the structure of the cell within the ByteBuff.

    // The source of bytes that our cell is backed by
    protected ByteBuff currentBuffer;
    // Row structure starts at startOffset
    protected int startOffset = -1;
    // Key starts at keyOffset
    protected int keyOffset = -1;
    // Key ends at keyOffset + keyLength
    protected int keyLength;
    // Value starts at valueOffset
    protected int valueOffset = -1;
    // Value ends at valueOffset + valueLength
    protected int valueLength;
    // Tags start after values and end after tagsLength
    protected int tagsLength = 0;

    // A ByteBuffer version of currentBuffer that we use to access the key. position and limit
    // are not adjusted so you must use keyOffset and keyLength to know where in this ByteBuffer to
    // read.
    protected ByteBuffer keyBuffer = null;
    // seqId of the cell being read
    protected long memstoreTS;
    // Start of the next row structure in currentBuffer
    protected int nextKvOffset;
    // Buffer backed keyonlyKV, cheaply reset and re-used as necessary to avoid allocations.
    // Fed to a comparator in RowIndexSeekerV1#binarySearch().
    private final ByteBufferKeyOnlyKeyValue currentKey = new ByteBufferKeyOnlyKeyValue();

    protected boolean isValid() {
      return valueOffset != -1;
    }

    protected void invalidate() {
      valueOffset = -1;
      currentKey.clear();
      currentBuffer = null;
    }

    /**
     * Copy the state from the next one into this instance (the previous state placeholder). Used to
     * save the previous state when we are advancing the seeker to the next key/value.
     */
    protected void copyFromNext(SeekerState nextState) {
      keyBuffer = nextState.keyBuffer;
      currentKey.setKey(nextState.keyBuffer,
        nextState.currentKey.getRowPosition() - Bytes.SIZEOF_SHORT, nextState.keyLength);

      startOffset = nextState.startOffset;
      keyOffset = nextState.keyOffset;
      valueOffset = nextState.valueOffset;
      keyLength = nextState.keyLength;
      valueLength = nextState.valueLength;
      nextKvOffset = nextState.nextKvOffset;
      memstoreTS = nextState.memstoreTS;
      currentBuffer = nextState.currentBuffer;
      tagsLength = nextState.tagsLength;
    }

    @Override
    public String toString() {
      return CellUtil.getCellKeyAsString(toCell());
    }

    protected int getCellBufSize() {
      int kvBufSize = KEY_VALUE_LEN_SIZE + keyLength + valueLength;
      if (includesTags() && tagsLength > 0) {
        kvBufSize += Bytes.SIZEOF_SHORT + tagsLength;
      }
      return kvBufSize;
    }

    public ExtendedCell toCell() {
      ExtendedCell ret;
      int cellBufSize = getCellBufSize();
      long seqId = 0L;
      if (includesMvcc()) {
        seqId = memstoreTS;
      }
      if (currentBuffer.hasArray()) {
        // TODO : reduce the varieties of KV here. Check if based on a boolean
        // we can handle the 'no tags' case.
        if (tagsLength > 0) {
          // TODO : getRow len here.
          ret = new SizeCachedKeyValue(currentBuffer.array(),
            currentBuffer.arrayOffset() + startOffset, cellBufSize, seqId, keyLength);
        } else {
          ret = new SizeCachedNoTagsKeyValue(currentBuffer.array(),
            currentBuffer.arrayOffset() + startOffset, cellBufSize, seqId, keyLength);
        }
      } else {
        currentBuffer.asSubByteBuffer(startOffset, cellBufSize, tmpPair);
        ByteBuffer buf = tmpPair.getFirst();
        if (buf.isDirect()) {
          // TODO : getRow len here.
          ret = tagsLength > 0
            ? new SizeCachedByteBufferKeyValue(buf, tmpPair.getSecond(), cellBufSize, seqId,
              keyLength)
            : new SizeCachedNoTagsByteBufferKeyValue(buf, tmpPair.getSecond(), cellBufSize, seqId,
              keyLength);
        } else {
          if (tagsLength > 0) {
            ret = new SizeCachedKeyValue(buf.array(), buf.arrayOffset() + tmpPair.getSecond(),
              cellBufSize, seqId, keyLength);
          } else {
            ret = new SizeCachedNoTagsKeyValue(buf.array(), buf.arrayOffset() + tmpPair.getSecond(),
              cellBufSize, seqId, keyLength);
          }
        }
      }
      return ret;
    }
  }
}
