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

import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ByteBufferKeyOnlyKeyValue;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.io.hfile.BlockType;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.util.ByteBufferUtils;
import org.apache.yetus.audience.InterfaceAudience;

@InterfaceAudience.Private
public abstract class AbstractDataBlockEncoder implements DataBlockEncoder {

  @Override
  public HFileBlockEncodingContext newDataBlockEncodingContext(Configuration conf,
    DataBlockEncoding encoding, byte[] header, HFileContext meta) {
    return new HFileBlockDefaultEncodingContext(conf, encoding, header, meta);
  }

  @Override
  public HFileBlockDecodingContext newDataBlockDecodingContext(Configuration conf,
    HFileContext meta) {
    return new HFileBlockDefaultDecodingContext(conf, meta);
  }

  protected void postEncoding(HFileBlockEncodingContext encodingCtx) throws IOException {
    if (encodingCtx.getDataBlockEncoding() != DataBlockEncoding.NONE) {
      encodingCtx.postEncoding(BlockType.ENCODED_DATA);
    } else {
      encodingCtx.postEncoding(BlockType.DATA);
    }
  }

  protected ExtendedCell createFirstKeyCell(ByteBuffer key, int keyLength) {
    if (key.hasArray()) {
      return new KeyValue.KeyOnlyKeyValue(key.array(), key.arrayOffset() + key.position(),
        keyLength);
    } else {
      return new ByteBufferKeyOnlyKeyValue(key, key.position(), keyLength);
    }
  }

  /**
   * Reads and validates the first key of an encoded block at {@code block}'s current position,
   * checking both block bounds and the embedded row and family lengths before wrapping it as a
   * cell.
   * @throws IllegalArgumentException if the key slice exceeds block bounds or has malformed row or
   *                                  family lengths
   */
  protected ExtendedCell readFirstKeyCell(ByteBuff block, int keyLength) {
    if (keyLength < KeyValue.KEY_INFRASTRUCTURE_SIZE || keyLength > block.remaining()) {
      throw corruptFirstKey(
        "length " + keyLength + " with " + block.remaining() + " bytes left in the block");
    }
    ByteBuffer key = block.asSubByteBuffer(keyLength).duplicate();
    int offset = key.position();
    short rowLength = ByteBufferUtils.toShort(key, offset);
    checkFirstKeyRowAndFamily(keyLength, rowLength, 0);
    byte familyLength = ByteBufferUtils.toByte(key, offset + KeyValue.ROW_LENGTH_SIZE + rowLength);
    checkFirstKeyRowAndFamily(keyLength, rowLength, familyLength);
    return createFirstKeyCell(key, keyLength);
  }

  /**
   * Validates that the row, family, and fixed key metadata fit within {@code keyLength}.
   */
  protected static void checkFirstKeyRowAndFamily(int keyLength, int rowLength, int familyLength) {
    if (
      rowLength < 0 || familyLength < 0
        || KeyValue.KEY_INFRASTRUCTURE_SIZE + rowLength + familyLength > keyLength
    ) {
      throw corruptFirstKey("row length " + rowLength + " and family length " + familyLength
        + " do not fit in key length " + keyLength);
    }
  }

  /** Validates that the first key of a block declares a zero common prefix length. */
  protected static void checkFirstKeyCommonPrefix(int commonLength) {
    if (commonLength != 0) {
      throw corruptFirstKey("common prefix length " + commonLength);
    }
  }

  protected static IllegalArgumentException corruptFirstKey(String detail) {
    return new IllegalArgumentException("Corrupt encoded data block: first key " + detail);
  }

  /**
   * Decorates EncodedSeeker with a {@link HFileBlockDecodingContext}
   */
  protected abstract static class AbstractEncodedSeeker implements EncodedSeeker {
    protected HFileBlockDecodingContext decodingCtx;

    public AbstractEncodedSeeker(HFileBlockDecodingContext decodingCtx) {
      this.decodingCtx = decodingCtx;
    }

    protected boolean includesMvcc() {
      return this.decodingCtx.getHFileContext().isIncludesMvcc();
    }

    protected boolean includesTags() {
      return this.decodingCtx.getHFileContext().isIncludesTags();
    }
  }
}
