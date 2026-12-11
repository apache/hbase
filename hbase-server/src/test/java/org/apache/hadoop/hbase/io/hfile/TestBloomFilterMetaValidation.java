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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.nio.SingleByteBuff;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.BloomFilterUtil;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Hash;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that malformed Bloom filter metadata fails fast with {@link CorruptHFileException} and
 * that empty Bloom chunks fall back to matching all keys.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestBloomFilterMetaValidation {

  /** Encodes a synthetic compound Bloom filter metadata stream for validation tests. */
  private static DataInputStream bloomMeta(int hashCount, int numChunks) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    dos.writeLong(0L); // total byte size
    dos.writeInt(hashCount);
    dos.writeInt(Hash.MURMUR_HASH);
    dos.writeLong(0L); // key count
    dos.writeLong(0L); // max keys
    dos.writeInt(numChunks);
    Bytes.writeByteArray(dos, null); // no comparator
    return new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
  }

  @Test
  public void testValidHashCountsAccepted() throws IOException {
    for (int hashCount : new int[] { 0, 1, 7, CompoundBloomFilter.MAX_HASH_COUNT }) {
      CompoundBloomFilter bloom = new CompoundBloomFilter(bloomMeta(hashCount, 0), null, null);
      assertEquals(0, bloom.numChunks);
    }
  }

  @Test
  public void testInvalidHashCountRejected() {
    for (int hashCount : new int[] { -1, Integer.MIN_VALUE, CompoundBloomFilter.MAX_HASH_COUNT + 1,
      Integer.MAX_VALUE }) {
      CorruptHFileException e = assertThrows(CorruptHFileException.class,
        () -> new CompoundBloomFilter(bloomMeta(hashCount, 0), null, null));
      assertTrue(e.getMessage().contains("hash count " + hashCount), e.getMessage());
    }
  }

  @Test
  public void testNegativeChunkCountRejected() {
    for (int numChunks : new int[] { -1, Integer.MIN_VALUE }) {
      CorruptHFileException e = assertThrows(CorruptHFileException.class,
        () -> new CompoundBloomFilter(bloomMeta(7, numChunks), null, null));
      assertTrue(e.getMessage().contains("chunk count " + numChunks), e.getMessage());
    }
  }

  @Test
  public void testEmptyChunkDoesNotExcludeKeys() {
    byte[] row = Bytes.toBytes("row");
    ByteBuff empty = new SingleByteBuff(ByteBuffer.allocate(0));
    Hash hash = Hash.getInstance(Hash.MURMUR_HASH);
    assertTrue(BloomFilterUtil.contains(row, 0, row.length, empty, 0, 0, hash, 3));
    KeyValue cell =
      new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), 1L, Bytes.toBytes("v"));
    assertTrue(BloomFilterUtil.contains(cell, empty, 0, 0, hash, 3, BloomType.ROW));
    assertTrue(BloomFilterUtil.contains(cell, empty, 0, 0, hash, 3, BloomType.ROWCOL));
  }
}
