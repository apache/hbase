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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.io.ByteBuffAllocator;
import org.apache.hadoop.hbase.io.FSDataInputStreamWrapper;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.io.crypto.Cipher;
import org.apache.hadoop.hbase.io.crypto.Encryption;
import org.apache.hadoop.hbase.io.crypto.MockAesKeyProvider;
import org.apache.hadoop.hbase.io.encoding.HFileBlockDecodingContext;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Tests that {@link HFileBlock#unpack} rejects compressed or encrypted blocks whose decoded size
 * does not match the header's declared uncompressed size, guarding against stale bytes in reused
 * pooled buffers.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileBlockUnpackedSize {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();

  private static final int NUM_INTS = 4096;

  private static final int SHORTFALL = 64;

  private Configuration conf;
  private FileSystem fs;
  private ByteBuffAllocator allocator;

  @BeforeEach
  public void setUp() throws IOException {
    conf = HBaseConfiguration.create(TEST_UTIL.getConfiguration());
    conf.setInt(ByteBuffAllocator.MIN_ALLOCATE_SIZE_KEY, 0);
    // Use the raw local filesystem to avoid local CRC sidecar failures when mutating blocks.
    fs = FileSystem.getLocal(conf).getRawFileSystem();
    allocator = ByteBuffAllocator.create(conf, true);
    dirtyPooledBuffers();
  }

  @AfterEach
  public void tearDown() {
    allocator.clean();
  }

  /**
   * Verifies that unpacking fails when decompression writes fewer bytes than declared in the block
   * header.
   */
  @Test
  public void testShortDecompressionIsRefused(TestInfo testInfo) throws IOException {
    HFileContext meta = new HFileContextBuilder().withCompression(Compression.Algorithm.GZ)
      .withBytesPerCheckSum(HFile.DEFAULT_BYTES_PER_CHECKSUM).build();
    Path path = writeBlock(testInfo, meta);
    try (FSDataInputStream is = fs.open(path)) {
      HFileBlock.FSReaderImpl hbr = newReader(is, path, meta);
      HFileBlock block = hbr.readBlockData(0, -1, false, false, false);
      try {
        // Normal decoding unpacks the full block.
        HFileBlock unpacked = block.unpack(meta, hbr);
        assertEquals(NUM_INTS * Bytes.SIZEOF_INT, unpacked.getUncompressedSizeWithoutHeader());
        assertContents(unpacked);
        unpacked.release();

        // Truncated decoding leaves trailing bytes unwritten and must be rejected.
        HFileBlock.FSReader shortReader = mock(HFileBlock.FSReader.class);
        when(shortReader.getDefaultBlockDecodingContext())
          .thenReturn(new ShortDecodingContext(hbr.getDefaultBlockDecodingContext()));
        IOException e = assertThrows(IOException.class, () -> block.unpack(meta, shortReader));
        assertUnpackedSizeMismatch(e, NUM_INTS * Bytes.SIZEOF_INT - SHORTFALL,
          NUM_INTS * Bytes.SIZEOF_INT);
      } finally {
        block.release();
      }
    }
    assertEquals(allocator.getUsedBufferCount(), allocator.getFreeBufferCount());
  }

  /**
   * Verifies that unpacking rejects an encrypted block whose header overstates its plaintext size.
   */
  @Test
  public void testEncryptedBlockLargerThanContentsIsRefused(TestInfo testInfo) throws IOException {
    Encryption.Context cryptoContext = newCryptoContext();
    HFileContext meta = new HFileContextBuilder().withEncryptionContext(cryptoContext)
      .withBytesPerCheckSum(HFile.DEFAULT_BYTES_PER_CHECKSUM).build();
    Path path = writeBlock(testInfo, meta);

    // Unmodified block unpacks cleanly.
    try (FSDataInputStream is = fs.open(path)) {
      HFileBlock.FSReaderImpl hbr = newReader(is, path, meta);
      HFileBlock block = hbr.readBlockData(0, -1, false, false, false);
      HFileBlock unpacked = block.unpack(meta, hbr);
      assertContents(unpacked);
      unpacked.release();
      block.release();
    }

    // Inflate the declared uncompressed size in the on-disk header.
    int declared = NUM_INTS * Bytes.SIZEOF_INT + SHORTFALL;
    try (FileChannel channel = FileChannel.open(Paths.get(path.toUri().getPath()),
      StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      channel.write(ByteBuffer.wrap(Bytes.toBytes(declared)),
        HFileBlock.Header.UNCOMPRESSED_SIZE_WITHOUT_HEADER_INDEX);
    }

    try (FSDataInputStream is = fs.open(path)) {
      HFileBlock.FSReaderImpl hbr = newReader(is, path, meta);
      HFileBlock block = hbr.readBlockData(0, -1, false, false, false);
      try {
        assertEquals(declared, block.getUncompressedSizeWithoutHeader());
        IOException e = assertThrows(IOException.class, () -> block.unpack(meta, hbr));
        assertUnpackedSizeMismatch(e, NUM_INTS * Bytes.SIZEOF_INT, declared);
      } finally {
        block.release();
      }
    }
    assertEquals(allocator.getUsedBufferCount(), allocator.getFreeBufferCount());
  }

  private static void assertUnpackedSizeMismatch(IOException e, int produced, int declared) {
    assertThat(e.getMessage(),
      allOf(startsWith("Corrupt block at offset=0"), containsString("produced " + produced),
        containsString("uncompressedSizeWithoutHeader=" + declared)));
  }

  private static void assertContents(HFileBlock unpacked) {
    ByteBuff buf = unpacked.getBufferWithoutHeader();
    assertEquals(NUM_INTS * Bytes.SIZEOF_INT, buf.limit());
    for (int i = 0; i < NUM_INTS; i++) {
      assertEquals(i, buf.getInt(i * Bytes.SIZEOF_INT));
    }
  }

  /**
   * Seeds pooled buffers with non-zero bytes so unwritten tail regions contain stale data.
   */
  private void dirtyPooledBuffers() {
    ByteBuff[] buffs = new ByteBuff[4];
    byte[] junk = new byte[HConstants.DEFAULT_BLOCKSIZE];
    Arrays.fill(junk, (byte) 0x5a);
    for (int i = 0; i < buffs.length; i++) {
      buffs[i] = allocator.allocate(HConstants.DEFAULT_BLOCKSIZE);
      buffs[i].put(junk);
    }
    for (ByteBuff buff : buffs) {
      buff.release();
    }
  }

  private Path writeBlock(TestInfo testInfo, HFileContext meta) throws IOException {
    Path path = new Path(TEST_UTIL.getDataTestDir(), testInfo.getTestMethod().get().getName());
    try (FSDataOutputStream os = fs.create(path)) {
      HFileBlock.Writer hbw = new HFileBlock.Writer(conf, NoOpDataBlockEncoder.INSTANCE, meta);
      DataOutputStream dos = hbw.startWriting(BlockType.DATA);
      for (int i = 0; i < NUM_INTS; i++) {
        dos.writeInt(i);
      }
      hbw.writeHeaderAndData(os);
    }
    return path;
  }

  private HFileBlock.FSReaderImpl newReader(FSDataInputStream is, Path path, HFileContext meta)
    throws IOException {
    ReaderContext context = new ReaderContextBuilder()
      .withInputStreamWrapper(new FSDataInputStreamWrapper(is))
      .withFileSize(fs.getFileStatus(path).getLen()).withFilePath(path).withFileSystem(fs).build();
    HFileBlock.FSReaderImpl hbr = new HFileBlock.FSReaderImpl(context, meta, allocator, conf);
    hbr.setDataBlockEncoder(NoOpDataBlockEncoder.INSTANCE, conf);
    return hbr;
  }

  private Encryption.Context newCryptoContext() {
    Configuration cryptoConf = new Configuration(conf);
    cryptoConf.set(HConstants.CRYPTO_KEYPROVIDER_CONF_KEY, MockAesKeyProvider.class.getName());
    cryptoConf.set(HConstants.CRYPTO_MASTERKEY_NAME_CONF_KEY, "hbase");
    Encryption.Context cryptoContext = Encryption.newContext(cryptoConf);
    Cipher aes = Encryption.getCipher(cryptoConf, HConstants.CIPHER_AES);
    assertNotNull(aes);
    cryptoContext.setCipher(aes);
    byte[] key = new byte[aes.getKeyLength()];
    Bytes.secureRandom(key);
    cryptoContext.setKey(key);
    return cryptoContext;
  }

  /**
   * Decoding context wrapper that delegates decompression and intentionally withholds the last
   * {@link #SHORTFALL} bytes from the target buffer.
   */
  private static final class ShortDecodingContext implements HFileBlockDecodingContext {
    private final HFileBlockDecodingContext delegate;

    ShortDecodingContext(HFileBlockDecodingContext delegate) {
      this.delegate = delegate;
    }

    @Override
    public void prepareDecoding(int onDiskSizeWithoutHeader, int uncompressedSizeWithoutHeader,
      ByteBuff blockBufferWithoutHeader, ByteBuff onDiskBlock) throws IOException {
      ByteBuff full = ByteBuff.wrap(ByteBuffer.allocate(uncompressedSizeWithoutHeader));
      delegate.prepareDecoding(onDiskSizeWithoutHeader, uncompressedSizeWithoutHeader, full,
        onDiskBlock);
      int written = uncompressedSizeWithoutHeader - SHORTFALL;
      blockBufferWithoutHeader.put(0, full, 0, written);
      blockBufferWithoutHeader.position(written);
    }

    @Override
    public HFileContext getHFileContext() {
      return delegate.getHFileContext();
    }
  }
}
