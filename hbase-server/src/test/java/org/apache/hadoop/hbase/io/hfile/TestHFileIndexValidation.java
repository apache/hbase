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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.function.Consumer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.io.ByteBuffInputStream;
import org.apache.hadoop.hbase.io.hfile.HFileBlockIndex.BlockIndexReader;
import org.apache.hadoop.hbase.io.hfile.NoOpIndexBlockEncoder.NoOpEncodedSeeker;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.nio.SingleByteBuff;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.HStoreFile;
import org.apache.hadoop.hbase.regionserver.StoreFileInfo;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.io.WritableUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Tests validation of HFile block index metadata and file info keys, ensuring malformed entries
 * fail with {@link CorruptHFileException}.
 */
@Tag(IOTests.TAG)
@Tag(MediumTests.TAG)
public class TestHFileIndexValidation {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final Path ROOT_DIR = TEST_UTIL.getDataTestDir("TestHFileIndexValidation");
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");

  private static Configuration conf;
  private static CacheConfig cacheConf;
  private static FileSystem fs;

  @BeforeAll
  public static void setUp() throws IOException {
    conf = TEST_UTIL.getConfiguration();
    cacheConf = new CacheConfig(conf);
    fs = TEST_UTIL.getTestFileSystem();
  }

  private static KeyValue cell(String row) {
    return new KeyValue(Bytes.toBytes(row), FAMILY, QUALIFIER, 1L, Bytes.toBytes("value"));
  }

  private static byte[] key(String row) {
    return cell(row).getKey();
  }

  /** Returns a key whose encoded row length exceeds the total key length. */
  private static byte[] keyWithLongRow() {
    byte[] key = key("row");
    Bytes.putShort(key, 0, (short) 30000);
    return key;
  }

  // Non-root index blocks

  /**
   * Serializes a synthetic non-root index block from the given count, offset table, and keys.
   */
  private static ByteBuff nonRootBlock(int numEntries, int[] secondaryIndex, byte[]... keys)
    throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    dos.writeInt(numEntries);
    for (int offset : secondaryIndex) {
      dos.writeInt(offset);
    }
    for (byte[] key : keys) {
      dos.writeLong(1234L);
      dos.writeInt(100);
      dos.write(key);
    }
    return new SingleByteBuff(ByteBuffer.wrap(baos.toByteArray()));
  }

  private static int[] secondaryIndexFor(byte[]... keys) {
    int[] index = new int[keys.length + 1];
    for (int i = 0; i < keys.length; i++) {
      index[i + 1] = index[i] + keys[i].length + HFileBlockIndex.SECONDARY_INDEX_ENTRY_OVERHEAD;
    }
    return index;
  }

  private static void assertNonRootBlockRejected(ByteBuff block) {
    KeyValue.KeyOnlyKeyValue search = new KeyValue.KeyOnlyKeyValue(key("row"));
    assertThrows(CorruptHFileException.class, () -> BlockIndexReader
      .binarySearchNonRootIndex(search, block.duplicate(), CellComparatorImpl.COMPARATOR));
    assertThrows(CorruptHFileException.class, () -> BlockIndexReader
      .locateNonRootIndexEntry(block.duplicate(), search, CellComparatorImpl.COMPARATOR));
    assertThrows(CorruptHFileException.class,
      () -> BlockIndexReader.getNonRootIndexedKey(block.duplicate(), 0));
  }

  @Test
  public void testValidNonRootBlock() throws IOException {
    byte[] first = key("row1");
    byte[] second = key("row2");
    ByteBuff block = nonRootBlock(2, secondaryIndexFor(first, second), first, second);
    KeyValue.KeyOnlyKeyValue search = new KeyValue.KeyOnlyKeyValue(key("row2"));
    assertEquals(1, BlockIndexReader.binarySearchNonRootIndex(search, block.duplicate(),
      CellComparatorImpl.COMPARATOR));
    assertArrayEquals(first, BlockIndexReader.getNonRootIndexedKey(block.duplicate(), 0));
    assertArrayEquals(second, BlockIndexReader.getNonRootIndexedKey(block.duplicate(), 1));
  }

  @Test
  public void testNonRootEntryCountLargerThanBlock() throws IOException {
    byte[] key = key("row1");
    assertNonRootBlockRejected(nonRootBlock(1000, secondaryIndexFor(key), key));
  }

  @Test
  public void testNonRootNegativeEntryCount() throws IOException {
    byte[] key = key("row1");
    assertNonRootBlockRejected(nonRootBlock(-1, secondaryIndexFor(key), key));
  }

  @Test
  public void testNonRootNegativeKeyLength() throws IOException {
    byte[] key = key("row1");
    assertNonRootBlockRejected(nonRootBlock(1, new int[] { 0, 4 }, key));
  }

  @Test
  public void testNonRootNegativeKeyOffset() throws IOException {
    byte[] key = key("row1");
    int[] index = secondaryIndexFor(key);
    index[0] = -8;
    assertNonRootBlockRejected(nonRootBlock(1, index, key));
  }

  @Test
  public void testNonRootKeyBeyondBlock() throws IOException {
    byte[] key = key("row1");
    assertNonRootBlockRejected(nonRootBlock(1, new int[] { 0, 100000 }, key));
  }

  @Test
  public void testNonRootKeyRowLengthExceedsKey() throws IOException {
    byte[] key = keyWithLongRow();
    assertNonRootBlockRejected(nonRootBlock(1, secondaryIndexFor(key), key));
  }

  // Root index blocks

  private static DataInputStream rootIndex(byte[] key) throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    dos.writeLong(0L);
    dos.writeInt(100);
    Bytes.writeByteArray(dos, key);
    return new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
  }

  private static HFileBlock rootIndexBlock(byte[] key) throws IOException {
    HFileContext meta =
      new HFileContextBuilder().withBytesPerCheckSum(HFile.DEFAULT_BYTES_PER_CHECKSUM).build();
    HFileBlock.Writer hbw = new HFileBlock.Writer(conf, null, meta);
    try {
      DataOutputStream dos = hbw.startWriting(BlockType.ROOT_INDEX);
      dos.writeLong(0L);
      dos.writeInt(100);
      Bytes.writeByteArray(dos, key);
      dos.flush();
      hbw.ensureBlockReady();
      return hbw.getBlockForCaching(CacheConfig.DISABLED);
    } finally {
      hbw.release();
    }
  }

  @Test
  public void testRootIndexKeys() throws IOException {
    BlockIndexReader valid =
      new HFileBlockIndex.CellBasedKeyBlockIndexReader(CellComparatorImpl.COMPARATOR, 1);
    valid.readRootIndex(rootIndex(key("row1")), 1);
    assertEquals(1, valid.getRootBlockCount());

    BlockIndexReader invalid =
      new HFileBlockIndex.CellBasedKeyBlockIndexReader(CellComparatorImpl.COMPARATOR, 1);
    assertThrows(CorruptHFileException.class,
      () -> invalid.readRootIndex(rootIndex(keyWithLongRow()), 1));
    BlockIndexReader truncated =
      new HFileBlockIndex.CellBasedKeyBlockIndexReader(CellComparatorImpl.COMPARATOR, 1);
    assertThrows(CorruptHFileException.class,
      () -> truncated.readRootIndex(rootIndex(new byte[] { 0, 1, 2 }), 1));
  }

  @Test
  public void testRootIndexKeysInEncodedSeeker() throws IOException {
    HFileBlock validBlock = rootIndexBlock(key("row1"));
    try {
      HFileIndexBlockEncoder.EncodedSeeker seeker = NoOpIndexBlockEncoder.INSTANCE.createSeeker();
      seeker.initRootIndex(validBlock, 1, CellComparatorImpl.COMPARATOR, 1);
      assertEquals(1, seeker.getRootBlockCount());
    } finally {
      validBlock.release();
    }
    HFileBlock invalidBlock = rootIndexBlock(keyWithLongRow());
    try {
      HFileIndexBlockEncoder.EncodedSeeker seeker = NoOpIndexBlockEncoder.INSTANCE.createSeeker();
      assertThrows(CorruptHFileException.class,
        () -> seeker.initRootIndex(invalidBlock, 1, CellComparatorImpl.COMPARATOR, 1));
    } finally {
      invalidBlock.release();
    }
  }

  private static DataInputStream stream(byte[] bytes) {
    return new DataInputStream(new ByteBuffInputStream(new SingleByteBuff(ByteBuffer.wrap(bytes))));
  }

  @Test
  public void testRootIndexEntryCountLargerThanInput() throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(baos);
    out.writeLong(0);
    out.writeInt(100);
    Bytes.writeByteArray(out, Bytes.toBytes("key"));
    out.flush();
    HFileBlockIndex.ByteArrayKeyBlockIndexReader reader =
      new HFileBlockIndex.ByteArrayKeyBlockIndexReader(1);
    IOException e = assertThrows(CorruptHFileException.class,
      () -> reader.readRootIndex(stream(baos.toByteArray()), 1_000_000));
    assertTrue(e.getMessage().contains("Root index entry count 1000000"), e.getMessage());
    e = assertThrows(CorruptHFileException.class,
      () -> reader.readRootIndex(stream(baos.toByteArray()), Integer.MIN_VALUE));
    assertTrue(e.getMessage().contains("Invalid root index entry count " + Integer.MIN_VALUE),
      e.getMessage());
    // Valid entry count succeeds.
    reader.readRootIndex(stream(baos.toByteArray()), 1);
    assertEquals(1, reader.getRootBlockCount());
  }

  @Test
  public void testRootIndexKeyLengthLargerThanInput() throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(baos);
    out.writeLong(0);
    out.writeInt(100);
    WritableUtils.writeVInt(out, 1_000_000);
    out.write(new byte[16]);
    out.flush();
    HFileBlockIndex.ByteArrayKeyBlockIndexReader reader =
      new HFileBlockIndex.ByteArrayKeyBlockIndexReader(1);
    IOException e = assertThrows(CorruptHFileException.class,
      () -> reader.readRootIndex(stream(baos.toByteArray()), 1));
    assertTrue(e.getMessage().contains("Invalid root index key length 1000000"), e.getMessage());
  }

  // Whole files

  private static void appendCells(HFile.Writer writer) throws IOException {
    for (int i = 0; i < 200; i++) {
      writer.append(cell(String.format("row-%05d", i)));
    }
  }

  private static Path writeHFile(String name) throws IOException {
    Path path = new Path(ROOT_DIR, name);
    HFileContext context = new HFileContextBuilder().withBlockSize(1024).build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, CacheConfig.DISABLED).withPath(fs, path)
      .withFileContext(context).create()) {
      appendCells(writer);
    }
    return path;
  }

  /** Asserts that opening the file fails with a cause chain containing the expected message. */
  private static void assertOpenFails(Path path, String expectedMessage) {
    CorruptHFileException e = assertThrows(CorruptHFileException.class,
      () -> HFile.createReader(fs, path, cacheConf, true, conf).close());
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t).append('\n');
    }
    assertTrue(messages.toString().contains(expectedMessage), messages.toString());
  }

  private static Path rewriteTrailer(Path src, String name, Consumer<FixedFileTrailer> change)
    throws IOException {
    byte[] bytes;
    FixedFileTrailer trailer;
    try (FSDataInputStream in = fs.open(src)) {
      bytes = new byte[(int) fs.getFileStatus(src).getLen()];
      in.readFully(0, bytes);
      trailer = FixedFileTrailer.readFromStream(in, bytes.length);
    }
    change.accept(trailer);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(baos);
    trailer.serialize(out);
    out.flush();
    byte[] trailerBytes = baos.toByteArray();
    System.arraycopy(trailerBytes, 0, bytes, bytes.length - trailerBytes.length,
      trailerBytes.length);
    Path path = new Path(ROOT_DIR, name);
    try (FSDataOutputStream out2 = fs.create(path, true)) {
      out2.write(bytes);
    }
    return path;
  }

  @Test
  public void testValidFileOpens(TestInfo testInfo) throws IOException {
    Path path = writeHFile(testInfo.getTestMethod().get().getName());
    try (HFile.Reader reader = HFile.createReader(fs, path, CacheConfig.DISABLED, true, conf)) {
      assertEquals(200, reader.getEntries());
    }
  }

  @Test
  public void testDataIndexCountLargerThanIndexBlock(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path path = rewriteTrailer(writeHFile(name), name + ".corrupt",
      t -> t.setDataIndexCount(Integer.MAX_VALUE / 2));
    assertOpenFails(path, "Root index entry count " + (Integer.MAX_VALUE / 2));
  }

  @Test
  public void testNegativeMetaIndexCount(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path path = rewriteTrailer(writeHFile(name), name + ".corrupt", t -> t.setMetaIndexCount(-1));
    assertOpenFails(path, "Invalid root index entry count -1");
  }

  @Test
  public void testNumIndexLevelsOutOfRange(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path src = writeHFile(name);
    for (int levels : new int[] { 0, HFileBlockIndex.MAX_INDEX_LEVELS + 1, Integer.MAX_VALUE }) {
      Path path =
        rewriteTrailer(src, name + levels + ".corrupt", t -> t.setNumDataIndexLevels(levels));
      assertOpenFails(path, "data index levels " + levels);
    }
    HFileBlockIndex.checkNumIndexLevels(1);
    HFileBlockIndex.checkNumIndexLevels(HFileBlockIndex.MAX_INDEX_LEVELS);
  }

  /** Writer that overrides a single file info entry before finalizing the file info block. */
  private static final class FileInfoOverridingWriter extends HFileWriterImpl {
    private final byte[] entry;
    private final byte[] value;

    FileInfoOverridingWriter(Path path, byte[] entry, byte[] value) throws IOException {
      super(TestHFileIndexValidation.conf, TestHFileIndexValidation.cacheConf, path,
        fs.create(path), new HFileContextBuilder().build());
      this.entry = entry;
      this.value = value;
    }

    @Override
    protected void finishFileInfo() throws IOException {
      super.finishFileInfo();
      fileInfo.put(entry, value);
    }
  }

  @Test
  public void testMalformedLastKey(TestInfo testInfo) throws IOException {
    Path path = new Path(ROOT_DIR, testInfo.getTestMethod().get().getName());
    try (HFile.Writer writer =
      new FileInfoOverridingWriter(path, HFileInfo.LASTKEY, keyWithLongRow())) {
      appendCells(writer);
    }
    assertOpenFails(path, "file info last key");
  }

  @Test
  public void testMalformedKeyOfBiggestCell(TestInfo testInfo) throws IOException {
    Path path = new Path(ROOT_DIR, testInfo.getTestMethod().get().getName());
    try (HFile.Writer writer =
      new FileInfoOverridingWriter(path, HFileInfo.KEY_OF_BIGGEST_CELL, new byte[] { 0, 5 })) {
      appendCells(writer);
    }
    assertOpenFails(path, "file info key of biggest cell");
  }

  /**
   * Writes a store file whose file info declares a ROWCOL Bloom filter with the given last Bloom
   * key.
   */
  private static HStoreFile storeFileWithLastBloomKey(TestInfo testInfo, byte[] lastBloomKey)
    throws IOException {
    Path path = new Path(new Path(ROOT_DIR, testInfo.getTestMethod().get().getName()),
      Bytes.toHex(Bytes.toBytes(lastBloomKey.length)));
    HFileContext context = new HFileContextBuilder().build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, CacheConfig.DISABLED).withPath(fs, path)
      .withFileContext(context).create()) {
      appendCells(writer);
      writer.appendFileInfo(HStoreFile.BLOOM_FILTER_TYPE_KEY,
        Bytes.toBytes(BloomType.ROWCOL.toString()));
      writer.appendFileInfo(HStoreFile.LAST_BLOOM_KEY, lastBloomKey);
    }
    StoreFileInfo storeFileInfo = StoreFileInfo.createStoreFileInfoForHFile(conf, fs, path, true);
    return new HStoreFile(storeFileInfo, BloomType.ROWCOL, cacheConf);
  }

  @Test
  public void testMalformedLastBloomKey(TestInfo testInfo) throws IOException {
    HStoreFile valid = storeFileWithLastBloomKey(testInfo, key("row-00199"));
    valid.initReader();
    valid.closeStoreFile(true);

    for (byte[] lastBloomKey : new byte[][] { keyWithLongRow(), new byte[] { 0, 5 } }) {
      HStoreFile storeFile = storeFileWithLastBloomKey(testInfo, lastBloomKey);
      CorruptHFileException e = assertThrows(CorruptHFileException.class, storeFile::initReader);
      assertTrue(e.getMessage().contains("file info last Bloom key"), e.getMessage());
    }
  }

  /**
   * Writes an HFile with a multi-level data block index containing leaf index blocks.
   */
  private Path writeMultiLevelIndexFile(TestInfo testInfo) throws IOException {
    Path path = new Path(ROOT_DIR, testInfo.getTestMethod().get().getName());
    Configuration writeConf = new Configuration(conf);
    writeConf.setInt(HFileBlockIndex.MAX_CHUNK_SIZE_KEY, 128);
    HFileContext context = new HFileContextBuilder().withBlockSize(256).build();
    try (HFile.Writer writer = HFile.getWriterFactory(writeConf, new CacheConfig(writeConf))
      .withPath(fs, path).withFileContext(context).create()) {
      for (int i = 0; i < 2000; i++) {
        writer.append(cell(String.format("row%05d", i)));
      }
    }
    return path;
  }

  @Test
  public void testMidKeyEntryOutOfRange(TestInfo testInfo) throws Exception {
    Path path = writeMultiLevelIndexFile(testInfo);
    Field seekerField =
      HFileBlockIndex.CellBasedKeyBlockIndexReaderV2.class.getDeclaredField("seeker");
    seekerField.setAccessible(true);
    for (int badEntry : new int[] { -1, 1 << 20 }) {
      try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf)) {
        NoOpEncodedSeeker seeker =
          (NoOpEncodedSeeker) seekerField.get(reader.getDataBlockIndexReader());
        assertTrue(seeker.midLeafBlockOffset >= 0, "Expected a multi-level index");
        seeker.midKeyEntry = badEntry;
        assertThrows(CorruptHFileException.class, () -> reader.midKey());
      }
    }
    // Verify mid key lookup still succeeds on the unmodified file.
    try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf)) {
      assertTrue(reader.midKey().isPresent());
    }
  }
}
