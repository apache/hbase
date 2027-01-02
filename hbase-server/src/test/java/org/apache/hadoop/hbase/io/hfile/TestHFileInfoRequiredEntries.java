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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.HStoreFile;
import org.apache.hadoop.hbase.regionserver.StoreFileInfo;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Verifies that an HFile missing one of the file info entries the writer always records fails to
 * open with an error that names the missing entry, and likewise a store file missing one of the
 * entries recorded together with its Bloom filter type.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileInfoRequiredEntries {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final Path ROOT_DIR = TEST_UTIL.getDataTestDir("TestHFileInfoRequiredEntries");
  private static Configuration conf;
  private static CacheConfig cacheConf;
  private static FileSystem fs;

  @BeforeAll
  public static void setUp() throws IOException {
    conf = TEST_UTIL.getConfiguration();
    cacheConf = new CacheConfig(conf);
    fs = TEST_UTIL.getTestFileSystem();
  }

  /**
   * A writer that drops one file info entry just before the file info block is written.
   */
  private static final class EntryDroppingWriter extends HFileWriterImpl {
    private final byte[] entryToDrop;

    EntryDroppingWriter(Path path, HFileContext context, byte[] entryToDrop) throws IOException {
      super(TestHFileInfoRequiredEntries.conf, TestHFileInfoRequiredEntries.cacheConf, path,
        fs.create(path), context);
      this.entryToDrop = entryToDrop;
    }

    @Override
    protected void finishFileInfo() throws IOException {
      super.finishFileInfo();
      fileInfo.remove(entryToDrop);
    }
  }

  private Path writeFileWithout(TestInfo testInfo, byte[] entryToDrop) throws IOException {
    Path path = new Path(ROOT_DIR, testInfo.getTestMethod().get().getName());
    HFileContext context = new HFileContextBuilder().withIncludesMvcc(true).build();
    try (EntryDroppingWriter writer = new EntryDroppingWriter(path, context, entryToDrop)) {
      for (int i = 0; i < 10; i++) {
        byte[] row = Bytes.toBytes(String.format("row%03d", i));
        KeyValue kv =
          new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), 1L, Bytes.toBytes("value" + i));
        kv.setSequenceId(i + 1);
        writer.append(kv);
      }
    }
    return path;
  }

  private void assertOpenFailsNaming(TestInfo testInfo, byte[] entry) throws IOException {
    Path path = writeFileWithout(testInfo, entry);
    CorruptHFileException e = assertThrows(CorruptHFileException.class,
      () -> HFile.createReader(fs, path, cacheConf, true, conf).close());
    // The open path wraps the original error, so look at the innermost cause.
    Throwable root = e;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    assertInstanceOf(CorruptHFileException.class, root);
    assertTrue(root.getMessage().contains(Bytes.toString(entry)),
      "Unexpected message: " + root.getMessage());
  }

  @Test
  public void testMissingAverageKeyLength(TestInfo testInfo) throws IOException {
    assertOpenFailsNaming(testInfo, HFileInfo.AVG_KEY_LEN);
  }

  @Test
  public void testMissingAverageValueLength(TestInfo testInfo) throws IOException {
    assertOpenFailsNaming(testInfo, HFileInfo.AVG_VALUE_LEN);
  }

  @Test
  public void testMissingLengthOfBiggestCell(TestInfo testInfo) throws IOException {
    assertOpenFailsNaming(testInfo, HFileInfo.LEN_OF_BIGGEST_CELL);
  }

  @Test
  public void testMissingMaxMemstoreTimestamp(TestInfo testInfo) throws IOException {
    assertOpenFailsNaming(testInfo, HFileWriterImpl.MAX_MEMSTORE_TS_KEY);
  }

  @Test
  public void testAllEntriesPresent(TestInfo testInfo) throws IOException {
    // Dropping an entry the reader does not need must not affect opening the file.
    Path path = writeFileWithout(testInfo, Bytes.toBytes("absent"));
    try (HFile.Reader reader = HFile.createReader(fs, path, cacheConf, true, conf)) {
      assertEquals(10, reader.getEntries());
      assertTrue(reader.getHFileInfo().shouldIncludeMemStoreTS());
    }
  }

  /**
   * Writes a store file that records the given Bloom filter type in its file info, without one of
   * the entries the store file writer records together with it.
   */
  private Path writeStoreFileWithout(TestInfo testInfo, BloomType bloomType, byte[] entryToDrop)
    throws IOException {
    // The file name must be a valid store file name.
    Path path =
      new Path(new Path(ROOT_DIR, testInfo.getTestMethod().get().getName()), "0123456789abcdef");
    HFileContext context = new HFileContextBuilder().build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, cacheConf).withPath(fs, path)
      .withFileContext(context).create()) {
      KeyValue last = null;
      for (int i = 0; i < 10; i++) {
        byte[] row = Bytes.toBytes(String.format("row%03d", i));
        last =
          new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), 1L, Bytes.toBytes("value" + i));
        writer.append(last);
      }
      writer.appendFileInfo(HStoreFile.BLOOM_FILTER_TYPE_KEY, Bytes.toBytes(bloomType.toString()));
      if (!Bytes.equals(entryToDrop, HStoreFile.BLOOM_FILTER_PARAM_KEY)) {
        writer.appendFileInfo(HStoreFile.BLOOM_FILTER_PARAM_KEY, Bytes.toBytes(3));
      }
      if (!Bytes.equals(entryToDrop, HStoreFile.LAST_BLOOM_KEY)) {
        writer.appendFileInfo(HStoreFile.LAST_BLOOM_KEY, last.getKey());
      }
    }
    return path;
  }

  private HStoreFile storeFile(Path path, BloomType bloomType) throws IOException {
    return new HStoreFile(StoreFileInfo.createStoreFileInfoForHFile(conf, fs, path, true),
      bloomType, cacheConf);
  }

  private void assertStoreFileOpenFailsNaming(TestInfo testInfo, BloomType bloomType, byte[] entry)
    throws IOException {
    HStoreFile sf = storeFile(writeStoreFileWithout(testInfo, bloomType, entry), bloomType);
    CorruptHFileException e = assertThrows(CorruptHFileException.class, sf::initReader);
    assertTrue(e.getMessage().contains(Bytes.toString(entry)),
      "Unexpected message: " + e.getMessage());
    assertNull(sf.getReader());
  }

  @Test
  public void testMissingLastBloomKey(TestInfo testInfo) throws IOException {
    assertStoreFileOpenFailsNaming(testInfo, BloomType.ROWCOL, HStoreFile.LAST_BLOOM_KEY);
  }

  @Test
  public void testMissingBloomFilterParam(TestInfo testInfo) throws IOException {
    assertStoreFileOpenFailsNaming(testInfo, BloomType.ROWPREFIX_FIXED_LENGTH,
      HStoreFile.BLOOM_FILTER_PARAM_KEY);
  }

  @Test
  public void testAllBloomFilterEntriesPresent(TestInfo testInfo) throws IOException {
    // An entry is only required with the Bloom filter type it is recorded with.
    Object[][] cases = { { BloomType.ROWCOL, Bytes.toBytes("absent") },
      { BloomType.ROWCOL, HStoreFile.BLOOM_FILTER_PARAM_KEY },
      { BloomType.ROWPREFIX_FIXED_LENGTH, Bytes.toBytes("absent") },
      { BloomType.ROWPREFIX_FIXED_LENGTH, HStoreFile.LAST_BLOOM_KEY },
      { BloomType.ROW, HStoreFile.BLOOM_FILTER_PARAM_KEY },
      { BloomType.ROW, HStoreFile.LAST_BLOOM_KEY } };
    for (Object[] c : cases) {
      BloomType bloomType = (BloomType) c[0];
      Path path = writeStoreFileWithout(testInfo, bloomType, (byte[]) c[1]);
      HStoreFile sf = storeFile(path, bloomType);
      sf.initReader();
      try {
        assertEquals(10, sf.getReader().getEntries());
        assertEquals(bloomType, sf.getReader().getBloomFilterType());
      } finally {
        sf.closeStoreFile(true);
      }
      fs.delete(path, false);
    }
  }
}
