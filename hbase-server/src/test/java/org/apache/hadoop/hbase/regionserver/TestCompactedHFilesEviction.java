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
package org.apache.hadoop.hbase.regionserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.Stoppable;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.LruBlockCache;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.wal.WALFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.mockito.Mockito;

/**
 * Checks how many times the block cache is asked to evict the blocks of each compacted store file
 * when the compacted files are closed and archived. Each call scans the whole cache for the on-heap
 * implementations, so a compacted file must not be evicted more than once.
 */
@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestCompactedHFilesEviction {

  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");
  private static final int FILE_COUNT = 3;

  private HBaseTestingUtil testUtil;
  private Path testDir;
  private String name;
  private CountingBlockCache blockCache;
  private HRegion region;

  @BeforeEach
  public void setup(TestInfo testInfo) throws Exception {
    name = testInfo.getTestMethod().get().getName();
    testUtil = new HBaseTestingUtil();
    testDir = testUtil.getDataTestDir(name);
    CommonFSUtils.setRootDir(testUtil.getConfiguration(), testDir);
    blockCache = new CountingBlockCache();
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (region != null && !region.isClosed()) {
      region.close();
    }
    testUtil.cleanupTestDir();
  }

  @Test
  public void testDischargerEvictsEachCompactedFileOnce() throws Exception {
    region = initHRegion(testUtil.getConfiguration());
    List<String> compactedFiles = flushFilesAndCompact();

    RegionServerServices rss = mock(RegionServerServices.class);
    Mockito.doReturn(Collections.singletonList(region)).when(rss).getRegions();
    new CompactedHFilesDischarger(1000, (Stoppable) null, rss, false).chore();

    assertEquals(0,
      region.getStore(FAMILY).getStoreEngine().getStoreFileManager().getCompactedfiles().size());
    for (String file : compactedFiles) {
      assertEquals(1, blockCache.evictCount(file), "evictBlocksByHfileName calls for " + file);
    }
  }

  @Test
  public void testRegionCloseHonorsEvictOnCloseFalse() throws Exception {
    Configuration conf = new Configuration(testUtil.getConfiguration());
    conf.setBoolean(CacheConfig.EVICT_BLOCKS_ON_CLOSE_KEY, false);
    region = initHRegion(conf);
    List<String> compactedFiles = flushFilesAndCompact();

    region.close();

    for (String file : compactedFiles) {
      assertEquals(0, blockCache.evictCount(file), "evictBlocksByHfileName calls for " + file);
    }
  }

  @Test
  public void testRegionCloseEvictsEachCompactedFileOnceWhenEvictOnCloseTrue() throws Exception {
    Configuration conf = new Configuration(testUtil.getConfiguration());
    conf.setBoolean(CacheConfig.EVICT_BLOCKS_ON_CLOSE_KEY, true);
    region = initHRegion(conf);
    List<String> compactedFiles = flushFilesAndCompact();

    region.close();

    for (String file : compactedFiles) {
      assertEquals(1, blockCache.evictCount(file), "evictBlocksByHfileName calls for " + file);
    }
  }

  /**
   * Flushes {@link #FILE_COUNT} store files, major compacts them and returns their names. The
   * compacted files are left for the discharger or the region close to archive.
   */
  private List<String> flushFilesAndCompact() throws IOException {
    for (int f = 0; f < FILE_COUNT; f++) {
      Put p = new Put(Bytes.toBytes("row" + f));
      p.addColumn(FAMILY, QUALIFIER, Bytes.toBytes("val" + f));
      region.put(p);
      region.flush(true);
    }
    HStore store = region.getStore(FAMILY);
    assertEquals(FILE_COUNT, store.getStorefilesCount());
    List<String> names = new ArrayList<>();
    for (HStoreFile file : store.getStorefiles()) {
      names.add(file.getPath().getName());
    }
    region.compact(true);
    assertEquals(FILE_COUNT,
      store.getStoreEngine().getStoreFileManager().getCompactedfiles().size());
    return names;
  }

  private HRegion initHRegion(Configuration conf) throws IOException {
    TableName tableName = TableName.valueOf(name);
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY)).build();
    RegionInfo info = RegionInfoBuilder.newBuilder(tableName).build();
    Path tableDir = CommonFSUtils.getTableDir(testDir, htd.getTableName());
    HRegionFileSystem fs =
      new HRegionFileSystem(conf, tableDir.getFileSystem(conf), tableDir, info);
    ChunkCreator.initialize(MemStoreLAB.CHUNK_SIZE_DEFAULT, false, 0, 0, 0, null,
      MemStoreLAB.INDEX_CHUNK_SIZE_PERCENTAGE_DEFAULT);
    Configuration walConf = new Configuration(conf);
    CommonFSUtils.setRootDir(walConf, tableDir);
    WALFactory wals = new WALFactory(walConf, "log_" + info.getEncodedName());
    HRegion r = new HRegion(fs, wals.getWAL(info), conf, htd, null);
    r.setBlockCache(blockCache);
    Path regionDir = new Path(tableDir, info.getEncodedName());
    if (!fs.getFileSystem().exists(regionDir)) {
      fs.getFileSystem().mkdirs(regionDir);
    }
    r.initialize();
    return r;
  }

  private static final class CountingBlockCache extends LruBlockCache {
    private final Map<String, AtomicInteger> evictCounts = new ConcurrentHashMap<>();

    CountingBlockCache() {
      super(1024 * 1024, 64 * 1024, false);
    }

    @Override
    public int evictBlocksByHfileName(String hfileName) {
      evictCounts.computeIfAbsent(hfileName, k -> new AtomicInteger()).incrementAndGet();
      return super.evictBlocksByHfileName(hfileName);
    }

    int evictCount(String hfileName) {
      AtomicInteger count = evictCounts.get(hfileName);
      return count == null ? 0 : count.get();
    }
  }
}
