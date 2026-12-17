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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.io.hfile.TestCacheConfig.DataCacheEntry;
import org.apache.hadoop.hbase.io.hfile.TestCacheConfig.IndexCacheEntry;
import org.apache.hadoop.hbase.io.hfile.bucket.BucketCache;
import org.apache.hadoop.hbase.io.hfile.cache.CacheAccessService;
import org.apache.hadoop.hbase.io.hfile.cache.CacheAccessServiceTestFactory;
import org.apache.hadoop.hbase.io.hfile.cache.CacheAccessServices;
import org.apache.hadoop.hbase.io.hfile.cache.CacheTier;
import org.apache.hadoop.hbase.io.hfile.cache.LruCacheEngine;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestBlockCacheReporting {

  private static final Logger LOG = LoggerFactory.getLogger(TestBlockCacheReporting.class);
  private Configuration conf;

  @BeforeEach
  public void setUp() throws Exception {
    this.conf = HBaseConfiguration.create();
  }

  private void addDataAndHits(final CacheAccessService cache, final int count) {
    Cacheable dce = new DataCacheEntry();
    Cacheable ice = new IndexCacheEntry();

    for (int i = 0; i < count; i++) {
      BlockCacheKey bckd = new BlockCacheKey("f", i);
      BlockCacheKey bcki = new BlockCacheKey("f", i + count);

      getBlockAndRelease(cache, bckd);

      cache.cacheBlock(bckd, dce);
      cache.cacheBlock(bcki, ice);

      getBlockAndRelease(cache, bckd);
      getBlockAndRelease(cache, bcki);
    }

    assertEquals(2 * count /* Data and Index blocks */, cache.getStats().getHitCount());

    BlockCacheKey bckd = new BlockCacheKey("f", 0);
    BlockCacheKey bcki = new BlockCacheKey("f", count);

    cache.evictBlock(bckd);
    cache.evictBlock(bcki);
    cache.getStats().getEvictedCount();
  }

  private void getBlockAndRelease(CacheAccessService cache, BlockCacheKey key) {
    Cacheable block = cache.getBlock(key, true, false, true);
    if (block != null) {
      block.release();
    }
  }

  @Test
  public void testBucketCache() throws IOException {
    this.conf.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "offheap");
    this.conf.setInt(HConstants.BUCKET_CACHE_SIZE_KEY, 100);

    CacheAccessService cache = CacheAccessServices.fromConfiguration(this.conf);

    try {
      assertInstanceOf(LruCacheEngine.class,
        CacheAccessServiceTestFactory.getCacheEngine(cache, CacheTier.L1));
      assertInstanceOf(BucketCache.class,
        CacheAccessServiceTestFactory.getCacheEngine(cache, CacheTier.L2));

      logPerBlock(cache);

      final int count = 3;
      addDataAndHits(cache, count);

      // The below has no asserts. It is just exercising toString and toJSON code.
      LOG.info(Objects.toString(cache.getStats()));

      BlockCacheUtil.CachedBlocksByFile cbsbf = logPerBlock(cache);
      LOG.info(Objects.toString(cbsbf));

      logPerFile(cbsbf);
      cacheReport(cache);

      LOG.info(BlockCacheUtil.toJSON(cbsbf));
    } finally {
      cache.shutdown();
    }
  }

  @Test
  public void testLruCacheEngine() throws IOException {
    CacheConfig cc = new CacheConfig(this.conf);
    assertTrue(CacheConfig.DEFAULT_IN_MEMORY == cc.isInMemory());

    CacheAccessService cache = CacheAccessServices.fromConfiguration(this.conf);

    try {
      assertInstanceOf(LruCacheEngine.class,
        CacheAccessServiceTestFactory.getCacheEngine(cache, CacheTier.SINGLE));

      logPerBlock(cache);
      addDataAndHits(cache, 3);

      // The below has no asserts. It is just exercising toString and toJSON code.
      LOG.info("count=" + cache.getBlockCount() + ", currentSize=" + cache.getCurrentSize()
        + ", freeSize=" + cache.getFreeSize());

      LOG.info(Objects.toString(cache.getStats()));

      BlockCacheUtil.CachedBlocksByFile cbsbf = logPerBlock(cache);
      LOG.info(Objects.toString(cbsbf));

      logPerFile(cbsbf);
      cacheReport(cache);

      LOG.info(BlockCacheUtil.toJSON(cbsbf));
    } finally {
      cache.shutdown();
    }
  }

  private void cacheReport(final CacheAccessService cache) {
    LOG.info("{}: {}", cache.getClass().getSimpleName(), cache.getStats());

    for (CacheTier tier : CacheTier.values()) {
      cache.getEngine(tier).ifPresent(engine -> LOG.info("{} ({}): {}",
        engine.getClass().getSimpleName(), tier, engine.getStats()));
    }
  }

  private void logPerFile(final BlockCacheUtil.CachedBlocksByFile cbsbf) throws IOException {
    for (Map.Entry<String, NavigableSet<CachedBlock>> e : cbsbf.getCachedBlockStatsByFile()
      .entrySet()) {
      int count = 0;
      long size = 0;
      int countData = 0;
      long sizeData = 0;

      for (CachedBlock cb : e.getValue()) {
        count++;
        size += cb.getSize();
        BlockType bt = cb.getBlockType();

        if (bt != null && bt.isData()) {
          countData++;
          sizeData += cb.getSize();
        }
      }

      LOG.info("filename=" + e.getKey() + ", count=" + count + ", countData=" + countData
        + ", size=" + size + ", sizeData=" + sizeData);
    }
  }

  private BlockCacheUtil.CachedBlocksByFile logPerBlock(final CacheAccessService cache)
    throws IOException {
    BlockCacheUtil.CachedBlocksByFile cbsbf = new BlockCacheUtil.CachedBlocksByFile();

    Iterable<CachedBlock> blocks = CacheAccessServices.asCachedBlockIterable(cache).orElseThrow();

    for (CachedBlock cb : blocks) {
      LOG.info(cb.toString());
      cbsbf.update(cb);
    }

    return cbsbf;
  }
}
