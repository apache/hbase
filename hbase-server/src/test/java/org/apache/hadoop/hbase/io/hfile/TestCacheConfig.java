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

import static org.junit.Assert.assertSame;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.io.ByteBuffAllocator;
import org.apache.hadoop.hbase.io.hfile.BlockType.BlockCategory;
import org.apache.hadoop.hbase.io.hfile.bucket.BucketCache;
import org.apache.hadoop.hbase.io.hfile.cache.AdaptiveLruCachePlacementAdmissionPolicy;
import org.apache.hadoop.hbase.io.hfile.cache.BlockCacheBackedCacheEngine;
import org.apache.hadoop.hbase.io.hfile.cache.CacheAccessService;
import org.apache.hadoop.hbase.io.hfile.cache.CacheAccessServiceTestFactory;
import org.apache.hadoop.hbase.io.hfile.cache.CacheEngine;
import org.apache.hadoop.hbase.io.hfile.cache.CacheTier;
import org.apache.hadoop.hbase.io.hfile.cache.IndexOnlyCachePlacementAdmissionPolicy;
import org.apache.hadoop.hbase.io.hfile.cache.LruCacheEngine;
import org.apache.hadoop.hbase.io.hfile.cache.NoOpCacheAccessService;
import org.apache.hadoop.hbase.io.hfile.cache.ResizableCacheEngine;
import org.apache.hadoop.hbase.io.hfile.cache.TinyLfuCacheEngine;
import org.apache.hadoop.hbase.io.hfile.cache.TopologyBackedCacheAccessService;
import org.apache.hadoop.hbase.io.hfile.cache.TopologyBackedCacheAccessServices;
import org.apache.hadoop.hbase.io.util.MemorySizeUtil;
import org.apache.hadoop.hbase.nio.ByteBuff;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests that {@link CacheConfig} does as expected.
 */
// This test is marked as a large test though it runs in a short amount of time
// (seconds). It is large because it depends on being able to reset the global
// blockcache instance which is in a global variable. Experience has it that
// tests clash on the global variable if this test is run as small sized test.
@Tag(IOTests.TAG)
@Tag(MediumTests.TAG)
public class TestCacheConfig {

  private static final Logger LOG = LoggerFactory.getLogger(TestCacheConfig.class);
  private Configuration conf;

  static class Deserializer implements CacheableDeserializer<Cacheable> {
    private final Cacheable cacheable;
    private int deserializedIdentifier = 0;

    Deserializer(final Cacheable c) {
      deserializedIdentifier = CacheableDeserializerIdManager.registerDeserializer(this);
      this.cacheable = c;
    }

    @Override
    public int getDeserializerIdentifier() {
      return deserializedIdentifier;
    }

    @Override
    public Cacheable deserialize(ByteBuff b, ByteBuffAllocator alloc) throws IOException {
      LOG.info("Deserialized " + b);
      return cacheable;
    }
  }

  static class IndexCacheEntry extends DataCacheEntry {
    private static IndexCacheEntry SINGLETON = new IndexCacheEntry();

    public IndexCacheEntry() {
      super(SINGLETON);
    }

    @Override
    public BlockType getBlockType() {
      return BlockType.ROOT_INDEX;
    }
  }

  static class DataCacheEntry implements Cacheable {
    private static final int SIZE = 1 << 20; // 1MB
    private static DataCacheEntry SINGLETON = new DataCacheEntry();
    final CacheableDeserializer<Cacheable> deserializer;

    DataCacheEntry() {
      this(SINGLETON);
    }

    DataCacheEntry(final Cacheable c) {
      this.deserializer = new Deserializer(c);
    }

    @Override
    public String toString() {
      return "size=" + SIZE + ", type=" + getBlockType();
    }

    @Override
    public long heapSize() {
      return SIZE;
    }

    @Override
    public int getSerializedLength() {
      return SIZE;
    }

    @Override
    public void serialize(ByteBuffer destination, boolean includeNextBlockMetadata) {
      LOG.info("Serialized " + this + " to " + destination);
    }

    @Override
    public CacheableDeserializer<Cacheable> getDeserializer() {
      return this.deserializer;
    }

    @Override
    public BlockType getBlockType() {
      return BlockType.DATA;
    }
  }

  static class MetaCacheEntry extends DataCacheEntry {
    @Override
    public BlockType getBlockType() {
      return BlockType.INTERMEDIATE_INDEX;
    }
  }

  @BeforeEach
  public void setUp() throws Exception {
    this.conf = HBaseConfiguration.create();
  }

  /**
   * @param service  The cache access service instance.
   * @param cc       Cache config.
   * @param doubling If true, addition of element ups counter by 2, not 1, because element added to
   *                 onheap and offheap caches.
   * @param sizing   True if we should run sizing test (doesn't always apply).
   */
  void basicBlockCacheOps(final CacheAccessService service, final CacheConfig cc,
    final boolean doubling, final boolean sizing) {
    assertTrue(CacheConfig.DEFAULT_IN_MEMORY == cc.isInMemory());
    BlockCacheKey bck = new BlockCacheKey("f", 0);
    Cacheable c = new DataCacheEntry();
    // Do asserts on block counting.
    long initialBlockCount = service.getBlockCount();
    service.cacheBlock(bck, c, cc.isInMemory());
    assertEquals(doubling ? 2 : 1, service.getBlockCount() - initialBlockCount);
    service.evictBlock(bck);
    assertEquals(initialBlockCount, service.getBlockCount());
    // Do size accounting. Do it after the above 'warm-up' because it looks like some
    // buffers do lazy allocation so sizes are off on first go around.
    if (sizing) {
      long originalSize = service.getCurrentDataSize();
      service.cacheBlock(bck, c, cc.isInMemory());
      assertTrue(service.getCurrentDataSize() > originalSize);
      service.evictBlock(bck);
      long size = service.getCurrentDataSize();
      assertEquals(originalSize, size);
    }
  }

  @Test
  public void testDisableCacheDataBlock() throws IOException {
    // First tests the default configs behaviour and block cache enabled
    Configuration conf = HBaseConfiguration.create();
    CacheConfig cacheConfig = new CacheConfig(conf);
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheCompressed(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheDataCompressed());
    assertFalse(cacheConfig.shouldCacheDataOnWrite());
    assertFalse(cacheConfig.shouldCacheCompactedBlocksOnWrite());
    assertTrue(cacheConfig.shouldCacheDataOnRead());
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.INDEX));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.META));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.BLOOM));
    assertFalse(cacheConfig.shouldCacheBloomsOnWrite());
    assertFalse(cacheConfig.shouldCacheIndexesOnWrite());

    // Tests block cache enabled and related cache on write flags enabled
    conf.setBoolean(CacheConfig.CACHE_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_DATA_BLOCKS_COMPRESSED_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_BLOOM_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_INDEX_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_COMPACTED_BLOCKS_ON_WRITE_KEY, true);

    cacheConfig = new CacheConfig(conf);
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.DATA));
    assertTrue(cacheConfig.shouldCacheCompressed(BlockCategory.DATA));
    assertTrue(cacheConfig.shouldCacheDataCompressed());
    assertTrue(cacheConfig.shouldCacheDataOnWrite());
    assertTrue(cacheConfig.shouldCacheDataOnRead());
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.INDEX));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.META));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.BLOOM));
    assertTrue(cacheConfig.shouldCacheBloomsOnWrite());
    assertTrue(cacheConfig.shouldCacheIndexesOnWrite());
    assertTrue(cacheConfig.shouldCacheCompactedBlocksOnWrite());

    // Tests block cache enabled but related cache on read/write properties disabled
    conf.setBoolean(CacheConfig.CACHE_DATA_ON_READ_KEY, false);
    conf.setBoolean(CacheConfig.CACHE_BLOCKS_ON_WRITE_KEY, false);
    conf.setBoolean(CacheConfig.CACHE_COMPACTED_BLOCKS_ON_WRITE_KEY, false);

    cacheConfig = new CacheConfig(conf);
    assertFalse(cacheConfig.shouldCacheBlockOnRead(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheCompressed(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheDataCompressed());
    assertFalse(cacheConfig.shouldCacheDataOnWrite());
    assertFalse(cacheConfig.shouldCacheDataOnRead());
    assertFalse(cacheConfig.shouldCacheCompactedBlocksOnWrite());
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.INDEX));
    assertFalse(cacheConfig.shouldCacheBlockOnRead(BlockCategory.META));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.BLOOM));
    assertTrue(cacheConfig.shouldCacheBloomsOnWrite());
    assertTrue(cacheConfig.shouldCacheIndexesOnWrite());

    // Finally tests block cache disabled in the column family but all cache on read/write
    // properties enabled in the config.
    conf.setBoolean(CacheConfig.CACHE_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_DATA_BLOCKS_COMPRESSED_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_BLOOM_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_INDEX_BLOCKS_ON_WRITE_KEY, true);
    conf.setBoolean(CacheConfig.CACHE_COMPACTED_BLOCKS_ON_WRITE_KEY, true);

    ColumnFamilyDescriptor columnFamilyDescriptor = ColumnFamilyDescriptorBuilder
      .newBuilder(Bytes.toBytes("testDisableCacheDataBlock")).setBlockCacheEnabled(false).build();

    cacheConfig = new CacheConfig(conf, columnFamilyDescriptor, (CacheAccessService) null,
      ByteBuffAllocator.HEAP);
    assertFalse(cacheConfig.shouldCacheBlockOnRead(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheCompressed(BlockCategory.DATA));
    assertFalse(cacheConfig.shouldCacheDataCompressed());
    assertFalse(cacheConfig.shouldCacheDataOnWrite());
    assertFalse(cacheConfig.shouldCacheDataOnRead());
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.INDEX));
    assertFalse(cacheConfig.shouldCacheBlockOnRead(BlockCategory.META));
    assertTrue(cacheConfig.shouldCacheBlockOnRead(BlockCategory.BLOOM));
    assertFalse(cacheConfig.shouldCacheBloomsOnWrite());
    assertFalse(cacheConfig.shouldCacheIndexesOnWrite());
  }

  @Test
  public void testCacheConfigDefaultLRUBlockCache() {
    CacheConfig cc = new CacheConfig(this.conf);
    assertTrue(CacheConfig.DEFAULT_IN_MEMORY == cc.isInMemory());
    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);
    basicBlockCacheOps(service, cc, false, true);
    CacheEngine l1 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.SINGLE);
    assertTrue(l1 instanceof LruCacheEngine);
  }

  /**
   * Assert that the caches are deployed with CombinedBlockCache and of the appropriate sizes.
   */
  @Test
  public void testOffHeapBucketCacheConfig() {
    this.conf.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "offheap");
    doBucketCacheConfigTest();
  }

  @Test
  public void testFileBucketCacheConfig() throws IOException {
    HBaseTestingUtil htu = new HBaseTestingUtil(this.conf);
    try {
      Path p = new Path(htu.getDataTestDir(), "bc.txt");
      FileSystem fs = FileSystem.get(this.conf);
      fs.create(p).close();
      this.conf.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "file:" + p);
      doBucketCacheConfigTest();
    } finally {
      htu.cleanupTestDir();
    }
  }

  /**
   * Verifies BucketCache configuration with a native LRU first-level cache engine.
   */
  private void doBucketCacheConfigTest() {
    final int bcSize = 100;
    this.conf.setInt(HConstants.BUCKET_CACHE_SIZE_KEY, bcSize);

    CacheConfig cc = new CacheConfig(this.conf);
    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    basicBlockCacheOps(service, cc, false, false);
    assertTrue(CacheAccessServiceTestFactory.isCombinedBlockCacheEquivalent(service));

    CacheEngine l1 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.L1);
    assertInstanceOf(LruCacheEngine.class, l1);
    assertEquals(MemorySizeUtil.getOnHeapCacheSize(this.conf), l1.getMaxSize());

    BlockCache l2 = CacheAccessServiceTestFactory.getSecondLevelBlockCache(service);
    assertInstanceOf(BucketCache.class, l2);
    assertEquals(bcSize, l2.getMaxSize() / (1024 * 1024));
  }

  @Test
  public void testBucketCacheConfigL1L2Setup() throws Exception {
    this.conf.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "offheap");
    this.conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.001f);

    long lruExpectedSize = MemorySizeUtil.getOnHeapCacheSize(this.conf);
    final int bcSize = 100;
    long bcExpectedSize = 100 * 1024 * 1024;
    assertTrue(lruExpectedSize < bcExpectedSize);
    this.conf.setInt(HConstants.BUCKET_CACHE_SIZE_KEY, bcSize);

    CacheConfig cc = new CacheConfig(this.conf);
    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    basicBlockCacheOps(service, cc, false, false);
    assertTrue(CacheAccessServiceTestFactory.isCombinedBlockCacheEquivalent(service));

    CacheEngine l1 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.L1);
    assertTrue(l1 instanceof LruCacheEngine);
    assertEquals(lruExpectedSize, l1.getMaxSize());

    CacheEngine l2 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.L2);
    assertTrue(l2 instanceof BlockCacheBackedCacheEngine);
    assertEquals(bcExpectedSize, l2.getMaxSize());

    BlockCache blockCache = CacheAccessServiceTestFactory.getSecondLevelBlockCache(service);
    assertTrue(blockCache instanceof BucketCache);
    assertEquals(bcExpectedSize, blockCache.getMaxSize());
  }

  @Test
  public void testL2CacheWithInvalidBucketSize() {
    Configuration c = new Configuration(this.conf);
    c.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "offheap");
    c.set(BlockCacheFactory.BUCKET_CACHE_BUCKETS_KEY, "256,512,1024,2048,4000,4096");
    c.setFloat(HConstants.BUCKET_CACHE_SIZE_KEY, 1024);
    try {
      BlockCacheFactory.createBlockCache(c);
      fail("Should throw IllegalArgumentException when passing illegal value for bucket size");
    } catch (IllegalArgumentException e) {
    }
  }

  /**
   * Verifies that IndexOnlyLRU uses the native LRU cache engine with the index-only admission
   * policy and admits only non-data blocks.
   */
  @Test
  public void testIndexOnlyLruCachePolicy() {
    conf.set(BlockCacheFactory.BLOCKCACHE_POLICY_KEY, "IndexOnlyLRU");

    CacheAccessService cache = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    assertTrue(cache instanceof TopologyBackedCacheAccessService);
    TopologyBackedCacheAccessService service = (TopologyBackedCacheAccessService) cache;
    assertTrue(service.getPolicy() instanceof IndexOnlyCachePlacementAdmissionPolicy);

    CacheEngine engine = CacheAccessServiceTestFactory.getCacheEngine(cache, CacheTier.SINGLE);
    assertTrue(engine instanceof LruCacheEngine);

    long initialBlockCount = cache.getBlockCount();

    // Reject data block.
    BlockCacheKey dataKey = new BlockCacheKey("data", 0);
    cache.cacheBlock(dataKey, new DataCacheEntry(), true);
    assertEquals(initialBlockCount, cache.getBlockCount());

    // Accept index block.
    BlockCacheKey indexKey = new BlockCacheKey("index", 0);
    cache.cacheBlock(indexKey, new IndexCacheEntry(), true);
    assertEquals(initialBlockCount + 1, cache.getBlockCount());
  }

  @Test
  public void testGetOnHeapCacheSize() {
    Configuration copyConf = new Configuration(conf);
    long fixedSize = 1024 * 1024L;
    long onHeapCacheSize = MemorySizeUtil.getOnHeapCacheSize(copyConf);
    assertEquals(null, copyConf.get(HConstants.HFILE_ONHEAP_BLOCK_CACHE_FIXED_SIZE_KEY));
    assertTrue(onHeapCacheSize > 0 && onHeapCacheSize != fixedSize);
    // when HBASE_BLOCK_CACHE_MEMORY_SIZE is set in number
    copyConf.setLong(HConstants.HFILE_BLOCK_CACHE_MEMORY_SIZE_KEY, 3 * 1024 * 1024);
    onHeapCacheSize = MemorySizeUtil.getOnHeapCacheSize(copyConf);
    assertEquals(3 * 1024 * 1024, onHeapCacheSize);
    // when HBASE_BLOCK_CACHE_MEMORY_SIZE is set in human-readable format
    copyConf.set(HConstants.HFILE_BLOCK_CACHE_MEMORY_SIZE_KEY, "2m");
    onHeapCacheSize = MemorySizeUtil.getOnHeapCacheSize(copyConf);
    assertEquals(2 * 1024 * 1024, onHeapCacheSize);
    // when HBASE_BLOCK_CACHE_FIXED_SIZE_KEY is set, it will be a fixed size
    copyConf.setLong(HConstants.HFILE_ONHEAP_BLOCK_CACHE_FIXED_SIZE_KEY, fixedSize);
    onHeapCacheSize = MemorySizeUtil.getOnHeapCacheSize(copyConf);
    assertEquals(fixedSize, onHeapCacheSize);
  }

  @Test
  void testCacheAccessServiceBackedByBlockCacheWhenBlockCacheIsConfigured() {
    Configuration conf = this.conf;
    BlockCache blockCache = BlockCacheFactory.createBlockCache(conf);
    CacheConfig cacheConfig = new CacheConfig(conf, blockCache);

    CacheAccessService service = cacheConfig.getCacheAccessService();

    assertInstanceOf(TopologyBackedCacheAccessService.class, service);
    assertSame(blockCache, TopologyBackedCacheAccessServices.getBlockCache(service));
  }

  @Test
  void testCacheAccessServiceIsNoOpWhenBlockCacheIsNull() {
    Configuration conf = this.conf;

    CacheConfig cacheConfig = new CacheConfig(conf);

    CacheAccessService service = cacheConfig.getCacheAccessService();

    assertInstanceOf(NoOpCacheAccessService.class, service);
    assertFalse(service.isCacheEnabled());
  }

  /**
   * Verifies that a capacity-driven eviction from a native L1 cache engine is propagated to the
   * configured L2 cache engine.
   * @param policy configured first-level cache policy
   * @throws Exception if waiting for an L1 eviction to reach L2 fails
   */
  @ParameterizedTest
  @ValueSource(strings = { "LRU", "TinyLFU" })
  public void testL1CapacityEvictionMovesBlockToL2(String policy) throws Exception {
    this.conf.set(BlockCacheFactory.BLOCKCACHE_POLICY_KEY, policy);
    this.conf.set(HConstants.BUCKET_CACHE_IOENGINE_KEY, "offheap");
    this.conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.001f);
    this.conf.setInt(HConstants.BUCKET_CACHE_SIZE_KEY, 100);
    this.conf.set(BlockCacheFactory.BUCKET_CACHE_BUCKETS_KEY, Integer.toString(2 * 1024 * 1024));

    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    try {
      assertInstanceOf(TopologyBackedCacheAccessService.class, service);
      assertTrue(CacheAccessServiceTestFactory.isCombinedBlockCacheEquivalent(service));

      CacheEngine l1 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.L1);

      if ("TinyLFU".equals(policy)) {
        assertInstanceOf(TinyLfuCacheEngine.class, l1);
      } else {
        assertInstanceOf(LruCacheEngine.class, l1);
      }

      assertInstanceOf(ResizableCacheEngine.class, l1);

      CacheEngine l2 = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.L2);

      assertInstanceOf(BlockCacheBackedCacheEngine.class, l2);
      assertInstanceOf(BucketCache.class,
        CacheAccessServiceTestFactory.getSecondLevelBlockCache(service));

      ((ResizableCacheEngine) l1).setMaxSize(4 * 1024 * 1024);

      long initialL2BlockCount = l2.getBlockCount();
      AtomicInteger blockIndex = new AtomicInteger();

      Waiter.waitFor(this.conf, 10000, () -> {
        BlockCacheKey evictionKey =
          new BlockCacheKey("eviction-" + blockIndex.getAndIncrement(), 0);
        DataCacheEntry entry = new DataCacheEntry();

        LOG.info("policy={}, entry heapSize={}, L1 currentSize={}, L1 maxSize={}", policy,
          entry.heapSize(), l1.getCurrentSize(), l1.getMaxSize());

        try {
          l1.cacheBlock(evictionKey, entry, false);
        } finally {
          entry.release();
        }

        return l2.getBlockCount() > initialL2BlockCount;
      });

      assertTrue(l2.getBlockCount() > initialL2BlockCount);
      assertTrue(l1.getStats().getEvictedCount() > 0);
    } finally {
      service.shutdown();
    }
  }

  /**
   * Verifies that AdaptiveLRU uses the native LRU engine together with the adaptive placement and
   * admission policy in the CacheAccessService construction path.
   */
  @Test
  public void testAdaptiveLruCacheConfigUsesNativeEngineAndAdaptivePolicy() {
    this.conf.set(BlockCacheFactory.BLOCKCACHE_POLICY_KEY, "AdaptiveLRU");

    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    assertInstanceOf(TopologyBackedCacheAccessService.class, service);

    CacheEngine engine = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.SINGLE);
    assertInstanceOf(LruCacheEngine.class, engine);

    TopologyBackedCacheAccessService topologyBackedService =
      (TopologyBackedCacheAccessService) service;
    assertInstanceOf(AdaptiveLruCachePlacementAdmissionPolicy.class,
      topologyBackedService.getPolicy());
  }

  /**
   * Verifies that the legacy BlockCache construction path continues to create
   * LruAdaptiveBlockCache.
   */
  @Test
  public void testLegacyAdaptiveLruBlockCacheConfigurationIsPreserved() {
    this.conf.set(BlockCacheFactory.BLOCKCACHE_POLICY_KEY, "AdaptiveLRU");

    BlockCache blockCache = BlockCacheFactory.createBlockCache(this.conf);

    assertInstanceOf(LruAdaptiveBlockCache.class, blockCache);
  }

  /**
   * Verifies that TinyLFU uses the native TinyLFU cache engine in the CacheAccessService
   * construction path.
   */
  @Test
  public void testTinyLfuCacheConfigUsesNativeEngine() {
    this.conf.set(BlockCacheFactory.BLOCKCACHE_POLICY_KEY, "TinyLFU");

    CacheAccessService service = CacheAccessServiceTestFactory.fromConfiguration(this.conf);

    try {
      assertInstanceOf(TopologyBackedCacheAccessService.class, service);

      CacheEngine engine = CacheAccessServiceTestFactory.getCacheEngine(service, CacheTier.SINGLE);

      assertInstanceOf(TinyLfuCacheEngine.class, engine);
      assertInstanceOf(ResizableCacheEngine.class, engine);

      assertEquals(MemorySizeUtil.getOnHeapCacheSize(this.conf), engine.getMaxSize());
    } finally {
      service.shutdown();
    }
  }
}
