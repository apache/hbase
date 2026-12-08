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
package org.apache.hadoop.hbase.io.hfile.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Policy.Eviction;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.io.HeapSize;
import org.apache.hadoop.hbase.io.hfile.BlockCacheKey;
import org.apache.hadoop.hbase.io.hfile.BlockCacheUtil;
import org.apache.hadoop.hbase.io.hfile.BlockPriority;
import org.apache.hadoop.hbase.io.hfile.BlockType;
import org.apache.hadoop.hbase.io.hfile.CacheStats;
import org.apache.hadoop.hbase.io.hfile.Cacheable;
import org.apache.hadoop.hbase.io.hfile.CachedBlock;
import org.apache.hadoop.hbase.io.hfile.HFileBlock;
import org.apache.hadoop.util.StringUtils;
import org.apache.yetus.audience.InterfaceAudience;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.base.MoreObjects;
import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * Native W-TinyLFU {@link CacheEngine} implementation.
 * <p>
 * This cache is memory-aware using {@link HeapSize}, memory-bounded using the W-TinyLFU eviction
 * algorithm, and concurrent. It delegates to a Caffeine cache to provide constant-time read and
 * write operations.
 * </p>
 * <p>
 * Caffeine manages engine-local admission, frequency tracking, and eviction decisions. Tier
 * placement, cross-tier admission, promotion, and demotion are managed by the cache topology and
 * placement/admission policy layers.
 * </p>
 * <p>
 * Capacity-driven evictions are reported through {@link CacheEvictionListener}. Explicit
 * invalidations and replacements do not generate eviction notifications.
 * </p>
 * <ul>
 * <li>W-TinyLFU: http://arxiv.org/pdf/1512.00727.pdf</li>
 * <li>Caffeine: https://github.com/ben-manes/caffeine</li>
 * </ul>
 */
@InterfaceAudience.Private
public final class TinyLfuCacheEngine
  implements ResizableCacheEngine, HeapSize, Iterable<CachedBlock> {

  private static final Logger LOG = LoggerFactory.getLogger(TinyLfuCacheEngine.class);

  private static final String MAX_BLOCK_SIZE = "hbase.tinylfu.max.block.size";
  private static final long DEFAULT_MAX_BLOCK_SIZE = 16L * 1024L * 1024L;
  private static final int STAT_THREAD_PERIOD_SECONDS = 5 * 60;

  /** Caffeine eviction policy used for capacity and occupancy management. */
  private transient final Eviction<BlockCacheKey, Cacheable> policy;

  /** Executor used to periodically report cache statistics. */
  private transient final ScheduledExecutorService statsThreadPool;

  /** Maximum size of an individual block accepted by this cache. */
  private final long maxBlockSize;

  /** Cache access and eviction statistics. */
  private final CacheStats stats;

  /** Listener notified about capacity-driven block evictions. */
  private volatile CacheEvictionListener evictionListener;

  /** Backing Caffeine cache. Package-private for testing. */
  transient final Cache<BlockCacheKey, Cacheable> cache;

  /**
   * Creates a TinyLFU cache engine using the supplied configuration.
   * @param maximumSizeInBytes maximum size of this cache, in bytes
   * @param avgBlockSize       expected average size of blocks, in bytes
   * @param executor           the cache's executor
   * @param conf               cache configuration
   */
  public TinyLfuCacheEngine(long maximumSizeInBytes, long avgBlockSize, Executor executor,
    Configuration conf) {
    this(maximumSizeInBytes, avgBlockSize, conf.getLong(MAX_BLOCK_SIZE, DEFAULT_MAX_BLOCK_SIZE),
      executor);
  }

  /**
   * Creates a TinyLFU cache engine with an explicit maximum block size.
   * @param maximumSizeInBytes maximum size of this cache, in bytes
   * @param avgBlockSize       expected average size of blocks, in bytes
   * @param maxBlockSize       maximum size of a block, in bytes
   * @param executor           the cache's executor
   */
  public TinyLfuCacheEngine(long maximumSizeInBytes, long avgBlockSize, long maxBlockSize,
    Executor executor) {
    this.cache = Caffeine.newBuilder().executor(executor).maximumWeight(maximumSizeInBytes)
      .removalListener(new EvictionListener())
      .weigher(
        (BlockCacheKey key, Cacheable value) -> (int) Math.min(value.heapSize(), Integer.MAX_VALUE))
      .initialCapacity((int) Math.ceil((1.2 * maximumSizeInBytes) / avgBlockSize)).build();

    this.maxBlockSize = maxBlockSize;
    this.policy = cache.policy().eviction().get();
    this.stats = new CacheStats(getClass().getSimpleName());

    statsThreadPool = Executors.newSingleThreadScheduledExecutor(new ThreadFactoryBuilder()
      .setNameFormat("TinyLfuCacheEngineStatsExecutor").setDaemon(true).build());

    statsThreadPool.scheduleAtFixedRate(this::logStats, STAT_THREAD_PERIOD_SECONDS,
      STAT_THREAD_PERIOD_SECONDS, TimeUnit.SECONDS);
  }

  /**
   * Returns the human-readable name of this cache engine.
   * @return cache engine name
   */
  @Override
  public String getName() {
    return getClass().getSimpleName();
  }

  /**
   * Returns the configured capacity of this cache.
   * <p>
   * This preserves the legacy TinyLFU cache behavior where {@code size()} reports configured cache
   * capacity rather than current occupancy.
   * </p>
   * @return configured cache capacity in bytes
   */
  @Override
  public long size() {
    return getMaxSize();
  }

  /**
   * Returns the maximum configured cache size.
   * @return maximum cache size in bytes
   */
  @Override
  public long getMaxSize() {
    return policy.getMaximum();
  }

  /**
   * Returns the unused cache capacity.
   * @return free size in bytes
   */
  @Override
  public long getFreeSize() {
    return getMaxSize() - getCurrentSize();
  }

  /**
   * Returns the current weighted size of the cache.
   * @return current cache size in bytes
   */
  @Override
  public long getCurrentSize() {
    return policy.weightedSize().getAsLong();
  }

  /**
   * Returns the estimated number of currently cached blocks.
   * @return cached block count
   */
  @Override
  public long getBlockCount() {
    return cache.estimatedSize();
  }

  /**
   * Returns the current heap size consumed by cached blocks.
   * @return current heap size in bytes
   */
  @Override
  public long heapSize() {
    return getCurrentSize();
  }

  /**
   * Updates the maximum size of this cache.
   * @param size new maximum cache size in bytes
   */
  @Override
  public void setMaxSize(long size) {
    policy.setMaximum(size);
  }

  /**
   * Returns whether the specified block is currently cached.
   * @param cacheKey block cache key
   * @return {@code true} if the block is present
   */
  public boolean containsBlock(BlockCacheKey cacheKey) {
    return cache.asMap().containsKey(cacheKey);
  }

  /**
   * Returns whether the specified block is currently cached.
   * @param cacheKey block cache key
   * @return optional containing the local cache-membership result
   */
  @Override
  public Optional<Boolean> isAlreadyCached(BlockCacheKey cacheKey) {
    return Optional.of(containsBlock(cacheKey));
  }

  /**
   * Returns the cached block associated with the specified key.
   * <p>
   * Lookup is strictly local to this cache engine. A miss is returned to the topology layer rather
   * than being delegated to another cache tier.
   * </p>
   * @param cacheKey           block cache key
   * @param caching            whether the caller caches blocks on misses
   * @param repeat             whether this is a repeated lookup for the same block
   * @param updateCacheMetrics whether cache statistics should be updated
   * @return cached block, or {@code null} if not present
   */
  @Override
  public Cacheable getBlock(BlockCacheKey cacheKey, boolean caching, boolean repeat,
    boolean updateCacheMetrics) {
    Cacheable value = cache.asMap().computeIfPresent(cacheKey, (key, cacheable) -> {
      // Retain the block while it is still protected by the atomic map operation.
      // Retaining outside this operation could race with removal and release.
      cacheable.retain();
      return cacheable;
    });

    if (value == null) {
      if (!repeat && updateCacheMetrics) {
        stats.miss(caching, cacheKey.isPrimary(), cacheKey.getBlockType());
      }
      return null;
    }

    if (updateCacheMetrics) {
      stats.hit(caching, cacheKey.isPrimary(), cacheKey.getBlockType());
    }

    return value;
  }

  /**
   * Caches the specified block.
   * <p>
   * TinyLFU does not distinguish between normal and in-memory block priorities.
   * </p>
   * @param cacheKey block cache key
   * @param value    block contents
   * @param inMemory whether the block should receive in-memory priority
   */
  @Override
  public void cacheBlock(BlockCacheKey cacheKey, Cacheable value, boolean inMemory) {
    cacheBlock(cacheKey, value);
  }

  /**
   * Caches the specified block.
   * <p>
   * The cache acquires one reference for each stored mapping. Repeated insertion of the same block
   * instance under the same key does not acquire an additional reference. References owned by
   * replaced entries are released by the removal listener.
   * </p>
   * @param key   block cache key
   * @param value block contents
   */
  @Override
  public void cacheBlock(BlockCacheKey key, Cacheable value) {
    if (value.heapSize() > maxBlockSize) {
      // Log only a fraction of oversized block insertions to avoid excessive logging.
      if (stats.failInsert() % 50 == 0) {
        LOG.warn(String.format(
          "Trying to cache too large a block %s @ %,d is %,d which is larger than %,d",
          key.getHfileName(), key.getOffset(), value.heapSize(), maxBlockSize));
      }
      return;
    }

    cache.asMap().compute(key, (cacheKey, existing) -> {
      if (existing == value) {
        return existing;
      }
      return asReferencedHeapBlock(value);
    });
  }

  /**
   * Returns a heap-backed reference suitable for storage in this cache.
   * <p>
   * Shared-memory {@link HFileBlock}s are cloned onto the heap. Other blocks are retained before
   * being referenced by the cache.
   * </p>
   * <p>
   * The cache owns the returned reference until the corresponding mapping is removed.
   * </p>
   * @param buf block to convert
   * @return heap-backed retained block
   */
  private Cacheable asReferencedHeapBlock(Cacheable buf) {
    if (buf instanceof HFileBlock) {
      HFileBlock block = (HFileBlock) buf;
      if (block.isSharedMem()) {
        return HFileBlock.deepCloneOnHeap(block);
      }
    }

    return buf.retain();
  }

  /**
   * Explicitly evicts the specified block from this cache.
   * <p>
   * Explicit invalidation releases the cache-owned reference synchronously and does not generate an
   * eviction notification.
   * </p>
   * @param cacheKey block cache key
   * @return {@code true} if the block was present and removed
   */
  @Override
  public boolean evictBlock(BlockCacheKey cacheKey) {
    Cacheable value = cache.asMap().remove(cacheKey);
    if (value != null) {
      value.release();
    }
    return value != null;
  }

  /**
   * Evicts all cached blocks belonging to the specified HFile.
   * <p>
   * This operation is strictly local to this cache engine and performs a linear scan over the cache
   * contents.
   * </p>
   * @param hfileName HFile name
   * @return number of blocks evicted
   */
  @Override
  public int evictBlocksByHfileName(String hfileName) {
    int evicted = 0;
    for (BlockCacheKey key : cache.asMap().keySet()) {
      if (key.getHfileName().equals(hfileName) && evictBlock(key)) {
        evicted++;
      }
    }
    return evicted;
  }

  /**
   * Returns cache access and eviction statistics.
   * @return cache statistics
   */
  @Override
  public CacheStats getStats() {
    return stats;
  }

  /**
   * Shuts down the statistics executor and detaches the eviction listener.
   * <p>
   * Resident heap-backed blocks are not explicitly evicted to avoid an expensive full-cache
   * traversal during RegionServer shutdown. The externally supplied Caffeine executor is not shut
   * down.
   * </p>
   */
  @Override
  public void shutdown() {
    evictionListener = null;
    statsThreadPool.shutdown();
  }

  /**
   * Returns an iterator over the cached blocks.
   * @return cached block iterator
   */
  @Override
  public Iterator<CachedBlock> iterator() {
    long now = System.nanoTime();

    return cache.asMap().keySet().stream().<CachedBlock> map(key -> {
      Cacheable value = getBlock(key, false, false, false);
      if (value == null) {
        return null;
      }
      try {
        return new CachedBlockView(key, value, now);
      } finally {
        value.release();
      }
    }).filter(Objects::nonNull).iterator();
  }

  /**
   * Returns an iterable view over cached blocks.
   * @return optional containing this cache as a cached-block iterable
   */
  @Override
  public Optional<Iterable<CachedBlock>> asCachedBlockIterable() {
    return Optional.of(this);
  }

  /**
   * Logs current TinyLFU cache size and access statistics.
   */
  private void logStats() {
    LOG.info("totalSize=" + StringUtils.byteDesc(heapSize()) + ", " + "freeSize="
      + StringUtils.byteDesc(getFreeSize()) + ", " + "max=" + StringUtils.byteDesc(getMaxSize())
      + ", " + "blockCount=" + getBlockCount() + ", " + "accesses=" + stats.getRequestCount() + ", "
      + "hits=" + stats.getHitCount() + ", " + "hitRatio="
      + (stats.getHitCount() == 0 ? "0," : StringUtils.formatPercent(stats.getHitRatio(), 2) + ", ")
      + "cachingAccesses=" + stats.getRequestCachingCount() + ", " + "cachingHits="
      + stats.getHitCachingCount() + ", " + "cachingHitsRatio="
      + (stats.getHitCachingCount() == 0
        ? "0,"
        : (StringUtils.formatPercent(stats.getHitCachingRatio(), 2) + ", "))
      + "evictions=" + stats.getEvictionCount() + ", " + "evicted=" + stats.getEvictedCount());
  }

  /**
   * Returns a diagnostic string describing this cache engine.
   * @return cache description
   */
  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this).add("blockCount", getBlockCount())
      .add("currentSize", getCurrentSize()).add("freeSize", getFreeSize())
      .add("maxSize", getMaxSize()).add("heapSize", heapSize()).toString();
  }

  /**
   * Sets the listener that receives capacity-driven block eviction events.
   * @param listener eviction listener, or {@code null} to clear the current listener
   */
  @Override
  public void setEvictionListener(CacheEvictionListener listener) {
    this.evictionListener = listener;
  }

  /**
   * Processes Caffeine removal notifications and reports capacity-driven evictions to the topology
   * layer.
   * <p>
   * Caffeine may execute removal notifications asynchronously. The cache-owned reference is kept
   * alive until notification processing completes.
   * </p>
   */
  private final class EvictionListener implements RemovalListener<BlockCacheKey, Cacheable> {

    /**
     * Processes the removal of a cached block.
     * <p>
     * Capacity-driven removals generate eviction notifications. Replacements release the
     * cache-owned reference without generating an eviction notification. Explicit invalidations are
     * handled synchronously by {@link #evictBlock}.
     * </p>
     * @param key   block cache key
     * @param value removed block
     * @param cause removal cause
     */
    @Override
    public void onRemoval(BlockCacheKey key, Cacheable value, RemovalCause cause) {
      if (cause == RemovalCause.EXPLICIT) {
        // Explicit invalidation releases the reference in evictBlock().
        return;
      }

      try {
        if (cause.wasEvicted()) {
          recordEviction();

          CacheEvictionListener listener = evictionListener;
          if (listener != null) {
            listener.onEviction(TinyLfuCacheEngine.this, key, value);
          }
        }
      } finally {
        value.release();
      }
    }
  }

  /**
   * Records a capacity-driven eviction.
   * <p>
   * The number of eviction operations and evicted blocks are identical because Caffeine reports
   * individual block evictions rather than eviction passes.
   * </p>
   */
  private void recordEviction() {
    // FIXME: Currently does not capture the insertion time.
    stats.evicted(Long.MAX_VALUE, true);
    stats.evict();
  }

  /**
   * Diagnostic view of a cached block.
   */
  private static final class CachedBlockView implements CachedBlock {

    private static final Comparator<CachedBlock> COMPARATOR =
      Comparator.comparing(CachedBlock::getFilename).thenComparing(CachedBlock::getOffset)
        .thenComparing(CachedBlock::getCachedTime);

    private final BlockCacheKey key;
    private final BlockType blockType;
    private final long size;
    private final long now;

    /**
     * Creates a diagnostic view of the specified cached block.
     * @param key   block cache key
     * @param value cached block
     * @param now   current time in nanoseconds
     */
    public CachedBlockView(BlockCacheKey key, Cacheable value, long now) {
      this.key = key;
      this.blockType = value.getBlockType();
      this.size = value.heapSize();
      this.now = now;
    }

    /**
     * Returns the diagnostic block priority.
     * <p>
     * TinyLFU does not maintain HBase block-priority categories.
     * </p>
     * @return block priority
     */
    @Override
    public BlockPriority getBlockPriority() {
      return BlockPriority.MEMORY;
    }

    /**
     * Returns the cached block type.
     * @return block type
     */
    @Override
    public BlockType getBlockType() {
      return blockType;
    }

    /**
     * Returns the block offset in its HFile.
     * @return block offset
     */
    @Override
    public long getOffset() {
      return key.getOffset();
    }

    /**
     * Returns the heap size of the cached block.
     * @return block size in bytes
     */
    @Override
    public long getSize() {
      return size;
    }

    /**
     * Returns the cached time of this block.
     * <p>
     * TinyLFU does not capture insertion time.
     * </p>
     */
    @Override
    public long getCachedTime() {
      return 0L;
    }

    /**
     * Returns the name of the HFile containing this block.
     * @return HFile name
     */
    @Override
    public String getFilename() {
      return key.getHfileName();
    }

    /**
     * Compares cached blocks by filename, offset, and cached time.
     * @param other cached block to compare
     * @return comparison result
     */
    @Override
    public int compareTo(CachedBlock other) {
      return COMPARATOR.compare(this, other);
    }

    /**
     * Returns whether another object represents the same cached block.
     * @param obj object to compare
     * @return {@code true} if the objects represent the same cached block
     */
    @Override
    public boolean equals(Object obj) {
      if (obj == this) {
        return true;
      } else if (!(obj instanceof CachedBlock)) {
        return false;
      }

      CachedBlock other = (CachedBlock) obj;
      return compareTo(other) == 0;
    }

    /**
     * Returns the hash code of the cached block key.
     * @return cached block hash code
     */
    @Override
    public int hashCode() {
      return key.hashCode();
    }

    /**
     * Returns a diagnostic string describing this cached block.
     * @return cached block description
     */
    @Override
    public String toString() {
      return BlockCacheUtil.toString(this, now);
    }
  }

  /**
   * Returns the current data size reported by this cache.
   * <p>
   * Preserves the legacy TinyLFU behavior of reporting the total weighted cache size without
   * distinguishing between block types.
   * </p>
   * @return current weighted cache size in bytes
   */
  @Override
  public long getCurrentDataSize() {
    return getCurrentSize();
  }

  /**
   * Returns the data block count reported by this cache.
   * <p>
   * Preserves the legacy TinyLFU behavior of reporting the total block count without distinguishing
   * between block types.
   * </p>
   * @return estimated cached block count
   */
  @Override
  public long getDataBlockCount() {
    return getBlockCount();
  }
}
