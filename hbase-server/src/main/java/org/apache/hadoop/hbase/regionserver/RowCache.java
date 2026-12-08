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

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.ReflectionUtils;
import org.apache.hadoop.hbase.util.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * Facade for row-level caching in the RegionServer.
 * <p>
 * {@code RowCache} coordinates cache access for Get operations and enforces cache consistency
 * during mutations. It delegates actual storage and eviction policy decisions (e.g., LRU, LFU) to a
 * {@link RowCacheStrategy} implementation.
 * </p>
 * <p>
 * This class is responsible for:
 * <ul>
 * <li>Determining whether row cache is enabled for a region</li>
 * <li>Attempting cache lookups before falling back to the normal read path</li>
 * <li>Populating the cache after successful reads</li>
 * <li>Evicting affected rows on mutations to maintain correctness</li>
 * </ul>
 * <p>
 * {@code RowCache} does not implement caching policy or storage directly; those concerns are
 * encapsulated by {@code RowCacheStrategy}.
 * </p>
 */
@org.apache.yetus.audience.InterfaceAudience.Private
public class RowCache {
  private static final Logger LOG = LoggerFactory.getLogger(RowCache.class);

  /**
   * A barrier that prevents the row cache from being populated during row mutations. It is
   * implemented as a counter to address issues that arise when the same row is mutated
   * concurrently. Keyed by the row regardless of the row cache sequence number, so that a mutation
   * still blocks the row after the sequence number of the region changes.
   */
  private final Map<RowKey, AtomicInteger> rowLevelBarrierMap = new ConcurrentHashMap<>();
  /**
   * Tokens of Gets that are reading rows to populate the row cache. A mutation removes the token of
   * the row, so that a Get which read the row before the mutation does not cache the stale row.
   * Registering a token, removing it for a mutation and consuming it for caching run inside
   * {@code compute} of {@link #rowLevelBarrierMap} for the same key, so they do not interleave.
   */
  private final Map<RowKey, LoadToken> loadTokenMap = new ConcurrentHashMap<>();
  /**
   * Source of the row cache sequence numbers of the regions on this region server. A region takes a
   * new number whenever it opens, and whenever a bulk load or a refresh changes the store files it
   * reads, so the number is unique across the lifetimes of a region, unlike the open sequence
   * number.
   */
  private final AtomicLong rowCacheSeqNumGenerator = new AtomicLong();
  /**
   * Regions closed with row.cache.evictOnClose whose rows are not evicted yet, each mapped to its
   * row cache sequence number at the close. Evicting the rows of a region iterates the whole row
   * cache, so a region close does not wait for it, and one pass evicts the rows of all the regions
   * closed before it runs. HBASE-30629
   */
  private final Map<String, Long> regionsToEvict = new ConcurrentHashMap<>();
  private final AtomicBoolean regionEvictionScheduled = new AtomicBoolean();
  private final Executor regionEvictionExecutor;

  /**
   * A row may take at most 1/MAX_ROW_SIZE_DIVISOR of the row cache. A row is cloned before it is
   * cached, so a row larger than the cache would be cloned on every miss and evicted right away.
   * The eviction policy also ignores sizes, so a large row could evict many small rows at once.
   */
  public static final int MAX_ROW_SIZE_DIVISOR = 100;
  /**
   * The minimum interval between the logs about rows too large for the row cache. A row that is too
   * large is never cached, so every Get of the row would log if the logs were not limited.
   */
  static final long TOO_LARGE_ROW_LOG_INTERVAL_MS = 60_000;

  private final boolean enabledByConf;
  private final RowCacheStrategy rowCacheStrategy;
  // A Get that finds a row whose cell has expired reads the region, so it is counted as a miss
  private final LongAdder hitCount = new LongAdder();
  private final LongAdder missCount = new LongAdder();
  private final LongAdder uncacheableGetCount = new LongAdder();
  private final long maxRowSize;
  private final LongAdder tooLargeRowCount = new LongAdder();
  private final AtomicLong nextTooLargeRowLogTime = new AtomicLong();
  private volatile long tooLargeRowCountAtLastLog;

  /**
   * A row of a region, without the row cache sequence number.
   */
  private static final class RowKey {
    private final String encodedRegionName;
    private final byte[] row;
    private final int hash;

    RowKey(RowCacheKey key) {
      this.encodedRegionName = key.getEncodedRegionName();
      this.row = key.getRowKey();
      this.hash = 31 * encodedRegionName.hashCode() + Arrays.hashCode(row);
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof RowKey other)) {
        return false;
      }
      return encodedRegionName.equals(other.encodedRegionName) && Arrays.equals(row, other.row);
    }

    @Override
    public int hashCode() {
      return hash;
    }
  }

  /**
   * A Get that is reading a row to populate the row cache. Tokens are compared by identity, so that
   * a Get removes only its own token. It carries the key of the row for the later steps of the Get.
   */
  static final class LoadToken {
    private final RowKey rowKey;

    private LoadToken(RowKey rowKey) {
      this.rowKey = rowKey;
    }
  }

  @FunctionalInterface
  interface RowOperation<R> {
    R execute() throws IOException;
  }

  <R> R execute(RowOperation<R> operation) throws IOException {
    return operation.execute();
  }

  RowCache(Configuration conf) {
    this(conf, newRegionEvictionExecutor());
  }

  RowCache(Configuration conf, Executor regionEvictionExecutor) {
    this.regionEvictionExecutor = regionEvictionExecutor;
    enabledByConf =
      conf.getFloat(HConstants.ROW_CACHE_SIZE_KEY, HConstants.ROW_CACHE_SIZE_DEFAULT) > 0;
    Class<? extends RowCacheStrategy> strategyClass =
      conf.getClass(HConstants.ROW_CACHE_STRATEGY_CLASS_KEY, TinyLfuRowCacheStrategy.class,
        RowCacheStrategy.class);
    rowCacheStrategy = ReflectionUtils.newInstance(strategyClass, conf);
    maxRowSize = rowCacheStrategy.getMaxSize() / MAX_ROW_SIZE_DIVISOR;
  }

  /**
   * Returns the executor of the passes that evict the rows of closed regions. Its single thread
   * starts when a region closes and stops after it has been idle for a minute.
   */
  private static Executor newRegionEvictionExecutor() {
    return new ThreadPoolExecutor(0, 1, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
      new ThreadFactoryBuilder().setNameFormat("RowCacheRegionEviction-%d").setDaemon(true)
        .setUncaughtExceptionHandler(Threads.LOGGING_EXCEPTION_HANDLER).build());
  }

  /**
   * Prepares a mutation of a row: creates the row level barrier and evicts the row. The caller must
   * pass the returned key to {@link #removeRowLevelBarrier(RowCacheKey)} after the mutation.
   * @return the cache key of the row, or null if the row cache does not apply to the region
   */
  RowCacheKey startRowMutation(HRegion region, byte[] row) {
    if (!enabledByConf || !region.isRowCacheEnabled()) {
      return null;
    }
    RowCacheKey key = new RowCacheKey(region, row);
    startRowMutation(key);
    return key;
  }

  private void startRowMutation(RowCacheKey key) {
    // Creates a barrier that prevents the row cache from being populated for this row
    // during mutation. Reads for the row can instead be served from HFiles or the block cache.
    createRowLevelBarrier(key);

    // After creating the barrier, evict the existing row cache for this row,
    // as it becomes invalid after the mutation
    evictRow(key);
  }

  /**
   * Remove the barrier after mutation to allow the row cache to be populated again
   * @param key the cache key of the row
   */
  void removeRowLevelBarrier(RowCacheKey key) {
    rowLevelBarrierMap.computeIfPresent(new RowKey(key), (k, counter) -> {
      int remaining = counter.decrementAndGet();
      return (remaining <= 0) ? null : counter;
    });
  }

  /**
   * Creates a barrier to prevent the row cache from being populated for this row during mutation
   * @param key the cache key of the row
   */
  void createRowLevelBarrier(RowCacheKey key) {
    rowLevelBarrierMap.compute(new RowKey(key), (k, counter) -> {
      loadTokenMap.remove(k);
      return incrementBarrier(k, counter);
    });
  }

  /**
   * Increments a barrier counter. It must run inside {@code compute} so that a concurrent removal
   * cannot drop the counter from the map between the lookup and the increment.
   */
  private static <K> AtomicInteger incrementBarrier(K key, AtomicInteger counter) {
    if (counter == null) {
      return new AtomicInteger(1);
    }
    counter.incrementAndGet();
    return counter;
  }

  <R> R mutateWithRowCacheBarrier(HRegion region, List<Mutation> mutations,
    RowOperation<R> operation) throws IOException {
    if (!enabledByConf || !region.isRowCacheEnabled()) {
      return operation.execute();
    }

    Set<RowCacheKey> rowCacheKeys = new HashSet<>(mutations.size());
    try {
      mutations.forEach(mutation -> rowCacheKeys.add(new RowCacheKey(region, mutation.getRow())));
      rowCacheKeys.forEach(this::startRowMutation);

      return execute(operation);
    } finally {
      // Remove the barrier after mutation to allow the row cache to be populated again
      rowCacheKeys.forEach(this::removeRowLevelBarrier);
    }
  }

  void evictRow(RowCacheKey key) {
    rowCacheStrategy.evictRow(key);
  }

  /**
   * Evicts the rows of a closing region in the background. Rows that the region caches after it
   * opens again on this region server have larger row cache sequence numbers and stay cached.
   */
  void evictRowsByRegion(HRegion region) {
    regionsToEvict.merge(region.getRegionInfo().getEncodedName(), region.getRowCacheSeqNum(),
      Math::max);
    if (regionEvictionScheduled.compareAndSet(false, true)) {
      regionEvictionExecutor.execute(this::evictRowsOfClosedRegions);
    }
  }

  private void evictRowsOfClosedRegions() {
    // Cleared before taking the regions, so that a region added after this point schedules another
    // pass if this pass does not take it
    regionEvictionScheduled.set(false);
    Map<String, Long> regions = new HashMap<>();
    for (String encodedRegionName : regionsToEvict.keySet()) {
      Long rowCacheSeqNum = regionsToEvict.remove(encodedRegionName);
      if (rowCacheSeqNum != null) {
        regions.put(encodedRegionName, rowCacheSeqNum);
      }
    }
    if (!regions.isEmpty()) {
      rowCacheStrategy.evictRowsByRegions(regions);
    }
  }

  /**
   * Returns whether the row cache applies to the region, that is, whether both the region server
   * and the table enable it.
   */
  boolean isEnabledFor(Region region) {
    return enabledByConf && region.isRowCacheEnabled();
  }

  void countUncacheableGet() {
    uncacheableGetCount.increment();
  }

  // @formatter:off
  /**
   * Row cache is only enabled when the following conditions are met:
   *  - Row cache is enabled at the table level.
   *  - Cache blocks is enabled in the get request.
   *  - A Get object cannot be distinguished from others except by its row key.
   *    So we check equality for the following:
   *    - filter
   *    - retrieving cells
   *    - TTL
   *    - attributes
   *    - CheckExistenceOnly
   *    - ColumnFamilyTimeRange
   *    - Consistency
   *    - MaxResultsPerColumnFamily
   *    - MaxVersions
   *    - ReplicaId
   *    - RowOffsetPerColumnFamily
   *    - TimeRange
   * @param get the Get request
   * @param region the Region
   * @return true if the row can be cached, false otherwise
   */
  // @formatter:on
  boolean canCacheRow(Get get, HRegion region) {
    return isEnabledFor(region) && get.getCacheBlocks() && get.getFilter() == null
      && isRetrieveAllCells(get, region) && region.isRowCacheDefaultTtl()
      && get.getAttributesMap().isEmpty() && !get.isCheckExistenceOnly()
      && get.getColumnFamilyTimeRange().isEmpty() && get.getConsistency() == Consistency.STRONG
      && get.getMaxResultsPerColumnFamily() == -1 && get.getMaxVersions() == 1
      && get.getReplicaId() == -1 && get.getRowOffsetPerColumnFamily() == 0
      && get.getTimeRange().isAllTime();
  }

  private static boolean isRetrieveAllCells(Get get, Region region) {
    if (region.getTableDescriptor().getColumnFamilyCount() != get.numFamilies()) {
      return false;
    }

    for (NavigableSet<byte[]> qualifiers : get.getFamilyMap().values()) {
      if (qualifiers != null) {
        return false;
      }
    }
    return true;
  }

  /**
   * Returns whether no column family of the table sets a TTL. The row cache does not cache rows of
   * such a table, since it does not expire the cached cells by the TTL of their column families.
   */
  static boolean isDefaultTtl(TableDescriptor tableDescriptor) {
    for (ColumnFamilyDescriptor cfd : tableDescriptor.getColumnFamilies()) {
      if (cfd.getTimeToLive() != ColumnFamilyDescriptorBuilder.DEFAULT_TTL) {
        return false;
      }
    }
    return true;
  }

  // For testing only
  public RowCells getRow(RowCacheKey key) {
    return getRow(key, true);
  }

  // For testing only
  RowCells getRow(RowCacheKey key, boolean caching) {
    return rowCacheStrategy.getRow(key, caching);
  }

  boolean tryGetFromCache(RowCacheKey key, Get get, List<Cell> results) {
    RowCells row = rowCacheStrategy.getRow(key, get.getCacheBlocks());

    if (row == null) {
      missCount.increment();
      return false;
    }

    if (row.isExpired(EnvironmentEdgeManager.currentTime())) {
      // A cell in the cached row has expired by its cell-level TTL. Drop the row from the cache
      // and treat this as a miss so the caller falls back to the normal read path.
      missCount.increment();
      evictRow(key);
      return false;
    }

    hitCount.increment();
    results.addAll(row.getCells());
    return true;
  }

  /**
   * Registers a Get that is about to read a row to populate the row cache. Call it before reading
   * the row, and call {@link #endLoad(LoadToken)} after the read regardless of its result.
   * @param key the cache key of the row
   * @return the token to pass to {@link #cache(List, RowCacheKey, LoadToken)}, or null if a
   *         mutation of the row is in progress or another Get is already loading the row
   */
  LoadToken startLoad(RowCacheKey key) {
    LoadToken token = new LoadToken(new RowKey(key));
    boolean[] registered = new boolean[1];
    rowLevelBarrierMap.compute(token.rowKey, (k, counter) -> {
      if (counter == null) {
        registered[0] = loadTokenMap.putIfAbsent(k, token) == null;
      }
      return counter;
    });
    return registered[0] ? token : null;
  }

  /**
   * Unregisters the Get registered by {@link #startLoad(RowCacheKey)}.
   * @param token the token returned by {@link #startLoad(RowCacheKey)}
   */
  void endLoad(LoadToken token) {
    if (token != null) {
      loadTokenMap.remove(token.rowKey, token);
    }
  }

  /**
   * Caches the row read by a Get. The row is cached only if no mutation of the row has started
   * since {@link #startLoad(RowCacheKey)} returned the token.
   * @param results the cells of the row
   * @param key     the cache key of the row
   * @param token   the token returned by {@link #startLoad(RowCacheKey)}
   */
  void cache(List<Cell> results, RowCacheKey key, LoadToken token) {
    if (token == null) {
      // A mutation of the row was in progress, or another Get is loading the row
      return;
    }
    if (results.isEmpty()) {
      // Nothing to cache; avoid creating an empty entry that would just be a cache hit returning
      // an empty row.
      return;
    }
    if (!fitsInCache(results)) {
      // Do not clone a row that is too large for the row cache
      tooLargeRowCount.increment();
      logTooLargeRow(key, results);
      return;
    }
    RowCells rowCells;
    try {
      rowCells = new RowCells(results);
    } catch (CloneNotSupportedException ignored) {
      // Not able to cache row cells, ignore
      return;
    }
    // The row cache is populated only when no row level barriers remain
    rowLevelBarrierMap.computeIfAbsent(token.rowKey, k -> {
      if (loadTokenMap.remove(k, token)) {
        rowCacheStrategy.cacheRow(key, rowCells);
      }
      return null;
    });
  }

  /**
   * Returns whether the serialized size of the cells is within the size limit of a cached row. The
   * size is computed before cloning the cells, so a row that is too large is not copied at all.
   */
  private boolean fitsInCache(List<Cell> cells) {
    long size = 0;
    for (Cell cell : cells) {
      size += cell.getSerializedSize();
      if (size > maxRowSize) {
        return false;
      }
    }
    return true;
  }

  /**
   * Logs the rows that were too large for the row cache, at most once in
   * {@link #TOO_LARGE_ROW_LOG_INTERVAL_MS}. Only the thread that moves the next log time logs.
   */
  private void logTooLargeRow(RowCacheKey key, List<Cell> cells) {
    long now = EnvironmentEdgeManager.currentTime();
    long next = nextTooLargeRowLogTime.get();
    if (
      now < next || !nextTooLargeRowLogTime.compareAndSet(next, now + TOO_LARGE_ROW_LOG_INTERVAL_MS)
    ) {
      return;
    }
    long count = tooLargeRowCount.sum();
    long skipped = count - tooLargeRowCountAtLastLog;
    tooLargeRowCountAtLastLog = count;
    long size = 0;
    for (Cell cell : cells) {
      size += cell.getSerializedSize();
    }
    LOG.warn(
      "Did not cache {} rows larger than {} bytes (1/{} of the row cache) since the last log;"
        + " the last one was {} bytes in region {}",
      skipped, maxRowSize, MAX_ROW_SIZE_DIVISOR, size, key.getEncodedRegionName());
  }

  /**
   * Returns the number of rows that were not cached because they were too large for the row cache.
   */
  public long getTooLargeRowCount() {
    return tooLargeRowCount.sum();
  }

  /**
   * Returns the largest serialized size of a row that the row cache caches.
   */
  public long getMaxRowSize() {
    return maxRowSize;
  }

  /**
   * Returns a row cache sequence number that no region on this region server has used.
   */
  long nextRowCacheSeqNum() {
    return rowCacheSeqNumGenerator.incrementAndGet();
  }

  void increaseRowCacheSeqNum(HRegion region) {
    region.setRowCacheSeqNum(nextRowCacheSeqNum());
  }

  /**
   * Runs an operation that changes the store files of a region outside mutations, such as a bulk
   * load or a refresh of the store files, so that the rows cached before the operation are not
   * served afterwards. The region does not use the row cache during the operation, since a Get
   * could cache a row read before the store files change for a Get that comes after.
   */
  <R> R invalidateRowCacheAround(HRegion region, RowOperation<R> operation) throws IOException {
    if (!enabledByConf || !region.isRowCacheEnabled()) {
      return operation.execute();
    }
    region.startRowCacheInvalidation();
    try {
      // We do not invalidate the entire row cache directly, as it contains a large number of
      // entries and takes a long time. Instead, we change rowCacheSeqNum, which is used when
      // constructing a RowCacheKey, thereby making the existing row cache entries stale.
      increaseRowCacheSeqNum(region);
      return execute(operation);
    } finally {
      // Change it again, so that no row cached under the number taken during the operation is
      // served afterwards
      increaseRowCacheSeqNum(region);
      region.endRowCacheInvalidation();
    }
  }

  /**
   * Returns whether the row cache is enabled on this region server, that is, whether row.cache.size
   * is greater than zero. A table must also enable the row cache for its rows to be cached.
   */
  public boolean isEnabled() {
    return enabledByConf;
  }

  public long getHitCount() {
    return hitCount.sum();
  }

  public long getMissCount() {
    return missCount.sum();
  }

  public long getSize() {
    return rowCacheStrategy.getSize();
  }

  public long getMaxSize() {
    return rowCacheStrategy.getMaxSize();
  }

  public long getCount() {
    return rowCacheStrategy.getCount();
  }

  public long getEvictedRowCount() {
    return rowCacheStrategy.getEvictedRowCount();
  }

  public long getInvalidatedRowCount() {
    return rowCacheStrategy.getInvalidatedRowCount();
  }

  /**
   * Returns the number of Gets that the row cache did not serve because of their conditions, such
   * as a filter or a subset of the columns, although their tables enable the row cache.
   */
  public long getUncacheableGetCount() {
    return uncacheableGetCount.sum();
  }

  // For testing only
  AtomicInteger getRowLevelBarrier(RowCacheKey key) {
    return rowLevelBarrierMap.get(new RowKey(key));
  }

}
