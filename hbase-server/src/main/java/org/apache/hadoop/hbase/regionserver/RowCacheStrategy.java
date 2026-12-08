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

import java.util.Map;

/**
 * Strategy interface for row-level caching used by {@link RowCache}.
 * <p>
 * This interface defines the contract for concrete row cache implementations (e.g., LRU, LFU).
 * Implementations are responsible for managing the in-memory storage of rows retrieved by Get
 * operations, applying eviction policies, tracking cache statistics, and enforcing size
 * constraints.
 * </p>
 * <p>
 * The {@code RowCacheStrategy} focuses solely on cache management concerns. It does not participate
 * in scanner creation or read-path control logic, which are handled by higher-level components.
 * </p>
 */
@org.apache.yetus.audience.InterfaceAudience.Private
public interface RowCacheStrategy {
  /**
   * Cache the specified row.
   * @param key   the key of the row to cache
   * @param value the cells of the row to cache
   */
  void cacheRow(RowCacheKey key, RowCells value);

  /**
   * Evict the specified row.
   * @param key the key of the row to evict
   */
  void evictRow(RowCacheKey key);

  /**
   * Evict the rows of the specified regions that were cached with row cache sequence numbers up to
   * the given ones. This is a heavy operation as it iterates the entire RowCache key set, so pass
   * all the regions to evict in one call.
   * @param maxRowCacheSeqNums the encoded names of the regions whose rows should be evicted, each
   *                           mapped to the largest row cache sequence number to evict
   */
  void evictRowsByRegions(Map<String, Long> maxRowCacheSeqNums);

  /**
   * Get the number of rows in the cache.
   * @return the number of rows in the cache
   */
  long getCount();

  /**
   * Get the number of rows evicted from the cache because the cache was full.
   * @return the number of rows evicted from the cache because the cache was full
   */
  long getEvictedRowCount();

  /**
   * Get the number of rows removed from the cache explicitly, by mutations of the rows, by closing
   * their regions or because their cells expired.
   * @return the number of rows removed from the cache explicitly
   */
  long getInvalidatedRowCount();

  /**
   * Get the maximum size of the cache in bytes.
   * @return the maximum size of the cache in bytes
   */
  long getMaxSize();

  /**
   * Get the specified row from the cache.
   * @param key     the key of the row to get
   * @param caching whether caching is enabled for this request
   * @return the cells of the row, or null if not found or caching is disabled
   */
  RowCells getRow(RowCacheKey key, boolean caching);

  /**
   * Get the current size of the cache in bytes.
   * @return the current size of the cache in bytes
   */
  long getSize();
}
