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

import java.util.Comparator;
import java.util.NavigableSet;
import java.util.concurrent.ConcurrentSkipListSet;
import org.apache.yetus.audience.InterfaceAudience;

/**
 * The keys of a block cache ordered by HFile name and offset, so that the blocks of one HFile can
 * be found without scanning the whole cache.
 * <p>
 * The index is kept next to the cache map and is not updated atomically with it. Callers add a key
 * before putting the block into the map and remove it after taking the block out of the map. With
 * that order a race can only leave a cached block missing from the index, never a key in the index
 * without a block, so the index does not grow beyond the cache. A block missing from the index is
 * not evicted by {@link #keysOf(String)} callers and stays until the cache evicts it for space.
 */
@InterfaceAudience.Private
final class HFileBlockKeyIndex {

  private final NavigableSet<BlockCacheKey> keys = new ConcurrentSkipListSet<>(
    Comparator.comparing(BlockCacheKey::getHfileName).thenComparingLong(BlockCacheKey::getOffset));

  void add(BlockCacheKey key) {
    keys.add(key);
  }

  void remove(BlockCacheKey key) {
    keys.remove(key);
  }

  /**
   * Returns a live view of the keys of the given HFile. It is safe to evict the returned keys from
   * the cache while iterating.
   */
  NavigableSet<BlockCacheKey> keysOf(String hfileName) {
    return keys.subSet(new BlockCacheKey(hfileName, Long.MIN_VALUE), true,
      new BlockCacheKey(hfileName, Long.MAX_VALUE), true);
  }

  void clear() {
    keys.clear();
  }

  int size() {
    return keys.size();
  }
}
