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
 * be found without scanning the whole cache. The order agrees with
 * {@link BlockCacheKey#equals(Object)}, which compares the same two fields.
 * <p>
 * The index is kept next to the cache map and is not updated atomically with it. Callers must not
 * leave a key in the index after its block has left the cache, so that the index does not grow
 * beyond the cache. They remove a key after taking its block out of the map, and add a key either
 * before putting its block into the map, or after it while holding a lock that keeps the block in
 * the map and only if it is still there. A race can then only leave a cached block missing from the
 * index. Such a block is not found by {@link #keysOf(String)} and stays until the cache evicts it
 * for space.
 */
@InterfaceAudience.Private
public final class HFileBlockKeyIndex {

  private final NavigableSet<BlockCacheKey> keys = new ConcurrentSkipListSet<>(
    Comparator.comparing(BlockCacheKey::getHfileName).thenComparingLong(BlockCacheKey::getOffset));

  public void add(BlockCacheKey key) {
    keys.add(key);
  }

  public void addAll(HFileBlockKeyIndex other) {
    keys.addAll(other.keys);
  }

  public void remove(BlockCacheKey key) {
    keys.remove(key);
  }

  public boolean contains(BlockCacheKey key) {
    return keys.contains(key);
  }

  /**
   * Returns the indexed key equal to the given one, or null. Keys are equal by HFile name and
   * offset only, so a lookup key built from those two can be used to get back the added instance
   * with its other fields, such as the region name.
   */
  public BlockCacheKey get(BlockCacheKey key) {
    BlockCacheKey stored = keys.ceiling(key);
    return stored != null && stored.equals(key) ? stored : null;
  }

  /**
   * Returns a live view of the keys of the given HFile. It is safe to evict the returned keys from
   * the cache while iterating.
   */
  public NavigableSet<BlockCacheKey> keysOf(String hfileName) {
    return keysOf(hfileName, Long.MIN_VALUE, Long.MAX_VALUE);
  }

  /**
   * Returns a live view of the keys of the given HFile whose offsets are between the given offsets,
   * both inclusive.
   */
  public NavigableSet<BlockCacheKey> keysOf(String hfileName, long fromOffset, long toOffset) {
    return keys.subSet(new BlockCacheKey(hfileName, fromOffset), true,
      new BlockCacheKey(hfileName, toOffset), true);
  }

  public void clear() {
    keys.clear();
  }

  public int size() {
    return keys.size();
  }

  public boolean isEmpty() {
    return keys.isEmpty();
  }
}
