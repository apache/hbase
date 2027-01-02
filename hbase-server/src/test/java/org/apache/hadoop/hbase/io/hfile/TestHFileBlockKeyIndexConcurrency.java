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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Runs concurrent caching and eviction on the on-heap block caches and checks that their index by
 * HFile does not keep keys of blocks that are no longer cached. Such keys are never removed and
 * would grow the heap without bound.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileBlockKeyIndexConcurrency {

  private static final int THREADS = 8;
  private static final int OPS_PER_THREAD = 100_000;
  private static final int BLOCK_SIZE = 1024;
  // A cache with room for a tenth of the keys, so caching keeps evicting for space.
  private static final int FILES = 20;
  private static final int BLOCKS_PER_FILE = 50;
  private static final long MAX_SIZE = (long) FILES * BLOCKS_PER_FILE * BLOCK_SIZE / 10;

  @Test
  public void testLruBlockCacheEvictingForSpace() throws Exception {
    LruBlockCache cache = new LruBlockCache(MAX_SIZE, BLOCK_SIZE, false);
    runConcurrently(cache);
    assertEvictedForSpace(cache);
    assertNoStaleKeys(cache, cache::getIndexedKeyCount);
  }

  @Test
  public void testLruAdaptiveBlockCacheEvictingForSpace() throws Exception {
    LruAdaptiveBlockCache cache = new LruAdaptiveBlockCache(MAX_SIZE, BLOCK_SIZE, false);
    runConcurrently(cache);
    assertEvictedForSpace(cache);
    assertNoStaleKeys(cache, cache::getIndexedKeyCount);
  }

  @Test
  public void testTinyLfuBlockCacheEvictingForSpace() throws Exception {
    ExecutorService listenerExecutor = Executors.newFixedThreadPool(2);
    TinyLfuBlockCache cache = newTinyLfuBlockCache(listenerExecutor);
    runConcurrently(cache);
    awaitRemovalListener(cache, listenerExecutor);
    assertEvictedForSpace(cache);
    assertNoStaleKeys(cache, cache::getIndexedKeyCount);
  }

  /** Removal notifications run on the given executor, after the removal, as in a region server. */
  private static TinyLfuBlockCache newTinyLfuBlockCache(ExecutorService listenerExecutor) {
    return new TinyLfuBlockCache(MAX_SIZE, BLOCK_SIZE, BLOCK_SIZE, listenerExecutor);
  }

  private static void awaitRemovalListener(TinyLfuBlockCache cache,
    ExecutorService listenerExecutor) throws InterruptedException {
    cache.cache.cleanUp();
    listenerExecutor.shutdown();
    assertTrue(listenerExecutor.awaitTermination(30, TimeUnit.SECONDS));
  }

  private static String fileName(int i) {
    return "file" + i;
  }

  private static void runConcurrently(BlockCache cache) throws Exception {
    ExecutorService workers = Executors.newFixedThreadPool(THREADS);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < THREADS; t++) {
        futures.add(workers.submit(() -> {
          ThreadLocalRandom random = ThreadLocalRandom.current();
          for (int i = 0; i < OPS_PER_THREAD; i++) {
            String file = fileName(random.nextInt(FILES));
            BlockCacheKey key =
              new BlockCacheKey(file, (long) random.nextInt(BLOCKS_PER_FILE) * BLOCK_SIZE);
            int op = random.nextInt(100);
            if (op < 85) {
              cache.cacheBlock(key, new Block());
            } else if (op < 93) {
              cache.evictBlock(key);
            } else if (op < 94) {
              cache.evictBlocksByHfileName(file);
            } else {
              Cacheable block = cache.getBlock(key, true, false, true);
              if (block != null) {
                block.release();
              }
            }
          }
        }));
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      workers.shutdownNow();
    }
  }

  /** The stale keys looked for here come from evictions for space, so there must be plenty. */
  private static void assertEvictedForSpace(BlockCache cache) {
    long keys = (long) FILES * BLOCKS_PER_FILE;
    assertTrue(cache.getStats().getEvictedCount() > keys,
      "only " + cache.getStats().getEvictedCount() + " blocks evicted for space");
  }

  /**
   * Evicts every file through the index. A block left out of the index stays in the cache, which is
   * allowed, but a key left in the index after its file is evicted has no block behind it.
   */
  private static void assertNoStaleKeys(BlockCache cache, IndexedKeyCount indexedKeyCount) {
    assertTrue(indexedKeyCount.get() <= cache.getBlockCount(),
      "indexed keys " + indexedKeyCount.get() + " > cached blocks " + cache.getBlockCount());
    for (int f = 0; f < FILES; f++) {
      cache.evictBlocksByHfileName(fileName(f));
    }
    assertEquals(0, indexedKeyCount.get());
  }

  @FunctionalInterface
  private interface IndexedKeyCount {
    int get();
  }

  private static final class Block implements Cacheable {

    @Override
    public long heapSize() {
      return BLOCK_SIZE;
    }

    @Override
    public int getSerializedLength() {
      return 0;
    }

    @Override
    public CacheableDeserializer<Cacheable> getDeserializer() {
      return null;
    }

    @Override
    public void serialize(ByteBuffer destination, boolean includeNextBlockMetadata) {
    }

    @Override
    public BlockType getBlockType() {
      return BlockType.DATA;
    }
  }
}
