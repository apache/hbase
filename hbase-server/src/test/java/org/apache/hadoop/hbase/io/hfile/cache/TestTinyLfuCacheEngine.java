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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hbase.io.hfile.BlockCacheKey;
import org.apache.hadoop.hbase.io.hfile.BlockPriority;
import org.apache.hadoop.hbase.io.hfile.BlockType;
import org.apache.hadoop.hbase.io.hfile.CacheTestUtils;
import org.apache.hadoop.hbase.io.hfile.Cacheable;
import org.apache.hadoop.hbase.io.hfile.CacheableDeserializer;
import org.apache.hadoop.hbase.io.hfile.CachedBlock;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.ClassSize;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests the native concurrent W-TinyLFU cache engine.
 * <p>
 * Verifies cache insertion, lookup, eviction, scan resistance, dynamic resizing, reference
 * ownership, and capacity-driven eviction notifications.
 * </p>
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestTinyLfuCacheEngine {

  /**
   * Verifies basic insertion, lookup, duplicate insertion, memory accounting, and JSON diagnostics.
   */
  @Test
  public void testCacheSimple() throws Exception {
    long maxSize = 1000000;
    long blockSize = calculateBlockSize(maxSize, 101);

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      CachedItem[] blocks = generateRandomBlocks(100, blockSize);

      long expectedCacheSize = cache.heapSize();

      // Confirm empty.
      for (CachedItem block : blocks) {
        assertNull(cache.getBlock(block.cacheKey, true, false, true));
      }

      // Add blocks.
      for (CachedItem block : blocks) {
        cache.cacheBlock(block.cacheKey, block);
        expectedCacheSize += block.heapSize();
      }

      // Verify correctly calculated cache heap size.
      assertEquals(expectedCacheSize, cache.heapSize());

      // Check if all blocks are properly cached and retrieved.
      for (CachedItem block : blocks) {
        Cacheable buf = cache.getBlock(block.cacheKey, true, false, true);
        assertNotNull(buf);
        try {
          assertEquals(block.heapSize(), buf.heapSize());
        } finally {
          buf.release();
        }
      }

      // Re-add the same blocks and ensure nothing has changed.
      long expectedBlockCount = cache.getBlockCount();
      for (CachedItem block : blocks) {
        cache.cacheBlock(block.cacheKey, block);
      }

      assertEquals(expectedBlockCount, cache.getBlockCount(),
        "Cache should ignore cache requests for blocks already in cache");

      assertEquals(expectedCacheSize, cache.heapSize());

      // Check if all blocks are still properly cached and retrieved.
      for (CachedItem block : blocks) {
        Cacheable buf = cache.getBlock(block.cacheKey, true, false, true);
        assertNotNull(buf);
        try {
          assertEquals(block.heapSize(), buf.heapSize());
        } finally {
          buf.release();
        }
      }

      // Expect no evictions.
      assertEquals(0, cache.getStats().getEvictionCount());

      CacheTestUtils.testConvertToJSON(cache);
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies capacity-driven eviction when the cache exceeds its maximum size.
   */
  @Test
  public void testCacheEvictionSimple() throws Exception {
    long maxSize = 100000;
    long blockSize = calculateBlockSize(maxSize, 10);

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      CachedItem[] blocks = generateFixedBlocks(11, blockSize, "block");

      for (CachedItem block : blocks) {
        cache.cacheBlock(block.cacheKey, block);
      }

      // A single eviction should have occurred.
      assertEquals(1, cache.getStats().getEvictionCount());

      // The cache did not grow beyond its maximum capacity.
      assertTrue(cache.heapSize() < maxSize);

      // All blocks except one should remain in the cache.
      assertEquals(10, cache.getBlockCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that frequently accessed blocks survive sequential cache pollution.
   */
  @Test
  public void testScanResistance() throws Exception {
    long maxSize = 100000;
    long blockSize = calculateBlockSize(maxSize, 10);

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      CachedItem[] singleBlocks = generateFixedBlocks(20, blockSize, "single");
      CachedItem[] multiBlocks = generateFixedBlocks(5, blockSize, "multi");

      // Add five blocks from each group.
      for (int i = 0; i < 5; i++) {
        cache.cacheBlock(singleBlocks[i].cacheKey, singleBlocks[i]);
        cache.cacheBlock(multiBlocks[i].cacheKey, multiBlocks[i]);
      }

      // Increase access frequency of the multi-access blocks.
      for (int i = 0; i < 5; i++) {
        for (int j = 0; j < 10; j++) {
          CachedItem block = multiBlocks[i];
          Cacheable buf = cache.getBlock(block.cacheKey, true, false, true);
          assertNotNull(buf);
          buf.release();
        }
      }

      // Continue scanning by inserting single-access blocks.
      // Only single-access blocks should be evicted.
      for (int i = 5; i < 18; i++) {
        cache.cacheBlock(singleBlocks[i].cacheKey, singleBlocks[i]);
      }

      for (CachedItem block : multiBlocks) {
        assertTrue(cache.isAlreadyCached(block.cacheKey).orElseThrow());
      }

      assertEquals(10, cache.getBlockCount());
      assertEquals(13, cache.getStats().getEvictionCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that blocks exceeding the maximum allowed block size are rejected.
   */
  @Test
  public void testMaxBlockSize() throws Exception {
    long maxSize = 100000;
    long blockSize = calculateBlockSize(maxSize, 10);

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      CachedItem[] tooLong = generateFixedBlocks(10, 2 * blockSize, "long");
      CachedItem[] small = generateFixedBlocks(15, blockSize / 2, "small");

      for (CachedItem block : tooLong) {
        cache.cacheBlock(block.cacheKey, block);
      }

      for (CachedItem block : small) {
        cache.cacheBlock(block.cacheKey, block);
      }

      assertEquals(15, cache.getBlockCount());

      for (CachedItem block : small) {
        Cacheable buf = cache.getBlock(block.cacheKey, true, false, false);
        assertNotNull(buf);
        buf.release();
      }

      for (CachedItem block : tooLong) {
        assertNull(cache.getBlock(block.cacheKey, true, false, false));
      }

      assertEquals(10, cache.getStats().getFailedInserts());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that reducing the maximum cache size triggers capacity-driven eviction.
   */
  @Test
  public void testResizeBlockCache() throws Exception {
    long maxSize = 100000;
    long blockSize = calculateBlockSize(maxSize, 10);

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      CachedItem[] blocks = generateFixedBlocks(10, blockSize, "block");

      for (CachedItem block : blocks) {
        cache.cacheBlock(block.cacheKey, block);
      }

      assertEquals(10, cache.getBlockCount());
      assertEquals(0, cache.getStats().getEvictionCount());

      // Reduce the configured capacity by half.
      cache.setMaxSize(maxSize / 2);

      assertEquals(maxSize / 2, cache.getMaxSize());
      assertEquals(5, cache.getBlockCount());
      assertEquals(5, cache.getStats().getEvictedCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies configured capacity, current occupancy, free space, heap size, and cache engine
   * naming.
   */
  @Test
  public void testCacheSizeReporting() {
    long maxSize = 1024;
    long blockSize = 128;

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(maxSize, blockSize, blockSize, Runnable::run);

    try {
      assertEquals("TinyLfuCacheEngine", cache.getName());

      assertEquals(maxSize, cache.getMaxSize());
      assertEquals(maxSize, cache.size());
      assertEquals(maxSize, cache.getFreeSize());
      assertEquals(0, cache.getCurrentSize());
      assertEquals(0, cache.heapSize());
      assertEquals(0, cache.getBlockCount());

      CachedItem block = new CachedItem("block", (int) blockSize);
      cache.cacheBlock(block.cacheKey, block);

      assertEquals(maxSize, cache.getMaxSize());
      assertEquals(maxSize, cache.size());
      assertEquals(block.heapSize(), cache.getCurrentSize());
      assertEquals(block.heapSize(), cache.getCurrentDataSize());
      assertEquals(block.heapSize(), cache.heapSize());
      assertEquals(maxSize - block.heapSize(), cache.getFreeSize());
      assertEquals(1, cache.getBlockCount());
      assertEquals(1, cache.getDataBlockCount());

      assertTrue(cache.evictBlock(block.cacheKey));

      assertEquals(0, cache.getCurrentSize());
      assertEquals(0, cache.getBlockCount());
      assertEquals(maxSize, cache.getFreeSize());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies local cache membership reporting.
   */
  @Test
  public void testIsAlreadyCached() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      CachedItem block = new CachedItem("block", 128);

      assertFalse(cache.isAlreadyCached(block.cacheKey).orElseThrow());

      cache.cacheBlock(block.cacheKey, block);

      assertTrue(cache.isAlreadyCached(block.cacheKey).orElseThrow());

      assertTrue(cache.evictBlock(block.cacheKey));

      assertFalse(cache.isAlreadyCached(block.cacheKey).orElseThrow());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies the native cached-block diagnostic iterable.
   */
  @Test
  public void testCachedBlockIterable() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      CachedItem block = new CachedItem("block", 128);
      cache.cacheBlock(block.cacheKey, block);

      Iterable<CachedBlock> iterable = cache.asCachedBlockIterable().orElseThrow();
      Iterator<CachedBlock> iterator = iterable.iterator();

      assertTrue(iterator.hasNext());

      CachedBlock cachedBlock = iterator.next();

      assertEquals(block.cacheKey.getHfileName(), cachedBlock.getFilename());
      assertEquals(block.cacheKey.getOffset(), cachedBlock.getOffset());
      assertEquals(block.heapSize(), cachedBlock.getSize());
      assertEquals(BlockType.DATA, cachedBlock.getBlockType());
      assertEquals(BlockPriority.MEMORY, cachedBlock.getBlockPriority());
      assertEquals(0, cachedBlock.getCachedTime());

      assertFalse(iterator.hasNext());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that insertion acquires a cache-owned reference and that lookup acquires an additional
   * reference owned by the caller.
   */
  @Test
  public void testReferenceCountingOnInsertionAndLookup() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      assertEquals(1, block.refCnt());

      cache.cacheBlock(block.cacheKey, block);

      assertEquals(2, block.refCnt());

      Cacheable result = cache.getBlock(block.cacheKey, true, false, true);

      assertSame(block, result);
      assertEquals(3, block.refCnt());

      result.release();

      assertEquals(2, block.refCnt());

      assertTrue(cache.evictBlock(block.cacheKey));
      assertEquals(1, block.refCnt());

      assertTrue(block.release());
      assertEquals(0, block.refCnt());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that repeated insertion of the same block instance under the same key does not acquire
   * additional cache-owned references.
   */
  @Test
  public void testReferenceCountingOnRepeatedInsertion() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      cache.cacheBlock(block.cacheKey, block);

      assertEquals(2, block.refCnt());

      for (int i = 0; i < 10; i++) {
        cache.cacheBlock(block.cacheKey, block);
        assertEquals(2, block.refCnt());
      }

      assertEquals(1, cache.getBlockCount());
      assertEquals(block.heapSize(), cache.getCurrentSize());

      assertTrue(cache.evictBlock(block.cacheKey));
      assertEquals(1, block.refCnt());

      assertTrue(block.release());
      assertEquals(0, block.refCnt());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that replacement releases the cache-owned reference to the old block without
   * generating a capacity-driven eviction notification.
   */
  @Test
  public void testReferenceCountingOnReplacement() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      CacheEvictionListener listener = mock(CacheEvictionListener.class);
      cache.setEvictionListener(listener);

      ReferenceCountedCachedItem original = new ReferenceCountedCachedItem("block", 64);
      ReferenceCountedCachedItem replacement = new ReferenceCountedCachedItem("block", 128);

      cache.cacheBlock(original.cacheKey, original);

      assertEquals(2, original.refCnt());

      // Release the caller-owned reference. Only the cache owns the original.
      original.release();
      assertEquals(1, original.refCnt());

      cache.cacheBlock(original.cacheKey, replacement);

      cache.cache.cleanUp();

      assertEquals(0, original.refCnt());
      assertEquals(2, replacement.refCnt());
      assertEquals(1, cache.getBlockCount());
      assertEquals(replacement.heapSize(), cache.getCurrentSize());

      Cacheable result = cache.getBlock(original.cacheKey, true, false, true);

      assertSame(replacement, result);
      result.release();

      assertEquals(2, replacement.refCnt());

      assertTrue(cache.evictBlock(original.cacheKey));
      assertEquals(1, replacement.refCnt());

      assertTrue(replacement.release());
      assertEquals(0, replacement.refCnt());

      assertEquals(0, cache.getStats().getEvictionCount());
      verifyNoInteractions(listener);
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that explicit eviction releases the cache-owned reference exactly once and does not
   * generate a capacity-driven eviction notification.
   */
  @Test
  public void testReferenceCountingOnExplicitEviction() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      CacheEvictionListener listener = mock(CacheEvictionListener.class);
      cache.setEvictionListener(listener);

      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      cache.cacheBlock(block.cacheKey, block);

      assertEquals(2, block.refCnt());

      block.release();

      assertEquals(1, block.refCnt());

      assertTrue(cache.evictBlock(block.cacheKey));

      assertEquals(0, block.refCnt());

      // Repeated invalidation must not release the block again.
      assertFalse(cache.evictBlock(block.cacheKey));

      assertEquals(0, block.refCnt());
      assertEquals(0, cache.getBlockCount());
      assertEquals(0, cache.getStats().getEvictionCount());

      verifyNoInteractions(listener);
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that a block rejected because of its size does not acquire a cache-owned reference.
   */
  @Test
  public void testReferenceCountingOnRejectedInsertion() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 256);

      assertEquals(1, block.refCnt());

      cache.cacheBlock(block.cacheKey, block);

      assertEquals(1, block.refCnt());
      assertEquals(0, cache.getBlockCount());
      assertEquals(1, cache.getStats().getFailedInserts());

      assertTrue(block.release());
      assertEquals(0, block.refCnt());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that an automatic eviction caused by insertion releases the cache-owned reference to
   * the evicted block.
   */
  @Test
  public void testReferenceCountingOnCapacityEviction() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(128, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem first = new ReferenceCountedCachedItem("first", 128);
      ReferenceCountedCachedItem second = new ReferenceCountedCachedItem("second", 128);

      cache.cacheBlock(first.cacheKey, first);
      first.release();

      cache.cacheBlock(second.cacheKey, second);
      second.release();

      cache.cache.cleanUp();

      assertEquals(1, cache.getBlockCount());
      assertEquals(1, cache.getStats().getEvictedCount());

      // The evicted block must have no remaining references.
      // The resident block must have exactly one cache-owned reference.
      for (ReferenceCountedCachedItem block : new ReferenceCountedCachedItem[] { first, second }) {
        boolean cached = cache.isAlreadyCached(block.cacheKey).orElseThrow();

        assertEquals(cached ? 1 : 0, block.refCnt());

        if (cached) {
          assertTrue(cache.evictBlock(block.cacheKey));
          assertEquals(0, block.refCnt());
        }
      }

      assertEquals(0, cache.getBlockCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that a capacity-driven eviction notifies the registered listener while the evicted
   * block is still valid.
   */
  @Test
  public void testBlockRemainsValidDuringEvictionNotification() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      AtomicInteger referenceCountAtEviction = new AtomicInteger(-1);

      CacheEvictionListener listener = mock(CacheEvictionListener.class);

      doAnswer(invocation -> {
        referenceCountAtEviction.set(block.refCnt());
        return null;
      }).when(listener).onEviction(cache, block.cacheKey, block);

      cache.setEvictionListener(listener);

      cache.cacheBlock(block.cacheKey, block);

      // Leave only the cache-owned reference.
      block.release();

      assertEquals(1, block.refCnt());

      // Force capacity-driven eviction.
      cache.setMaxSize(0);
      cache.cache.cleanUp();

      verify(listener).onEviction(cache, block.cacheKey, block);

      assertEquals(1, referenceCountAtEviction.get());
      assertEquals(0, block.refCnt());
      assertEquals(0, cache.getBlockCount());
      assertEquals(1, cache.getStats().getEvictedCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that the cache-owned reference remains valid while a Caffeine eviction notification is
   * pending asynchronous execution.
   * <p>
   * A manually controlled executor makes the notification timing deterministic.
   * </p>
   */
  @Test
  public void testReferenceCountingOnAsyncEviction() {
    Queue<Runnable> tasks = new ArrayDeque<>();

    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, tasks::add);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      AtomicInteger referenceCountAtEviction = new AtomicInteger(-1);

      CacheEvictionListener listener = mock(CacheEvictionListener.class);

      doAnswer(invocation -> {
        referenceCountAtEviction.set(block.refCnt());
        return null;
      }).when(listener).onEviction(cache, block.cacheKey, block);

      cache.setEvictionListener(listener);

      cache.cacheBlock(block.cacheKey, block);

      runPendingTasks(tasks);

      block.release();

      assertEquals(1, block.refCnt());

      // Remove the block from the cache without executing the queued notification.
      cache.setMaxSize(0);
      cache.cache.cleanUp();

      assertFalse(cache.isAlreadyCached(block.cacheKey).orElseThrow());

      // The removed block must remain valid until notification completes.
      assertEquals(1, block.refCnt());
      assertEquals(-1, referenceCountAtEviction.get());
      verifyNoInteractions(listener);

      runPendingTasks(tasks);

      verify(listener).onEviction(cache, block.cacheKey, block);

      assertEquals(1, referenceCountAtEviction.get());
      assertEquals(0, block.refCnt());
      assertEquals(0, cache.getBlockCount());
      assertEquals(1, cache.getStats().getEvictedCount());
    } finally {
      runPendingTasks(tasks);
      cache.shutdown();
    }
  }

  /**
   * Verifies that the cache-owned reference is released even when the registered eviction listener
   * throws an exception.
   */
  @Test
  public void testReferenceReleasedWhenEvictionListenerThrows() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      ReferenceCountedCachedItem block = new ReferenceCountedCachedItem("block", 128);

      CacheEvictionListener listener = mock(CacheEvictionListener.class);

      doThrow(new IllegalStateException("Test eviction listener failure")).when(listener)
        .onEviction(cache, block.cacheKey, block);

      cache.setEvictionListener(listener);

      cache.cacheBlock(block.cacheKey, block);

      block.release();

      assertEquals(1, block.refCnt());

      cache.setMaxSize(0);
      cache.cache.cleanUp();

      verify(listener).onEviction(cache, block.cacheKey, block);

      assertEquals(0, block.refCnt());
      assertEquals(0, cache.getBlockCount());
      assertEquals(1, cache.getStats().getEvictedCount());
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Verifies that HFile invalidation releases all matching cache-owned references without notifying
   * the capacity eviction listener.
   */
  @Test
  public void testReferenceCountingOnHFileEviction() {
    TinyLfuCacheEngine cache = new TinyLfuCacheEngine(1024, 128, 128, Runnable::run);

    try {
      CacheEvictionListener listener = mock(CacheEvictionListener.class);
      cache.setEvictionListener(listener);

      ReferenceCountedCachedItem first = new ReferenceCountedCachedItem("file", 0, 128);
      ReferenceCountedCachedItem second = new ReferenceCountedCachedItem("file", 128, 128);
      ReferenceCountedCachedItem unrelated = new ReferenceCountedCachedItem("other", 0, 128);

      cache.cacheBlock(first.cacheKey, first);
      cache.cacheBlock(second.cacheKey, second);
      cache.cacheBlock(unrelated.cacheKey, unrelated);

      first.release();
      second.release();
      unrelated.release();

      assertEquals(3, cache.getBlockCount());

      assertEquals(2, cache.evictBlocksByHfileName("file"));

      assertEquals(0, first.refCnt());
      assertEquals(0, second.refCnt());
      assertEquals(1, unrelated.refCnt());

      assertEquals(1, cache.getBlockCount());
      assertTrue(cache.isAlreadyCached(unrelated.cacheKey).orElseThrow());

      assertEquals(0, cache.evictBlocksByHfileName("file"));

      assertTrue(cache.evictBlock(unrelated.cacheKey));
      assertEquals(0, unrelated.refCnt());

      assertEquals(0, cache.getBlockCount());

      verifyNoInteractions(listener);
    } finally {
      cache.shutdown();
    }
  }

  /**
   * Executes all pending tasks submitted to the manually controlled executor.
   * @param tasks pending executor tasks
   */
  private static void runPendingTasks(Queue<Runnable> tasks) {
    Runnable task;
    while ((task = tasks.poll()) != null) {
      task.run();
    }
  }

  /**
   * Generates a specified number of equally sized cacheable blocks.
   * @param numBlocks number of blocks to generate
   * @param size      block size in bytes
   * @param pfx       block name prefix
   * @return generated blocks
   */
  private CachedItem[] generateFixedBlocks(int numBlocks, int size, String pfx) {
    CachedItem[] blocks = new CachedItem[numBlocks];

    for (int i = 0; i < numBlocks; i++) {
      blocks[i] = new CachedItem(pfx + i, size);
    }

    return blocks;
  }

  /**
   * Generates a specified number of equally sized cacheable blocks.
   * @param numBlocks number of blocks to generate
   * @param size      block size in bytes
   * @param pfx       block name prefix
   * @return generated blocks
   */
  private CachedItem[] generateFixedBlocks(int numBlocks, long size, String pfx) {
    return generateFixedBlocks(numBlocks, (int) size, pfx);
  }

  /**
   * Generates cacheable blocks with randomly selected sizes.
   * @param numBlocks number of blocks to generate
   * @param maxSize   maximum individual block size
   * @return generated blocks
   */
  private CachedItem[] generateRandomBlocks(int numBlocks, long maxSize) {
    CachedItem[] blocks = new CachedItem[numBlocks];

    Random rand = ThreadLocalRandom.current();

    for (int i = 0; i < numBlocks; i++) {
      blocks[i] = new CachedItem("block" + i, rand.nextInt((int) maxSize) + 1);
    }

    return blocks;
  }

  /**
   * Calculates a block size that allows the specified number of blocks to fit into the cache with a
   * small capacity margin.
   * @param maxSize   maximum cache size in bytes
   * @param numBlocks expected number of cached blocks
   * @return aligned block size in bytes
   */
  private long calculateBlockSize(long maxSize, int numBlocks) {
    return ClassSize.align((long) Math.floor((maxSize / numBlocks) * 0.99));
  }

  /**
   * Simple cacheable test object without reference-counting state.
   */
  private static class CachedItem implements Cacheable {

    final BlockCacheKey cacheKey;
    private final int size;

    /**
     * Creates a cacheable test block at offset zero.
     * @param blockName block name
     * @param size      block size in bytes
     */
    CachedItem(String blockName, int size) {
      this(blockName, 0, size);
    }

    /**
     * Creates a cacheable test block with the specified offset.
     * @param blockName block name
     * @param offset    block offset
     * @param size      block size in bytes
     */
    CachedItem(String blockName, long offset, int size) {
      this.cacheKey = new BlockCacheKey(blockName, offset);
      this.size = size;
    }

    /**
     * Returns the aligned heap size of this block.
     * @return heap size in bytes
     */
    @Override
    public long heapSize() {
      return ClassSize.align(size);
    }

    /**
     * Returns the serialized length of this test block.
     * @return zero because serialization is not supported
     */
    @Override
    public int getSerializedLength() {
      return 0;
    }

    /**
     * Returns the deserializer associated with this block.
     * @return {@code null} because deserialization is not supported
     */
    @Override
    public CacheableDeserializer<Cacheable> getDeserializer() {
      return null;
    }

    /**
     * Returns the type of this test block.
     * @return data block type
     */
    @Override
    public BlockType getBlockType() {
      return BlockType.DATA;
    }

    /**
     * Serializes this test block.
     * @param destination              destination buffer
     * @param includeNextBlockMetadata whether next-block metadata should be included
     */
    @Override
    public void serialize(ByteBuffer destination, boolean includeNextBlockMetadata) {
    }
  }

  /**
   * Cacheable test object with explicit reference-counting state.
   * <p>
   * Each instance initially owns one caller reference. Attempts to retain a released block or
   * release a block more than once are rejected.
   * </p>
   */
  private static final class ReferenceCountedCachedItem extends CachedItem {

    private final AtomicInteger references = new AtomicInteger(1);

    /**
     * Creates a reference-counted block at offset zero.
     * @param blockName block name
     * @param size      block size in bytes
     */
    ReferenceCountedCachedItem(String blockName, int size) {
      super(blockName, size);
    }

    /**
     * Creates a reference-counted block with the specified offset.
     * @param blockName block name
     * @param offset    block offset
     * @param size      block size in bytes
     */
    ReferenceCountedCachedItem(String blockName, long offset, int size) {
      super(blockName, offset, size);
    }

    /**
     * Returns the current reference count.
     * @return current reference count
     */
    @Override
    public int refCnt() {
      return references.get();
    }

    /**
     * Acquires an additional reference to this block.
     * @return this block
     * @throws IllegalStateException if the block has already been released
     */
    @Override
    public Cacheable retain() {
      references.updateAndGet(current -> {
        if (current <= 0) {
          throw new IllegalStateException("Attempt to retain a released block");
        }
        return current + 1;
      });

      return this;
    }

    /**
     * Releases a reference to this block.
     * @return {@code true} if the final reference was released
     * @throws IllegalStateException if the block has already been released
     */
    @Override
    public boolean release() {
      int remaining = references.updateAndGet(current -> {
        if (current <= 0) {
          throw new IllegalStateException("Attempt to release a released block");
        }
        return current - 1;
      });

      return remaining == 0;
    }
  }
}
