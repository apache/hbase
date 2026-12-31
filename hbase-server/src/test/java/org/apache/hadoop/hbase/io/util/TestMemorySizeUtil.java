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
package org.apache.hadoop.hbase.io.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestMemorySizeUtil {

  private Configuration conf;

  @BeforeEach
  public void setup() {
    conf = new Configuration();
  }

  @Test
  public void testValidateRegionServerHeapMemoryAllocation() {
    // when memstore size + block cache size + default free heap min size == 1.0
    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.4f);
    conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.4f);
    assertEquals(HConstants.HBASE_CLUSTER_MINIMUM_MEMORY_THRESHOLD, 0.2f, 0.0f);
    MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf);

    // when memstore size + block cache size + default free heap min size > 1.0
    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.5f);
    assertThrows(RuntimeException.class,
      () -> MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf));

    // when free heap min size is set to 0, it should not throw an exception
    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.5f);
    conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.5f);
    conf.setLong(MemorySizeUtil.HBASE_REGION_SERVER_FREE_HEAP_MIN_MEMORY_SIZE_KEY, 0L);
    MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf);

    // when free heap min size is set to a negative value, it should be regarded as default value
    conf.setLong(MemorySizeUtil.HBASE_REGION_SERVER_FREE_HEAP_MIN_MEMORY_SIZE_KEY, -1024L);
    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.4f);
    conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.4f);
    MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf);

    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.41f);
    assertThrows(RuntimeException.class,
      () -> MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf));
  }

  @Test
  public void testGetRegionServerMinFreeHeapFraction() {
    // when setting is not set, it should return the default value
    conf.set(MemorySizeUtil.HBASE_REGION_SERVER_FREE_HEAP_MIN_MEMORY_SIZE_KEY, "");
    float minFreeHeapFraction = MemorySizeUtil.getRegionServerMinFreeHeapFraction(conf);
    assertEquals(HConstants.HBASE_CLUSTER_MINIMUM_MEMORY_THRESHOLD, minFreeHeapFraction, 0.0f);

    // when setting to 0, it should return 0.0f
    conf.set(MemorySizeUtil.HBASE_REGION_SERVER_FREE_HEAP_MIN_MEMORY_SIZE_KEY, "0");
    minFreeHeapFraction = MemorySizeUtil.getRegionServerMinFreeHeapFraction(conf);
    assertEquals(0.0f, minFreeHeapFraction, 0.0f);
  }

  @Test
  public void testGetMemstoreSizeInBytes() {
    // when memstore size is not set, it should return -1
    long memstoreSizeInBytes = MemorySizeUtil.getMemstoreSizeInBytes(conf);
    assertEquals(-1, memstoreSizeInBytes);

    long expectedMemstoreSizeInBytes = 123456L;
    conf.setLong(MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY, expectedMemstoreSizeInBytes);
    memstoreSizeInBytes = MemorySizeUtil.getMemstoreSizeInBytes(conf);
    assertEquals(expectedMemstoreSizeInBytes, memstoreSizeInBytes);

    conf.set(MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY, "10m");
    memstoreSizeInBytes = MemorySizeUtil.getMemstoreSizeInBytes(conf);
    assertEquals(10 * 1024 * 1024, memstoreSizeInBytes);

    conf.set(MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY, "2GB");
    memstoreSizeInBytes = MemorySizeUtil.getMemstoreSizeInBytes(conf);
    assertEquals(2L * 1024 * 1024 * 1024, memstoreSizeInBytes);
  }

  @Test
  public void testGetGlobalMemStoreHeapPercent() {
    // set memstore size to a small value
    conf.setLong(MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY, 1);
    conf.setFloat(MemorySizeUtil.MEMSTORE_SIZE_KEY, 0.4f);
    conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.5f);
    assertEquals(HConstants.HBASE_CLUSTER_MINIMUM_MEMORY_THRESHOLD, 0.2f, 0.0f);
    float globalMemStoreHeapPercent = MemorySizeUtil.getGlobalMemStoreHeapPercent(conf, true);
    assertTrue(globalMemStoreHeapPercent > 0.0f);
    assertTrue(globalMemStoreHeapPercent < 0.4f);
    MemorySizeUtil.validateRegionServerHeapMemoryAllocation(conf);
  }

  /** The message has to name the key that the operator has to fix. */
  @Test
  public void testValidateOnlineHeapMemoryChangeNamesTheKeyInUse() {
    String tooLarge = String.valueOf(Long.MAX_VALUE / 2);
    for (String key : new String[] { HConstants.HFILE_BLOCK_CACHE_MEMORY_SIZE_KEY,
      MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY }) {
      Configuration conf = new Configuration();
      conf.set(key, tooLarge);
      assertStartsWith(key, conf);
    }
    for (String key : new String[] { HConstants.HFILE_BLOCK_CACHE_SIZE_KEY,
      MemorySizeUtil.MEMSTORE_SIZE_KEY, MemorySizeUtil.MEMSTORE_SIZE_LOWER_LIMIT_KEY }) {
      Configuration conf = new Configuration();
      conf.set(key, "1.5");
      assertStartsWith(key, conf);
    }
  }

  @Test
  public void testUnparsableSizeNamesTheKey() {
    MemorySizeUtil.checkHeapMemorySizesParsable(new Configuration());
    for (String key : new String[] { MemorySizeUtil.MEMSTORE_SIZE_KEY,
      MemorySizeUtil.MEMSTORE_SIZE_OLD_KEY, MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY,
      MemorySizeUtil.MEMSTORE_SIZE_LOWER_LIMIT_KEY,
      MemorySizeUtil.MEMSTORE_SIZE_LOWER_LIMIT_OLD_KEY, HConstants.HFILE_BLOCK_CACHE_SIZE_KEY,
      HConstants.HFILE_BLOCK_CACHE_MEMORY_SIZE_KEY }) {
      Configuration conf = new Configuration();
      conf.set(key, "abc");
      String message = assertThrows(IllegalArgumentException.class,
        () -> MemorySizeUtil.checkHeapMemorySizesParsable(conf)).getMessage();
      assertEquals("Can not parse the value of " + key + ": abc", message);
    }
  }

  private static void assertStartsWith(String key, Configuration conf) {
    String message = assertThrows(IllegalArgumentException.class,
      () -> MemorySizeUtil.validateOnlineHeapMemoryChange(conf)).getMessage();
    assertTrue(message.startsWith(key + " "), message);
  }
}
