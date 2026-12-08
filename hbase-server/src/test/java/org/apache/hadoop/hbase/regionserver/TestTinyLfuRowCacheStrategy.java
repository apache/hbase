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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestTinyLfuRowCacheStrategy {

  @Test
  public void testEvictionsAndInvalidationsAreCountedSeparately() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    TinyLfuRowCacheStrategy strategy = newStrategy(conf);
    HRegion region = region("region");

    // A replaced row is still cached, so it is neither evicted nor invalidated
    RowCacheKey key = new RowCacheKey(region, Bytes.toBytes("row"));
    strategy.cacheRow(key, row("row", 100));
    strategy.cacheRow(key, row("row", 100));
    // Removing the row explicitly invalidates it, and the count is updated before evictRow returns
    strategy.evictRow(key);
    assertEquals(1, strategy.getInvalidatedRowCount());
    assertEquals(0, strategy.getEvictedRowCount());
    // Removing a row that is not cached invalidates nothing
    strategy.evictRow(key);
    assertEquals(1, strategy.getInvalidatedRowCount());

    // Rows that do not fit in the cache evict others because the cache is full. The cache evicts on
    // the calling thread, so it holds no more rows than fit as soon as cacheRow returns.
    int rowSize = (int) (strategy.getMaxSize() / 10);
    for (int i = 0; i < 30; i++) {
      strategy.cacheRow(new RowCacheKey(region, Bytes.toBytes("row" + i)), row("row" + i, rowSize));
      assertTrue(strategy.getCount() < 10, "rows cached after row" + i);
    }
    assertTrue(strategy.getEvictedRowCount() > 0);
    assertEquals(1, strategy.getInvalidatedRowCount());
  }

  @Test
  public void testEvictRowsByRegionsEvictsTheRowsUpToTheSeqNumOfEachRegion() throws Exception {
    TinyLfuRowCacheStrategy strategy = newStrategy(HBaseConfiguration.create());
    HRegion closing1 = region("closing1", 5);
    HRegion closing2 = region("closing2", 5);
    // The same regions opened again on this region server, with larger sequence numbers
    HRegion reopened1 = region("closing1", 6);
    HRegion other = region("other", 1);
    for (int i = 0; i < 3; i++) {
      strategy.cacheRow(new RowCacheKey(closing1, Bytes.toBytes("row" + i)), row("row" + i, 100));
    }
    strategy.cacheRow(new RowCacheKey(closing2, Bytes.toBytes("row")), row("row", 100));
    RowCacheKey reopenedKey = new RowCacheKey(reopened1, Bytes.toBytes("row"));
    strategy.cacheRow(reopenedKey, row("row", 100));
    RowCacheKey otherKey = new RowCacheKey(other, Bytes.toBytes("row"));
    strategy.cacheRow(otherKey, row("row", 100));

    strategy.evictRowsByRegions(Map.of("closing1", 5L, "closing2", 5L));

    assertEquals(4, strategy.getInvalidatedRowCount());
    assertEquals(2, strategy.getCount());
    assertNotNull(strategy.getRow(reopenedKey, true));
    assertNotNull(strategy.getRow(otherKey, true));
  }

  private static TinyLfuRowCacheStrategy newStrategy(Configuration conf) {
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    return new TinyLfuRowCacheStrategy(conf);
  }

  private static HRegion region(String encodedName) {
    return region(encodedName, 0);
  }

  private static HRegion region(String encodedName, long rowCacheSeqNum) {
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRowCacheSeqNum()).thenReturn(rowCacheSeqNum);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn(encodedName);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    return region;
  }

  private static RowCells row(String row, int valueLength) throws CloneNotSupportedException {
    RowCells rowCells = new RowCells(List.of(new KeyValue(Bytes.toBytes(row), Bytes.toBytes("CF"),
      Bytes.toBytes("q"), 1, new byte[valueLength])));
    assertNotNull(rowCells);
    return rowCells;
  }
}
