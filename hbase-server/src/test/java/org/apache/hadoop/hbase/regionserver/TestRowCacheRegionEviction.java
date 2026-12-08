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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValueTestUtil;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Tests that closing regions evicts their rows in the background, in one pass for the regions
 * closed before the pass runs.
 */
@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestRowCacheRegionEviction {
  private final List<Runnable> queued = new ArrayList<>();
  private RowCache rowCache;

  @BeforeEach
  public void setUp() {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    rowCache = new RowCache(conf, queued::add);
  }

  @Test
  public void testCloseDoesNotEvictOnTheCallingThread() throws Exception {
    HRegion region = region("region", 1);
    RowCacheKey key = cacheRow(region, "row");

    rowCache.evictRowsByRegion(region);

    assertNotNull(rowCache.getRow(key));
    runQueued();
    assertNull(rowCache.getRow(key));
  }

  @Test
  public void testRegionsClosedBeforeThePassAreEvictedInOnePass() throws Exception {
    HRegion region1 = region("region1", 1);
    HRegion region2 = region("region2", 2);
    HRegion other = region("other", 3);
    RowCacheKey key1 = cacheRow(region1, "row");
    RowCacheKey key2 = cacheRow(region2, "row");
    RowCacheKey otherKey = cacheRow(other, "row");

    rowCache.evictRowsByRegion(region1);
    rowCache.evictRowsByRegion(region2);

    assertEquals(1, queued.size());
    runQueued();
    assertNull(rowCache.getRow(key1));
    assertNull(rowCache.getRow(key2));
    assertNotNull(rowCache.getRow(otherKey));
  }

  @Test
  public void testRegionClosedAfterAPassIsEvictedByAnotherPass() throws Exception {
    HRegion region1 = region("region1", 1);
    HRegion region2 = region("region2", 2);
    RowCacheKey key1 = cacheRow(region1, "row");
    RowCacheKey key2 = cacheRow(region2, "row");

    rowCache.evictRowsByRegion(region1);
    Runnable pass = queued.remove(0);
    pass.run();
    rowCache.evictRowsByRegion(region2);

    assertNull(rowCache.getRow(key1));
    assertEquals(1, queued.size());
    runQueued();
    assertNull(rowCache.getRow(key2));
  }

  @Test
  public void testRowsOfTheRegionReopenedBeforeThePassStayCached() throws Exception {
    HRegion closed = region("region", 1);
    RowCacheKey closedKey = cacheRow(closed, "row");
    rowCache.evictRowsByRegion(closed);

    // The region opens again on this region server before the pass runs
    HRegion reopened = region("region", 2);
    RowCacheKey reopenedKey = cacheRow(reopened, "row");
    runQueued();

    assertNull(rowCache.getRow(closedKey));
    assertNotNull(rowCache.getRow(reopenedKey));
  }

  @Test
  public void testRegionClosedTwiceBeforeThePassIsEvictedUpToTheLaterClose() throws Exception {
    HRegion firstLifetime = region("region", 1);
    RowCacheKey firstKey = cacheRow(firstLifetime, "row");
    rowCache.evictRowsByRegion(firstLifetime);

    // The region opens again and closes again on this region server before the pass runs
    HRegion secondLifetime = region("region", 2);
    RowCacheKey secondKey = cacheRow(secondLifetime, "row");
    rowCache.evictRowsByRegion(secondLifetime);
    runQueued();

    assertNull(rowCache.getRow(firstKey));
    assertNull(rowCache.getRow(secondKey));
  }

  private void runQueued() {
    while (!queued.isEmpty()) {
      queued.remove(0).run();
    }
  }

  private RowCacheKey cacheRow(HRegion region, String row) {
    RowCacheKey key = new RowCacheKey(region, Bytes.toBytes(row));
    List<Cell> cells = new ArrayList<>();
    cells.add(KeyValueTestUtil.create(row, "CF", "q", 1, "v"));
    RowCache.LoadToken token = rowCache.startLoad(key);
    rowCache.cache(cells, key, token);
    rowCache.endLoad(token);
    assertNotNull(rowCache.getRow(key));
    return key;
  }

  private static HRegion region(String encodedName, long rowCacheSeqNum) {
    HRegion region = Mockito.mock(HRegion.class);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn(encodedName);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    Mockito.when(region.getRowCacheSeqNum()).thenReturn(rowCacheSeqNum);
    return region;
  }
}
