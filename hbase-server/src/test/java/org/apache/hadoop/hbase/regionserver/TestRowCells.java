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
import static org.junit.jupiter.api.Assertions.assertNotSame;

import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueTestUtil;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.ClassSize;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestRowCells {
  @Test
  public void testDeepClone() throws CloneNotSupportedException {
    List<Cell> cells = new ArrayList<>();
    KeyValue kv1 = KeyValueTestUtil.create("row", "CF", "q1", 1, "v1");
    cells.add(kv1);
    KeyValue kv2 = KeyValueTestUtil.create("row", "CF", "q12", 2, "v22");
    cells.add(kv2);
    RowCells rowCells = new RowCells(cells);

    // Ensure deep clone happened
    assertNotSame(kv1, rowCells.getCells().get(0));
    assertEquals(kv1, rowCells.getCells().get(0));
    assertNotSame(kv2, rowCells.getCells().get(1));
    assertEquals(kv2, rowCells.getCells().get(1));
  }

  @Test
  public void testHeapSize() throws CloneNotSupportedException {
    List<Cell> cells;
    RowCells rowCells;

    cells = new ArrayList<>();
    rowCells = new RowCells(cells);
    // The list of cells and its array are counted in addition to the cells
    assertEquals(RowCells.FIXED_OVERHEAD + ClassSize.ARRAYLIST + ClassSize.align(ClassSize.ARRAY),
      rowCells.heapSize());

    cells = new ArrayList<>();
    KeyValue kv1 = KeyValueTestUtil.create("row", "CF", "q1", 1, "v1");
    cells.add(kv1);
    KeyValue kv2 = KeyValueTestUtil.create("row", "CF", "q22", 2, "v22");
    cells.add(kv2);
    rowCells = new RowCells(cells);
    assertEquals(RowCells.FIXED_OVERHEAD + ClassSize.ARRAYLIST
      + ClassSize.align(ClassSize.ARRAY + 2 * ClassSize.REFERENCE) + kv1.heapSize()
      + kv2.heapSize(), rowCells.heapSize());
  }

  @Test
  public void testEntryHeapSize() throws Exception {
    HRegion region = Mockito.mock(HRegion.class);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region");
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    RowCacheKey key = new RowCacheKey(region, "row".getBytes());
    List<Cell> cells = new ArrayList<>();
    cells.add(KeyValueTestUtil.create("row", "CF", "q1", 1, "v1"));
    RowCells rowCells = new RowCells(cells);

    // The cache weighs the row with the map entry that holds it as well. The cache updates its
    // weighted size asynchronously, so wait for it.
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    TinyLfuRowCacheStrategy strategy = new TinyLfuRowCacheStrategy(conf);
    strategy.cacheRow(key, rowCells);
    long expected = key.heapSize() + rowCells.heapSize() + ClassSize.CONCURRENT_HASHMAP_ENTRY;
    Waiter.waitFor(conf, 10_000, () -> strategy.getSize() == expected);
    assertEquals(expected, strategy.getSize());
  }
}
