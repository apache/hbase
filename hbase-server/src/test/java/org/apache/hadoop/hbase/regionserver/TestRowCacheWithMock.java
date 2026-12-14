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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.KeyValueTestUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.io.hfile.BlockCache;
import org.apache.hadoop.hbase.io.util.MemorySizeUtil;
import org.apache.hadoop.hbase.ipc.RpcCallContext;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.ManualEnvironmentEdge;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestRowCacheWithMock {
  @Test
  public void testBarrier() throws IOException {
    // Mocking dependencies to create rowCache instance
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    TableName tableName = TableName.valueOf("table1");
    Mockito.when(regionInfo.getTable()).thenReturn(tableName);

    List<HStore> stores = new ArrayList<>();
    HStore hStore = Mockito.mock(HStore.class);
    Mockito.when(hStore.getStorefilesCount()).thenReturn(2);
    stores.add(hStore);

    ColumnFamilyDescriptor cfd = ColumnFamilyDescriptorBuilder.newBuilder("CF1".getBytes()).build();
    TableDescriptor td = Mockito.mock(TableDescriptor.class);
    Mockito.when(td.getColumnFamilies()).thenReturn(new ColumnFamilyDescriptor[] { cfd });

    byte[] rowKey = "row".getBytes();
    Get get = new Get(rowKey);
    Scan scan = new Scan(get);

    RegionScannerImpl regionScanner = Mockito.mock(RegionScannerImpl.class);
    Mockito.when(regionScanner.next(Mockito.anyList())).thenAnswer(invocation -> {
      invocation.<List<Cell>> getArgument(0)
        .add(KeyValueTestUtil.create("row", "CF", "q1", 1, "v1"));
      return false;
    });

    RpcCallContext context = Mockito.mock(RpcCallContext.class);
    // Each read scans a block
    AtomicLong blockBytesScanned = new AtomicLong();
    Mockito.when(context.getBlockBytesScanned())
      .thenAnswer(invocation -> blockBytesScanned.getAndIncrement());

    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);

    RowCache rowCache = new RowCache(conf);

    HRegion region = Mockito.mock(HRegion.class);
    Mockito.doCallRealMethod().when(region).setRowCache(Mockito.any());
    region.setRowCache(rowCache);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    Mockito.when(region.getTableDescriptor()).thenReturn(td);
    Mockito.when(region.getStores()).thenReturn(stores);
    Mockito.when(region.getScanner(scan)).thenReturn(regionScanner);
    Mockito.when(region.getReadOnlyConfiguration()).thenReturn(conf);
    Mockito.when(region.isRowCacheEnabled()).thenReturn(true);
    Mockito.when(region.isRowCacheDefaultTtl()).thenReturn(true);
    Mockito.when(region.getScannerWithResults(Mockito.any(Get.class), Mockito.any(Scan.class),
      Mockito.anyList(), Mockito.any())).thenCallRealMethod();

    RowCacheKey key = new RowCacheKey(region, rowKey);

    // Verify that row cache populated before creating a row level barrier
    region.getScannerWithResults(get, scan, new ArrayList<>(), context);
    assertNotNull(rowCache.getRow(key));
    assertNull(rowCache.getRowLevelBarrier(key));

    // Evict the row cache
    rowCache.evictRow(key);
    assertNull(rowCache.getRow(key));

    // Create a row level barrier for the row key
    rowCache.createRowLevelBarrier(key);
    assertEquals(1, rowCache.getRowLevelBarrier(key).get());

    // Verify that no row cache populated after creating a row level barrier
    region.getScannerWithResults(get, scan, new ArrayList<>(), context);
    assertNull(rowCache.getRow(key));

    // Remove the row level barrier
    rowCache.removeRowLevelBarrier(key);
    assertNull(rowCache.getRowLevelBarrier(key));

    // Verify that the row cache is populated after the row level barrier is removed
    region.getScannerWithResults(get, scan, new ArrayList<>(), context);
    assertNotNull(rowCache.getRow(key));
  }

  @Test
  public void testMutate() throws IOException {
    // Mocking RowCache and its dependencies
    TableDescriptor tableDescriptor = Mockito.mock(TableDescriptor.class);

    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");

    // A spy of a real RowCache, so that the row cache size enables the barriers
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = Mockito.spy(new RowCache(conf));

    RegionServerServices rss = Mockito.mock(RegionServerServices.class);
    Mockito.when(rss.getRowCache()).thenReturn(rowCache);

    HRegion region = Mockito.mock(HRegion.class);
    Mockito.doCallRealMethod().when(region).setRowCache(Mockito.any());
    region.setRowCache(rowCache);
    Mockito.when(region.getTableDescriptor()).thenReturn(tableDescriptor);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    Mockito.when(region.getBlockCache()).thenReturn(Mockito.mock(BlockCache.class));
    Mockito.when(region.isRowCacheEnabled()).thenReturn(true);
    Mockito.when(region.isRowCacheDefaultTtl()).thenReturn(true);
    Mockito.when(region.getRegionServerServices()).thenReturn(rss);

    CheckAndMutate checkAndMutate = CheckAndMutate.newBuilder("row".getBytes())
      .ifEquals("CF".getBytes(), "q1".getBytes(), "v1".getBytes()).build(new Put("row".getBytes()));

    Put put1 = new Put("row1".getBytes());
    put1.addColumn("CF".getBytes(), "q1".getBytes(), "v1".getBytes());
    Put put2 = new Put("row1".getBytes());
    put2.addColumn("CF".getBytes(), "q1".getBytes(), "v1".getBytes());
    List<Mutation> mutations = new ArrayList<>();
    mutations.add(put1);
    mutations.add(put2);

    Delete del = new Delete("row1".getBytes());
    Append append = new Append("row1".getBytes());
    append.addColumn("CF".getBytes(), "q1".getBytes(), "v1".getBytes());
    Increment increment = new Increment("row1".getBytes());
    increment.addColumn("CF".getBytes(), "q1".getBytes(), 1L);

    Mutation[] mutationArray = new Mutation[mutations.size()];
    mutations.toArray(mutationArray);

    InOrder inOrder;

    // Put
    Mockito.doAnswer(invocation -> {
      Put arg = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, List.of(arg), () -> null);
      return null;
    }).when(region).put(put1);
    Mockito.clearInvocations(rowCache);
    inOrder = Mockito.inOrder(rowCache);
    region.put(put1);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // Delete
    Mockito.doAnswer(invocation -> {
      Delete arg = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, List.of(arg), () -> null);
      return null;
    }).when(region).delete(del);
    inOrder = Mockito.inOrder(rowCache);
    Mockito.clearInvocations(rowCache);
    region.delete(del);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // Append
    Mockito.doAnswer(invocation -> {
      Append arg = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, List.of(arg), () -> null);
      return null;
    }).when(region).append(append);
    inOrder = Mockito.inOrder(rowCache);
    Mockito.clearInvocations(rowCache);
    region.append(append);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // Increment
    Mockito.doAnswer(invocation -> {
      Increment arg = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, List.of(arg), () -> null);
      return null;
    }).when(region).increment(increment);
    inOrder = Mockito.inOrder(rowCache);
    Mockito.clearInvocations(rowCache);
    region.increment(increment);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // CheckAndMutate
    Mockito.doAnswer(invocation -> {
      CheckAndMutate c = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, List.of((Mutation) c.getAction()), () -> null);
      return null;
    }).when(region).checkAndMutate(Mockito.any(CheckAndMutate.class), Mockito.anyLong(),
      Mockito.anyLong());
    Mockito.clearInvocations(rowCache);
    inOrder = Mockito.inOrder(rowCache);
    region.checkAndMutate(checkAndMutate, 0, 0);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // Batch
    Mockito.doAnswer(invocation -> {
      Mutation[] muts = invocation.getArgument(0);
      rowCache.mutateWithRowCacheBarrier(region, Arrays.asList(muts), () -> null);
      return null;
    }).when(region).batchMutate(Mockito.any(Mutation[].class), Mockito.anyBoolean(),
      Mockito.anyLong(), Mockito.anyLong());
    Mockito.clearInvocations(rowCache);
    inOrder = Mockito.inOrder(rowCache);
    region.batchMutate(mutationArray, true, 0, 0);
    // Verify the sequence of method calls
    inOrder.verify(rowCache, Mockito.times(1)).createRowLevelBarrier(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).evictRow(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).execute(Mockito.any());
    inOrder.verify(rowCache, Mockito.times(1)).removeRowLevelBarrier(Mockito.any());

    // Bulkload and refresh of store files
    @SuppressWarnings("unchecked")
    RowCache.RowOperation<Void> regionOperation = Mockito.mock(RowCache.RowOperation.class);
    Mockito.clearInvocations(rowCache);
    inOrder = Mockito.inOrder(rowCache, regionOperation, region);
    rowCache.invalidateRowCacheAround(region, regionOperation);
    // Verify the sequence of method calls. The sequence number is changed before and after the
    // operation, so that rows read during the operation are not served from the row cache. The
    // region stops using the row cache before the first change and resumes after the second, so
    // that a Get whose key has the number taken during the operation does not use the row cache.
    inOrder.verify(region, Mockito.times(1)).startRowCacheInvalidation();
    inOrder.verify(rowCache, Mockito.times(1)).increaseRowCacheSeqNum(Mockito.any());
    inOrder.verify(regionOperation, Mockito.times(1)).execute();
    inOrder.verify(rowCache, Mockito.times(1)).increaseRowCacheSeqNum(Mockito.any());
    inOrder.verify(region, Mockito.times(1)).endRowCacheInvalidation();
  }

  @Test
  public void testCaching() throws IOException {
    // Mocking dependencies to create RowCache instance
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    TableName tableName = TableName.valueOf("table1");
    Mockito.when(regionInfo.getTable()).thenReturn(tableName);

    List<HStore> stores = new ArrayList<>();
    HStore hStore = Mockito.mock(HStore.class);
    Mockito.when(hStore.getStorefilesCount()).thenReturn(2);
    stores.add(hStore);

    ColumnFamilyDescriptor cfd = ColumnFamilyDescriptorBuilder.newBuilder("CF1".getBytes()).build();
    TableDescriptor td = Mockito.mock(TableDescriptor.class);
    Mockito.when(td.getColumnFamilies()).thenReturn(new ColumnFamilyDescriptor[] { cfd });

    RpcCallContext context = Mockito.mock(RpcCallContext.class);
    // Each read scans a block
    AtomicLong blockBytesScanned = new AtomicLong();
    Mockito.when(context.getBlockBytesScanned())
      .thenAnswer(invocation -> blockBytesScanned.getAndIncrement());

    byte[] rowKey = "row".getBytes();
    RegionScannerImpl regionScanner = Mockito.mock(RegionScannerImpl.class);
    Mockito.when(regionScanner.next(Mockito.anyList())).thenAnswer(invocation -> {
      invocation.<List<Cell>> getArgument(0)
        .add(KeyValueTestUtil.create("row", "CF", "q1", 1, "v1"));
      return false;
    });

    Get get = new Get(rowKey);
    Scan scan = new Scan(get);

    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = new RowCache(conf);

    HRegion region = Mockito.mock(HRegion.class);
    Mockito.doCallRealMethod().when(region).setRowCache(Mockito.any());
    region.setRowCache(rowCache);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    Mockito.when(region.getTableDescriptor()).thenReturn(td);
    Mockito.when(region.getStores()).thenReturn(stores);
    Mockito.when(region.getScanner(scan)).thenReturn(regionScanner);
    Mockito.when(region.getReadOnlyConfiguration()).thenReturn(conf);
    Mockito.when(region.isRowCacheEnabled()).thenReturn(true);
    Mockito.when(region.isRowCacheDefaultTtl()).thenReturn(true);
    Mockito.when(region.getScannerWithResults(Mockito.any(Get.class), Mockito.any(Scan.class),
      Mockito.anyList(), Mockito.any())).thenCallRealMethod();

    RowCacheKey key = new RowCacheKey(region, rowKey);

    // Verify that row cache populated with caching=false
    // This should be called first not to populate the row cache
    get.setCacheBlocks(false);
    region.getScannerWithResults(get, scan, new ArrayList<>(), context);
    assertNull(rowCache.getRow(key));
    assertNull(rowCache.getRow(key));

    // Verify that row cache populated with caching=true
    get.setCacheBlocks(true);
    region.getScannerWithResults(get, scan, new ArrayList<>(), context);
    assertNotNull(rowCache.getRow(key, true));
    assertNull(rowCache.getRow(key, false));
  }

  @Test
  public void testNoBarrierWhenRowCacheSizeIsZero() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.0f);
    RowCache rowCache = Mockito.spy(new RowCache(conf));
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    Mockito.when(region.isRowCacheEnabled()).thenReturn(true);
    Mockito.when(region.isRowCacheDefaultTtl()).thenReturn(true);

    // The table enables the row cache, but the row cache has no space, so mutations skip barriers
    assertEquals("batch", rowCache.mutateWithRowCacheBarrier(region,
      List.of(new Put("row".getBytes())), () -> "batch"));
    Mockito.verify(rowCache, Mockito.never()).createRowLevelBarrier(Mockito.any());
    Mockito.verify(rowCache, Mockito.never()).evictRow(Mockito.any());
  }

  @Test
  public void testRowLevelBarrierIgnoresRowCacheSeqNum() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = new RowCache(conf);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    // A bulk load changes the row cache sequence number of the region between the two keys
    Mockito.when(region.getRowCacheSeqNum()).thenReturn(1L, 2L);
    RowCacheKey keyBefore = new RowCacheKey(region, "row".getBytes());
    RowCacheKey keyAfter = new RowCacheKey(region, "row".getBytes());
    assertNotEquals(keyBefore, keyAfter);

    // A mutation that started before the change blocks a Get that starts after it
    rowCache.createRowLevelBarrier(keyBefore);
    assertNull(rowCache.startLoad(keyAfter));
    rowCache.removeRowLevelBarrier(keyBefore);

    // A mutation that starts before the Get caches the row removes the token of the Get
    RowCache.LoadToken token = rowCache.startLoad(keyAfter);
    assertNotNull(token);
    rowCache.createRowLevelBarrier(keyBefore);
    rowCache.removeRowLevelBarrier(keyBefore);
    rowCache.cache(List.of(KeyValueTestUtil.create("row", "CF", "q1", 1, "v1")), keyAfter, token);
    assertNull(rowCache.getRow(keyAfter));
  }

  @Test
  public void testEndLoadLetsTheNextGetLoadTheRow() {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = new RowCache(conf);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);
    RowCacheKey key = new RowCacheKey(region, "row".getBytes());

    // While a Get is loading the row, another Get of the row does not load it
    RowCache.LoadToken token = rowCache.startLoad(key);
    assertNotNull(token);
    assertNull(rowCache.startLoad(key));

    // A Get that ends without caching the row, such as one that read only the memstore, lets the
    // next Get load the row
    rowCache.endLoad(token);
    assertNotNull(rowCache.startLoad(key));
  }

  @Test
  public void testRowLargerThanLimitIsNotCached() {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = new RowCache(conf);
    long maxRowSize = rowCache.getMaxRowSize();
    // The limit is a share of the row cache size
    assertTrue(maxRowSize > 0);
    assertEquals(MemorySizeUtil.getRowCacheSize(conf) / RowCache.MAX_ROW_SIZE_DIVISOR, maxRowSize);
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);

    // The limit applies to the whole row, so each row is split into two cells
    assertTrue(cacheRow(rowCache, region, "atLimit", maxRowSize));
    assertFalse(cacheRow(rowCache, region, "overLimit", maxRowSize + 1));
  }

  @Test
  public void testTooLargeRowsAreCountedAndLoggedOncePerInterval() {
    Configuration conf = HBaseConfiguration.create();
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    RowCache rowCache = new RowCache(conf);
    long tooLarge = rowCache.getMaxRowSize() + 1;
    RegionInfo regionInfo = Mockito.mock(RegionInfo.class);
    Mockito.when(regionInfo.getEncodedName()).thenReturn("region1");
    HRegion region = Mockito.mock(HRegion.class);
    Mockito.when(region.getRegionInfo()).thenReturn(regionInfo);

    List<String> logs = new ArrayList<>();
    org.apache.logging.log4j.core.Appender appender =
      Mockito.mock(org.apache.logging.log4j.core.Appender.class);
    Mockito.when(appender.getName()).thenReturn("mockAppender");
    Mockito.when(appender.isStarted()).thenReturn(true);
    Mockito.doAnswer(invocation -> {
      logs.add(invocation.getArgument(0, org.apache.logging.log4j.core.LogEvent.class).getMessage()
        .getFormattedMessage());
      return null;
    }).when(appender).append(Mockito.any(org.apache.logging.log4j.core.LogEvent.class));
    org.apache.logging.log4j.core.Logger logger =
      (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
        .getLogger(RowCache.class);
    logger.addAppender(appender);
    ManualEnvironmentEdge edge = new ManualEnvironmentEdge();
    long start = 1_000_000L;
    edge.setValue(start);
    EnvironmentEdgeManager.injectEdge(edge);
    try {
      // A row within the limit is neither counted nor logged
      assertTrue(cacheRow(rowCache, region, "small", 100));
      assertEquals(0, rowCache.getTooLargeRowCount());
      assertEquals(0, logs.size());

      // The first too large row logs, and the next ones in the interval only count
      for (int i = 0; i < 3; i++) {
        assertFalse(cacheRow(rowCache, region, "large" + i, tooLarge));
      }
      assertEquals(3, rowCache.getTooLargeRowCount());
      assertEquals(1, logs.size());
      assertTrue(logs.get(0).startsWith("Did not cache 1 rows"), logs.get(0));

      edge.setValue(start + RowCache.TOO_LARGE_ROW_LOG_INTERVAL_MS - 1);
      assertFalse(cacheRow(rowCache, region, "large3", tooLarge));
      assertEquals(1, logs.size());

      // The log after the interval reports the rows skipped since the last log
      edge.setValue(start + RowCache.TOO_LARGE_ROW_LOG_INTERVAL_MS);
      assertFalse(cacheRow(rowCache, region, "large4", tooLarge));
      assertEquals(5, rowCache.getTooLargeRowCount());
      assertEquals(2, logs.size());
      assertTrue(logs.get(1).startsWith("Did not cache 4 rows"), logs.get(1));
      assertTrue(logs.get(1).contains("the last one was " + tooLarge + " bytes in region region1"),
        logs.get(1));
    } finally {
      EnvironmentEdgeManager.reset();
      logger.removeAppender(appender);
    }
  }

  /**
   * Caches a row of two cells whose serialized sizes add up to the given size, and returns whether
   * the row cache holds the row.
   */
  private static boolean cacheRow(RowCache rowCache, HRegion region, String row, long size) {
    byte[] rowKey = Bytes.toBytes(row);
    byte[] family = Bytes.toBytes("CF");
    long emptyCellSize =
      new KeyValue(rowKey, family, Bytes.toBytes("q1"), 1, new byte[0]).getSerializedSize();
    int firstValueLength = (int) (size / 2 - emptyCellSize);
    int secondValueLength = (int) (size - size / 2 - emptyCellSize);
    List<Cell> cells =
      List.of(new KeyValue(rowKey, family, Bytes.toBytes("q1"), 1, new byte[firstValueLength]),
        new KeyValue(rowKey, family, Bytes.toBytes("q2"), 1, new byte[secondValueLength]));
    assertEquals(size, cells.stream().mapToLong(Cell::getSerializedSize).sum());

    RowCacheKey key = new RowCacheKey(region, rowKey);
    RowCache.LoadToken token = rowCache.startLoad(key);
    assertNotNull(token);
    try {
      rowCache.cache(cells, key, token);
    } finally {
      rowCache.endLoad(token);
    }
    return rowCache.getRow(key) != null;
  }
}
