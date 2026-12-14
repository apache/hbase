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

import static org.apache.hadoop.hbase.HConstants.HFILE_BLOCK_CACHE_SIZE_KEY;
import static org.apache.hadoop.hbase.HConstants.ROW_CACHE_SIZE_KEY;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_EVICTED_ROW_COUNT;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_HIT_COUNT;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_INVALIDATED_ROW_COUNT;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_MISS_COUNT;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_TOO_LARGE_ROW_COUNT;
import static org.apache.hadoop.hbase.regionserver.MetricsRegionServerSource.ROW_CACHE_UNCACHEABLE_GET_COUNT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CompatibilityFactory;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.SingleProcessHBaseCluster;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RegionObserver;
import org.apache.hadoop.hbase.filter.KeyOnlyFilter;
import org.apache.hadoop.hbase.io.encoding.DataBlockEncoding;
import org.apache.hadoop.hbase.ipc.RpcCallContext;
import org.apache.hadoop.hbase.test.MetricsAssertHelper;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.tool.BulkLoadHFilesTool;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.ManualEnvironmentEdge;
import org.apache.hadoop.hbase.util.Pair;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.mockito.Mockito;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestRowCache {
  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final byte[] CF1 = Bytes.toBytes("cf1");
  private static final byte[] CF2 = Bytes.toBytes("cf2");
  private static final byte[] Q1 = Bytes.toBytes("q1");
  private static final byte[] Q2 = Bytes.toBytes("q2");

  private static MetricsAssertHelper metricsHelper;
  private static MetricsRegionServer regionServerMetrics;
  private static MetricsRegionServerSource serverSource;

  private static Admin admin;
  private static RowCache rowCache;

  private TableName tableName;
  private Table table;
  HRegion region;
  private final Map<String, Long> counterBase = new HashMap<>();

  @BeforeAll
  public static void beforeClass() throws Exception {
    Configuration conf = TEST_UTIL.getConfiguration();

    // Enable row cache but reduce the block cache size to fit in 80% of the heap
    conf.setFloat(ROW_CACHE_SIZE_KEY, 0.01f);
    conf.setFloat(HFILE_BLOCK_CACHE_SIZE_KEY, 0.39f);

    SingleProcessHBaseCluster cluster = TEST_UTIL.startMiniCluster();
    cluster.waitForActiveAndReadyMaster();
    admin = TEST_UTIL.getAdmin();

    metricsHelper = CompatibilityFactory.getInstance(MetricsAssertHelper.class);
    HRegionServer regionServer = cluster.getRegionServer(0);
    regionServerMetrics = regionServer.getMetrics();
    serverSource = regionServerMetrics.getMetricsSource();

    rowCache = regionServer.getRSRpcServices().getServer().getRowCache();
  }

  @AfterAll
  public static void afterClass() throws Exception {
    HRegionServer.TEST_SKIP_REPORTING_TRANSITION = false;
    TEST_UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void beforeTestMethod(TestInfo testInfo) throws Exception {
    ColumnFamilyDescriptor cf1 = ColumnFamilyDescriptorBuilder.newBuilder(CF1).build();
    // To test data block encoding
    ColumnFamilyDescriptor cf2 = ColumnFamilyDescriptorBuilder.newBuilder(CF2)
      .setDataBlockEncoding(DataBlockEncoding.FAST_DIFF).build();

    tableName = TableName.valueOf(testInfo.getTestMethod().get().getName());
    TableDescriptor td = TableDescriptorBuilder.newBuilder(tableName).setRowCacheEnabled(true)
      .setColumnFamily(cf1).setColumnFamily(cf2).build();
    admin.createTable(td);
    table = admin.getConnection().getTable(tableName);
    region = TEST_UTIL.getRSForFirstRegionInTable(tableName).getRegions().stream()
      .filter(r -> r.getRegionInfo().getTable().equals(tableName)).findFirst().orElseThrow();
  }

  @AfterEach
  public void afterTestMethod() throws Exception {
    counterBase.clear();

    admin.disableTable(tableName);
    admin.deleteTable(tableName);
  }

  private void setCounterBase(String metric, long value) {
    counterBase.put(metric, value);
  }

  private void assertCounterDiff(String metric, long diff) {
    Long base = counterBase.get(metric);
    if (base == null) {
      throw new IllegalStateException(
        "base counter of " + metric + " metric should have been set before by setCounterBase()");
    }
    long newValue = base + diff;
    metricsHelper.assertCounter(metric, newValue, serverSource);
    counterBase.put(metric, newValue);
  }

  private static void recomputeMetrics() {
    regionServerMetrics.getRegionServerWrapper().forceRecompute();
  }

  @Test
  public void testTooLargeRowIsNotCached() throws IOException {
    byte[] rowKey = "row".getBytes();
    byte[] value = new byte[(int) rowCache.getMaxRowSize() + 1];
    table.put(new Put(rowKey).addColumn(CF1, Q1, value));
    admin.flush(tableName);
    recomputeMetrics();
    setCounterBase(ROW_CACHE_TOO_LARGE_ROW_COUNT,
      metricsHelper.getCounter(ROW_CACHE_TOO_LARGE_ROW_COUNT, serverSource));

    // Every Get of the row reads it from the store files, since the row is never cached
    for (int i = 0; i < 2; i++) {
      assertArrayEquals(value, table.get(new Get(rowKey)).getValue(CF1, Q1));
    }
    assertNull(rowCache.getRow(new RowCacheKey(region, rowKey)));
    recomputeMetrics();
    assertCounterDiff(ROW_CACHE_TOO_LARGE_ROW_COUNT, 2);
  }

  @Test
  public void testUncacheableGetsAreCounted() throws Exception {
    byte[] rowKey = "row".getBytes();
    table.put(new Put(rowKey).addColumn(CF1, Q1, "v".getBytes()));
    admin.flush(tableName);
    recomputeMetrics();
    setCounterBase(ROW_CACHE_UNCACHEABLE_GET_COUNT,
      metricsHelper.getCounter(ROW_CACHE_UNCACHEABLE_GET_COUNT, serverSource));
    setCounterBase(ROW_CACHE_HIT_COUNT,
      metricsHelper.getCounter(ROW_CACHE_HIT_COUNT, serverSource));
    setCounterBase(ROW_CACHE_MISS_COUNT,
      metricsHelper.getCounter(ROW_CACHE_MISS_COUNT, serverSource));

    // Gets that read a subset of the columns or use a filter are neither hits nor misses
    table.get(new Get(rowKey).addColumn(CF1, Q1));
    table.get(new Get(rowKey).setFilter(new KeyOnlyFilter()));
    recomputeMetrics();
    assertCounterDiff(ROW_CACHE_UNCACHEABLE_GET_COUNT, 2);
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 0);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 0);

    // Gets on a table that does not enable the row cache are not counted
    TableName otherTableName = TableName.valueOf(tableName.getNameAsString() + "_other");
    admin.createTable(TableDescriptorBuilder.newBuilder(otherTableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF1)).build());
    try (Table otherTable = admin.getConnection().getTable(otherTableName)) {
      otherTable.put(new Put(rowKey).addColumn(CF1, Q1, "v".getBytes()));
      otherTable.get(new Get(rowKey).addColumn(CF1, Q1));
    } finally {
      admin.disableTable(otherTableName);
      admin.deleteTable(otherTableName);
    }
    recomputeMetrics();
    assertCounterDiff(ROW_CACHE_UNCACHEABLE_GET_COUNT, 0);
  }

  @Test
  public void testGetWithRowCache() throws IOException {
    byte[] rowKey = "row".getBytes();
    Get get = new Get(rowKey);
    Result result;

    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);

    // Initialize metrics
    recomputeMetrics();
    setCounterBase("Get_num_ops", metricsHelper.getCounter("Get_num_ops", serverSource));
    setCounterBase(ROW_CACHE_HIT_COUNT,
      metricsHelper.getCounter(ROW_CACHE_HIT_COUNT, serverSource));
    setCounterBase(ROW_CACHE_MISS_COUNT,
      metricsHelper.getCounter(ROW_CACHE_MISS_COUNT, serverSource));
    setCounterBase(ROW_CACHE_INVALIDATED_ROW_COUNT,
      metricsHelper.getCounter(ROW_CACHE_INVALIDATED_ROW_COUNT, serverSource));
    setCounterBase(ROW_CACHE_EVICTED_ROW_COUNT,
      metricsHelper.getCounter(ROW_CACHE_EVICTED_ROW_COUNT, serverSource));

    // Put a row
    Put put = new Put(rowKey);
    put.addColumn(CF1, Q1, Bytes.toBytes(0L));
    put.addColumn(CF1, Q2, "12".getBytes());
    put.addColumn(CF2, Q1, "21".getBytes());
    put.addColumn(CF2, Q2, "22".getBytes());
    table.put(put);
    admin.flush(tableName);
    recomputeMetrics();
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 0);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 0);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 0);

    // First get to populate the row cache
    result = table.get(get);
    recomputeMetrics();
    assertArrayEquals(rowKey, result.getRow());
    assertArrayEquals(Bytes.toBytes(0L), result.getValue(CF1, Q1));
    assertArrayEquals("12".getBytes(), result.getValue(CF1, Q2));
    assertArrayEquals("21".getBytes(), result.getValue(CF2, Q1));
    assertArrayEquals("22".getBytes(), result.getValue(CF2, Q2));
    assertCounterDiff("Get_num_ops", 1);
    // Ensure the get operation from HFile without row cache
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 0);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 1);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 0);

    // Get from the row cache
    result = table.get(get);
    recomputeMetrics();
    assertArrayEquals(rowKey, result.getRow());
    assertArrayEquals(Bytes.toBytes(0L), result.getValue(CF1, Q1));
    assertArrayEquals("12".getBytes(), result.getValue(CF1, Q2));
    assertArrayEquals("21".getBytes(), result.getValue(CF2, Q1));
    assertArrayEquals("22".getBytes(), result.getValue(CF2, Q2));
    assertCounterDiff("Get_num_ops", 1);
    // Ensure the get operation from the row cache
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 1);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 0);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 0);

    // Row cache is invalidated by the put operation
    assertNotNull(rowCache.getRow(rowCacheKey));
    table.put(put);
    recomputeMetrics();
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 0);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 0);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 1);
    // The row is invalidated, not evicted for the size of the row cache
    assertCounterDiff(ROW_CACHE_EVICTED_ROW_COUNT, 0);

    // Get is executed without the row cache; however, the cache is re-populated as a result
    result = table.get(get);
    recomputeMetrics();
    assertArrayEquals(rowKey, result.getRow());
    assertCounterDiff("Get_num_ops", 1);
    // Ensure the get operation not from the row cache
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 0);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 1);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 0);

    // Get again with the row cache
    result = table.get(get);
    recomputeMetrics();
    assertArrayEquals(rowKey, result.getRow());
    assertCounterDiff("Get_num_ops", 1);
    // Ensure the get operation from the row cache
    assertCounterDiff(ROW_CACHE_HIT_COUNT, 1);
    assertCounterDiff(ROW_CACHE_MISS_COUNT, 0);
    assertCounterDiff(ROW_CACHE_INVALIDATED_ROW_COUNT, 0);

    // Row cache is invalidated by the increment operation
    assertNotNull(rowCache.getRow(rowCacheKey));
    table.incrementColumnValue(rowKey, CF1, Q1, 1);
    assertNull(rowCache.getRow(rowCacheKey));

    // Get is executed without the row cache; however, the cache is re-populated as a result
    table.get(get);
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Row cache is invalidated by the append operation
    assertNotNull(rowCache.getRow(rowCacheKey));
    Append append = new Append(rowKey);
    append.addColumn(CF1, Q1, Bytes.toBytes(0L));
    table.append(append);
    assertNull(rowCache.getRow(rowCacheKey));

    // Get is executed without the row cache; however, the cache is re-populated as a result
    table.get(get);
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Row cache is invalidated by the delete operation
    assertNotNull(rowCache.getRow(rowCacheKey));
    Delete delete = new Delete(rowKey);
    delete.addColumn(CF1, Q1);
    table.delete(delete);
    assertNull(rowCache.getRow(rowCacheKey));
  }

  @Test
  public void testPutWithTTL() throws Exception {
    // Cell-level TTL set via Put.setTTL is supported: the cached row is invalidated on hit when
    // the cell has expired.
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);

    Put put = new Put(rowKey).addColumn(CF1, Q1, "v".getBytes());
    put.setTTL(60_000);
    table.put(put);
    // Flush so that the next Get reads from HFile (memstore-only reads do not populate the cache)
    admin.flush(tableName);

    // First Get populates the cache
    Result first = table.get(new Get(rowKey));
    assertFalse(first.isEmpty());
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Advance time beyond the cell TTL
    ManualEnvironmentEdge edge = new ManualEnvironmentEdge();
    edge.setValue(EnvironmentEdgeManager.currentTime() + 120_000);
    EnvironmentEdgeManager.injectEdge(edge);
    try {
      // Cache hit detects expiration, evicts the row, and falls back to the read path. The
      // storage path also filters the expired cell, so the result is empty.
      long hitCount = rowCache.getHitCount();
      long missCount = rowCache.getMissCount();
      Result second = table.get(new Get(rowKey));
      assertTrue(second.isEmpty());
      // The expired row is counted as a miss, not as a hit
      assertEquals(hitCount, rowCache.getHitCount());
      assertEquals(missCount + 1, rowCache.getMissCount());
      assertNull(rowCache.getRow(rowCacheKey));
    } finally {
      EnvironmentEdgeManager.reset();
    }
  }

  @Test
  public void testCheckAndMutate() throws IOException {
    byte[] rowKey = "row".getBytes();
    Get get = new Get(rowKey);
    Result result;
    CheckAndMutate cam;
    CheckAndMutateResult camResult;

    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);

    // Put a row
    Put put1 = new Put(rowKey);
    put1.addColumn(CF1, Q1, "11".getBytes());
    put1.addColumn(CF1, Q2, "12".getBytes());
    table.put(put1);
    admin.flush(tableName);

    // Validate that the row cache is populated
    result = table.get(get);
    assertNotNull(rowCache.getRow(rowCacheKey));
    assertArrayEquals("11".getBytes(), result.getValue(CF1, Q1));
    assertArrayEquals("12".getBytes(), result.getValue(CF1, Q2));

    // The row cache is not invalidated when a checkAndMutate operation fails
    Put put2 = new Put(rowKey);
    put2.addColumn(CF1, Q2, "1212".getBytes());
    cam = CheckAndMutate.newBuilder(rowKey).ifEquals(CF1, Q2, "00".getBytes()).build(put2);
    camResult = table.checkAndMutate(cam);
    assertFalse(camResult.isSuccess());
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Validate that the row cache is populated
    result = table.get(get);
    assertNotNull(rowCache.getRow(rowCacheKey));
    assertArrayEquals("11".getBytes(), result.getValue(CF1, Q1));
    assertArrayEquals("12".getBytes(), result.getValue(CF1, Q2));

    // The row cache is invalidated by a checkAndMutate operation
    cam = CheckAndMutate.newBuilder(rowKey).ifEquals(CF1, Q2, "12".getBytes()).build(put2);
    camResult = table.checkAndMutate(cam);
    assertTrue(camResult.isSuccess());
    assertNull(rowCache.getRow(rowCacheKey));
  }

  @Test
  public void testCheckAndMutates() throws IOException {
    byte[] rowKey1 = "row1".getBytes();
    byte[] rowKey2 = "row2".getBytes();
    Get get1 = new Get(rowKey1);
    Get get2 = new Get(rowKey2);
    Result result1, result2;
    List<CheckAndMutate> cams;
    List<CheckAndMutateResult> camResults;

    RowCacheKey rowCacheKey1 = new RowCacheKey(region, rowKey1);
    RowCacheKey rowCacheKey2 = new RowCacheKey(region, rowKey2);

    // Put rows
    Put put1 = new Put(rowKey1);
    put1.addColumn(CF1, Q1, "111".getBytes());
    put1.addColumn(CF1, Q2, "112".getBytes());
    table.put(put1);
    Put put2 = new Put(rowKey2);
    put2.addColumn(CF1, Q1, "211".getBytes());
    put2.addColumn(CF1, Q2, "212".getBytes());
    table.put(put2);
    admin.flush(tableName);

    // Validate that the row caches are populated
    result1 = table.get(get1);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("111".getBytes(), result1.getValue(CF1, Q1));
    assertArrayEquals("112".getBytes(), result1.getValue(CF1, Q2));
    result2 = table.get(get2);
    assertNotNull(rowCache.getRow(rowCacheKey2));
    assertArrayEquals("211".getBytes(), result2.getValue(CF1, Q1));
    assertArrayEquals("212".getBytes(), result2.getValue(CF1, Q2));

    // The row caches are invalidated by checkAndMutate operations
    cams = new ArrayList<>();
    cams.add(CheckAndMutate.newBuilder(rowKey1).ifEquals(CF1, Q2, "112".getBytes()).build(put1));
    cams.add(CheckAndMutate.newBuilder(rowKey2).ifEquals(CF1, Q2, "212".getBytes()).build(put2));
    camResults = table.checkAndMutate(cams);
    assertTrue(camResults.get(0).isSuccess());
    assertTrue(camResults.get(1).isSuccess());
    assertNull(rowCache.getRow(rowCacheKey1));
    assertNull(rowCache.getRow(rowCacheKey2));
  }

  @Test
  public void testRowMutations() throws IOException {
    byte[] rowKey1 = "row1".getBytes();
    byte[] rowKey2 = "row2".getBytes();
    Get get1 = new Get(rowKey1);
    Get get2 = new Get(rowKey2);
    Result result1, result2;

    RowCacheKey rowCacheKey1 = new RowCacheKey(region, rowKey1);
    RowCacheKey rowCacheKey2 = new RowCacheKey(region, rowKey2);

    // Put rows
    Put put1 = new Put(rowKey1);
    put1.addColumn(CF1, Q1, "111".getBytes());
    put1.addColumn(CF1, Q2, "112".getBytes());
    table.put(put1);
    Put put2 = new Put(rowKey2);
    put2.addColumn(CF1, Q1, "211".getBytes());
    put2.addColumn(CF1, Q2, "212".getBytes());
    table.put(put2);
    admin.flush(tableName);

    // Validate that the row caches are populated
    result1 = table.get(get1);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("111".getBytes(), result1.getValue(CF1, Q1));
    assertArrayEquals("112".getBytes(), result1.getValue(CF1, Q2));
    result2 = table.get(get2);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("211".getBytes(), result2.getValue(CF1, Q1));
    assertArrayEquals("212".getBytes(), result2.getValue(CF1, Q2));

    // The row caches are invalidated by batch operation
    Put put12 = new Put(rowKey1);
    put12.addColumn(CF1, Q1, "111111".getBytes());
    Put put13 = new Put(rowKey1);
    put13.addColumn(CF1, Q2, "112112".getBytes());
    RowMutations rms = new RowMutations(rowKey1);
    rms.add(put12);
    rms.add(put13);
    CheckAndMutate cam =
      CheckAndMutate.newBuilder(rowKey1).ifEquals(CF1, Q1, "111".getBytes()).build(rms);
    table.checkAndMutate(cam);
    assertNull(rowCache.getRow(rowCacheKey1));
    assertNotNull(rowCache.getRow(rowCacheKey2));

    // Validate that the row caches are populated
    result1 = table.get(get1);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("111111".getBytes(), result1.getValue(CF1, Q1));
    assertArrayEquals("112112".getBytes(), result1.getValue(CF1, Q2));
    result2 = table.get(get2);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("211".getBytes(), result2.getValue(CF1, Q1));
    assertArrayEquals("212".getBytes(), result2.getValue(CF1, Q2));
  }

  @Test
  public void testBatch() throws IOException, InterruptedException {
    byte[] rowKey1 = "row1".getBytes();
    byte[] rowKey2 = "row2".getBytes();
    byte[] rowKey3 = "row3".getBytes();
    Get get1 = new Get(rowKey1);
    Get get2 = new Get(rowKey2);
    Get get3 = new Get(rowKey3);
    List<Row> batchOperations;
    Object[] results;

    RowCacheKey rowCacheKey1 = new RowCacheKey(region, rowKey1);
    RowCacheKey rowCacheKey2 = new RowCacheKey(region, rowKey2);
    RowCacheKey rowCacheKey3 = new RowCacheKey(region, rowKey3);

    // Put rows
    batchOperations = new ArrayList<>();
    Put put1 = new Put(rowKey1);
    put1.addColumn(CF1, Q1, "111".getBytes());
    put1.addColumn(CF1, Q2, "112".getBytes());
    batchOperations.add(put1);
    Put put2 = new Put(rowKey2);
    put2.addColumn(CF1, Q1, "211".getBytes());
    put2.addColumn(CF1, Q2, "212".getBytes());
    batchOperations.add(put2);
    Put put3 = new Put(rowKey3);
    put3.addColumn(CF1, Q1, "311".getBytes());
    put3.addColumn(CF1, Q2, "312".getBytes());
    batchOperations.add(put3);
    results = new Result[batchOperations.size()];
    table.batch(batchOperations, results);
    admin.flush(tableName);

    // Validate that the row caches are populated
    batchOperations = new ArrayList<>();
    batchOperations.add(get1);
    batchOperations.add(get2);
    batchOperations.add(get3);
    results = new Object[batchOperations.size()];
    table.batch(batchOperations, results);
    assertEquals(3, results.length);
    assertNotNull(rowCache.getRow(rowCacheKey1));
    assertArrayEquals("111".getBytes(), ((Result) results[0]).getValue(CF1, Q1));
    assertArrayEquals("112".getBytes(), ((Result) results[0]).getValue(CF1, Q2));
    assertNotNull(rowCache.getRow(rowCacheKey2));
    assertArrayEquals("211".getBytes(), ((Result) results[1]).getValue(CF1, Q1));
    assertArrayEquals("212".getBytes(), ((Result) results[1]).getValue(CF1, Q2));
    assertNotNull(rowCache.getRow(rowCacheKey3));
    assertArrayEquals("311".getBytes(), ((Result) results[2]).getValue(CF1, Q1));
    assertArrayEquals("312".getBytes(), ((Result) results[2]).getValue(CF1, Q2));

    // The row caches are invalidated by batch operation
    batchOperations = new ArrayList<>();
    batchOperations.add(put1);
    Put put2New = new Put(rowKey2);
    put2New.addColumn(CF1, Q1, "211211".getBytes());
    put2New.addColumn(CF1, Q2, "212".getBytes());
    CheckAndMutate cam =
      CheckAndMutate.newBuilder(rowKey2).ifEquals(CF1, Q1, "211".getBytes()).build(put2New);
    batchOperations.add(cam);
    results = new Object[batchOperations.size()];
    table.batch(batchOperations, results);
    assertEquals(2, results.length);
    assertNull(rowCache.getRow(rowCacheKey1));
    assertNull(rowCache.getRow(rowCacheKey2));
    assertNotNull(rowCache.getRow(rowCacheKey3));
  }

  @Test
  public void testGetFromMemstoreOnly() throws IOException, InterruptedException {
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);

    // Put a row into memstore only, not flushed to HFile yet
    Put put = new Put(rowKey);
    put.addColumn(CF1, Q1, Bytes.toBytes(0L));
    table.put(put);

    // Get from memstore only
    Get get = new Get(rowKey);
    table.get(get);

    // Validate that the row cache is not populated
    assertNull(rowCache.getRow(rowCacheKey));

    // Flush memstore to HFile, then get again
    admin.flush(tableName);
    get = new Get(rowKey);
    table.get(get);

    // Validate that the row cache is populated now
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Put another qualifier. And now the cells are in both memstore and HFile.
    put = new Put(rowKey);
    put.addColumn(CF1, Q2, Bytes.toBytes(0L));
    table.put(put);

    // Validate that the row cache is invalidated
    assertNull(rowCache.getRow(rowCacheKey));

    // Get from memstore and HFile
    get = new Get(rowKey);
    table.get(get);
    assertNotNull(rowCache.getRow(rowCacheKey));
  }

  @Test
  public void testBatchOfRowsInvalidatesEveryRow() throws IOException {
    byte[][] rowKeys = { "row1".getBytes(), "row2".getBytes() };
    for (byte[] rowKey : rowKeys) {
      table.put(new Put(rowKey).addColumn(CF1, Q1, "old".getBytes()));
    }
    admin.flush(tableName);
    for (byte[] rowKey : rowKeys) {
      table.get(new Get(rowKey));
      assertNotNull(rowCache.getRow(new RowCacheKey(region, rowKey)));
    }

    // Both rows go to the region in one batch
    List<Put> puts = new ArrayList<>();
    for (byte[] rowKey : rowKeys) {
      puts.add(new Put(rowKey).addColumn(CF1, Q1, "new".getBytes()));
    }
    table.put(puts);

    for (byte[] rowKey : rowKeys) {
      assertNull(rowCache.getRow(new RowCacheKey(region, rowKey)));
      assertArrayEquals("new".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
    }
  }

  @Test
  public void testMutateRowsWithLocks() throws IOException {
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);

    table.put(new Put(rowKey).addColumn(CF1, Q1, "v1".getBytes()));
    admin.flush(tableName);

    // Populate the row cache
    table.get(new Get(rowKey));
    assertNotNull(rowCache.getRow(rowCacheKey));

    // Mutate the row in the way MultiRowMutationEndpoint does
    Put put = new Put(rowKey).addColumn(CF1, Q1, "v2".getBytes());
    region.mutateRowsWithLocks(List.<Mutation> of(put), List.of(rowKey), HConstants.NO_NONCE,
      HConstants.NO_NONCE);

    // The row cache is invalidated, so the next get returns the new value
    assertNull(rowCache.getRow(rowCacheKey));
    assertArrayEquals("v2".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  @Test
  public void testGetWithMultipleVersions() throws Exception {
    // Keep multiple versions in CF1
    admin.modifyColumnFamily(tableName,
      ColumnFamilyDescriptorBuilder.newBuilder(CF1).setMaxVersions(3).build());
    region = TEST_UTIL.getRSForFirstRegionInTable(tableName).getRegions().stream()
      .filter(r -> r.getRegionInfo().getTable().equals(tableName)).findFirst().orElseThrow();

    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);
    table.put(new Put(rowKey).addColumn(CF1, Q1, 1L, "v1".getBytes()));
    table.put(new Put(rowKey).addColumn(CF1, Q1, 2L, "v2".getBytes()));
    admin.flush(tableName);

    // A get reading multiple versions does not populate the row cache
    Result result = table.get(new Get(rowKey).readVersions(3));
    assertEquals(2, result.getColumnCells(CF1, Q1).size());
    assertNull(rowCache.getRow(rowCacheKey));

    // A single version get populates the row cache
    result = table.get(new Get(rowKey));
    assertEquals(1, result.getColumnCells(CF1, Q1).size());
    assertNotNull(rowCache.getRow(rowCacheKey));

    // A get reading multiple versions is not served from the row cache
    result = table.get(new Get(rowKey).readVersions(3));
    assertEquals(2, result.getColumnCells(CF1, Q1).size());
  }

  @Test
  public void testMutationDuringGetDoesNotCacheStaleRow() throws IOException {
    byte[] rowKey = "row".getBytes();
    table.put(new Put(rowKey).addColumn(CF1, Q1, "v1".getBytes()));
    admin.flush(tableName);

    // Complete a mutation of the same row after the get has read the row but before the get
    // populates the row cache
    RowCache spy = Mockito.spy(rowCache);
    Mockito.doAnswer(invocation -> {
      region.put(new Put(rowKey).addColumn(CF1, Q1, "v2".getBytes()));
      return invocation.callRealMethod();
    }).when(spy).cache(Mockito.<List<Cell>> any(), Mockito.any(RowCacheKey.class), Mockito.any());
    region.setRowCache(spy);
    try {
      // The get started before the mutation, so it returns the old value
      assertArrayEquals("v1".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
    } finally {
      region.setRowCache(rowCache);
    }

    // The old value read by the get is not cached
    assertArrayEquals("v2".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  @Test
  public void testMutationInProgressAtGetStartDoesNotCacheStaleRow() throws IOException {
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);
    table.put(new Put(rowKey).addColumn(CF1, Q1, "v1".getBytes()));
    admin.flush(tableName);

    // A mutation of the row is in progress when the get starts, and it completes after the get has
    // read the row but before the get populates the row cache
    RowCache spy = Mockito.spy(rowCache);
    Mockito.doAnswer(invocation -> {
      spy.createRowLevelBarrier(rowCacheKey);
      return invocation.callRealMethod();
    }).when(spy).startLoad(Mockito.any(RowCacheKey.class));
    Mockito.doAnswer(invocation -> {
      // Write the row without another barrier, as the barrier above stands for this mutation
      region.setRowCache(null);
      try {
        region.put(new Put(rowKey).addColumn(CF1, Q1, "v2".getBytes()));
      } finally {
        region.setRowCache(spy);
      }
      spy.removeRowLevelBarrier(rowCacheKey);
      return invocation.callRealMethod();
    }).when(spy).cache(Mockito.<List<Cell>> any(), Mockito.any(RowCacheKey.class), Mockito.any());
    region.setRowCache(spy);
    try {
      assertArrayEquals("v1".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
    } finally {
      region.setRowCache(rowCache);
    }

    // The old value read by the get is not cached
    assertArrayEquals("v2".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  /**
   * Runs {@link #onPreCommitStoreFile} when a bulk load is about to add its files, after the row
   * cache sequence number of the region has been increased.
   */
  public static class BulkLoadHook implements RegionCoprocessor, RegionObserver {
    static volatile Runnable onPreCommitStoreFile;

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void preCommitStoreFile(ObserverContext<? extends RegionCoprocessorEnvironment> ctx,
      byte[] family, List<Pair<Path, Path>> pairs) {
      Runnable hook = onPreCommitStoreFile;
      if (hook != null) {
        hook.run();
      }
    }
  }

  @Test
  public void testGetDuringBulkLoadDoesNotCacheStaleRow() throws Exception {
    addCoprocessor(BulkLoadHook.class);

    byte[] rowKey = TestHRegionServerBulkLoad.rowkey(0);
    table.put(new Put(rowKey).addColumn(CF1, Q1, "old".getBytes()));
    admin.flush(tableName);

    // Bulk load a single family, so that the bulk load takes the region read lock and the get
    // below runs during it
    Path dir = TEST_UTIL.getDataTestDirOnTestFS(tableName.getNameAsString());
    TestHRegionServerBulkLoad.createHFile(TEST_UTIL.getTestFileSystem(),
      new Path(new Path(dir, Bytes.toString(CF1)), "hfile"), CF1, Q1, "new".getBytes(), 1);

    // A get during the bulk load reads the row before the bulk-loaded file is added, and does not
    // populate the row cache
    AtomicReference<Result> getDuringBulkLoad = new AtomicReference<>();
    AtomicReference<RowCells> rowCachedDuringBulkLoad = new AtomicReference<>();
    BulkLoadHook.onPreCommitStoreFile = () -> {
      BulkLoadHook.onPreCommitStoreFile = null;
      try {
        getDuringBulkLoad.set(table.get(new Get(rowKey)));
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      rowCachedDuringBulkLoad.set(rowCache.getRow(new RowCacheKey(region, rowKey)));
    };
    try {
      new BulkLoadHFilesTool(TEST_UTIL.getConfiguration()).bulkLoad(tableName, dir);
    } finally {
      BulkLoadHook.onPreCommitStoreFile = null;
    }
    assertArrayEquals("old".getBytes(), getDuringBulkLoad.get().getValue(CF1, Q1));
    assertNull(rowCachedDuringBulkLoad.get());

    // The old row read during the bulk load is not served from the row cache
    assertArrayEquals("new".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  @Test
  public void testGetAfterBulkLoadAddsFilesDoesNotServeCachedRow() throws Exception {
    byte[] rowKey = TestHRegionServerBulkLoad.rowkey(0);
    cacheOldRow(rowKey);
    HStore store = region.getStore(CF1);
    int storeFileCount = store.getStorefilesCount();

    Path dir = TEST_UTIL.getDataTestDirOnTestFS(tableName.getNameAsString());
    TestHRegionServerBulkLoad.createHFile(TEST_UTIL.getTestFileSystem(),
      new Path(new Path(dir, Bytes.toString(CF1)), "hfile"), CF1, Q1, "new".getBytes(), 1);

    // A get after the bulk-loaded file is added, before the bulk load finishes, reads the new row
    // rather than the row cached before the bulk load. No coprocessor hook runs at that point, so
    // the get runs when the row cache sequence number is changed after the file is added.
    AtomicReference<Result> getDuringBulkLoad = new AtomicReference<>();
    RowCache spy = Mockito.spy(rowCache);
    Mockito.doAnswer(invocation -> {
      if (store.getStorefilesCount() > storeFileCount && getDuringBulkLoad.get() == null) {
        getDuringBulkLoad.set(table.get(new Get(rowKey)));
      }
      return invocation.callRealMethod();
    }).when(spy).increaseRowCacheSeqNum(Mockito.any(HRegion.class));
    region.setRowCache(spy);
    try {
      new BulkLoadHFilesTool(TEST_UTIL.getConfiguration()).bulkLoad(tableName, dir);
    } finally {
      region.setRowCache(rowCache);
    }
    assertNotNull(getDuringBulkLoad.get());
    assertArrayEquals("new".getBytes(), getDuringBulkLoad.get().getValue(CF1, Q1));
  }

  @Test
  public void testGetAfterBulkLoadAddsFilesDoesNotServeRowCachedDuringBulkLoad() throws Exception {
    addCoprocessor(BulkLoadHook.class);

    byte[] rowKey = TestHRegionServerBulkLoad.rowkey(0);
    table.put(new Put(rowKey).addColumn(CF1, Q1, "old".getBytes()));
    admin.flush(tableName);
    HStore store = region.getStore(CF1);
    int storeFileCount = store.getStorefilesCount();

    // A single family bulk load takes the region read lock, so gets run during it
    Path dir = TEST_UTIL.getDataTestDirOnTestFS(tableName.getNameAsString());
    TestHRegionServerBulkLoad.createHFile(TEST_UTIL.getTestFileSystem(),
      new Path(new Path(dir, Bytes.toString(CF1)), "hfile"), CF1, Q1, "new".getBytes(), 1);

    // A get before the bulk-loaded file is added reads the old row, and a get after the file is
    // added, before the bulk load finishes, must read the new row rather than the old one
    AtomicReference<Result> getBeforeFileAdded = new AtomicReference<>();
    AtomicReference<Result> getAfterFileAdded = new AtomicReference<>();
    BulkLoadHook.onPreCommitStoreFile = () -> {
      BulkLoadHook.onPreCommitStoreFile = null;
      try {
        getBeforeFileAdded.set(table.get(new Get(rowKey)));
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    };
    RowCache spy = Mockito.spy(rowCache);
    Mockito.doAnswer(invocation -> {
      if (store.getStorefilesCount() > storeFileCount && getAfterFileAdded.get() == null) {
        getAfterFileAdded.set(table.get(new Get(rowKey)));
      }
      return invocation.callRealMethod();
    }).when(spy).increaseRowCacheSeqNum(Mockito.any(HRegion.class));
    region.setRowCache(spy);
    try {
      new BulkLoadHFilesTool(TEST_UTIL.getConfiguration()).bulkLoad(tableName, dir);
    } finally {
      BulkLoadHook.onPreCommitStoreFile = null;
      region.setRowCache(rowCache);
    }
    assertArrayEquals("old".getBytes(), getBeforeFileAdded.get().getValue(CF1, Q1));
    assertArrayEquals("new".getBytes(), getAfterFileAdded.get().getValue(CF1, Q1));

    // The region uses the row cache again after the bulk load
    assertArrayEquals("new".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
    assertNotNull(rowCache.getRow(new RowCacheKey(region, rowKey)));
  }

  @Test
  public void testBulkLoadCalledOnRegionInvalidatesRowCache() throws Exception {
    byte[] rowKey = TestHRegionServerBulkLoad.rowkey(0);
    cacheOldRow(rowKey);

    // A coprocessor can bulk load through the region without the RPC of the region server
    Path hfile = new Path(TEST_UTIL.getDataTestDirOnTestFS(tableName.getNameAsString()), "hfile");
    TestHRegionServerBulkLoad.createHFile(TEST_UTIL.getTestFileSystem(), hfile, CF1, Q1,
      "new".getBytes(), 1);
    region.bulkLoadHFiles(List.of(new Pair<>(CF1, hfile.toString())), true, null);

    assertArrayEquals("new".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  @Test
  public void testRefreshStoreFilesCalledOnStoreInvalidatesRowCache() throws Exception {
    byte[] rowKey = TestHRegionServerBulkLoad.rowkey(0);
    cacheOldRow(rowKey);

    // A store file added to the store directory becomes visible when the store is refreshed,
    // which a coprocessor can do without the refreshHFiles procedure
    Path storeDir = region.getRegionFileSystem().getStoreDir(Bytes.toString(CF1));
    TestHRegionServerBulkLoad.createHFile(TEST_UTIL.getTestFileSystem(),
      new Path(storeDir, UUID.randomUUID().toString().replace("-", "")), CF1, Q1, "new".getBytes(),
      1);
    region.getStore(CF1).refreshStoreFiles();

    assertArrayEquals("new".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
  }

  /**
   * Writes an old value of the row to a store file and caches the row.
   */
  private void cacheOldRow(byte[] rowKey) throws IOException {
    table.put(new Put(rowKey).addColumn(CF1, Q1, "old".getBytes()));
    admin.flush(tableName);
    assertArrayEquals("old".getBytes(), table.get(new Get(rowKey)).getValue(CF1, Q1));
    assertNotNull(rowCache.getRow(new RowCacheKey(region, rowKey)));
  }

  private void addCoprocessor(Class<? extends RegionCoprocessor> coprocessor) throws Exception {
    admin.modifyTable(TableDescriptorBuilder.newBuilder(admin.getDescriptor(tableName))
      .setCoprocessor(coprocessor.getName()).build());
    region = TEST_UTIL.getRSForFirstRegionInTable(tableName).getRegions().stream()
      .filter(r -> r.getRegionInfo().getTable().equals(tableName)).findFirst().orElseThrow();
  }

  /**
   * Adds {@link #addedMutation} to a batch that mutates {@link #triggerRow}.
   */
  public static class AddMutationObserver implements RegionCoprocessor, RegionObserver {
    static volatile byte[] triggerRow;
    static volatile Mutation addedMutation;

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void preBatchMutate(ObserverContext<? extends RegionCoprocessorEnvironment> c,
      MiniBatchOperationInProgress<Mutation> miniBatchOp) {
      for (int i = 0; i < miniBatchOp.size(); i++) {
        if (triggerRow != null && Bytes.equals(triggerRow, miniBatchOp.getOperation(i).getRow())) {
          miniBatchOp.addOperationsFromCP(i, new Mutation[] { addedMutation });
        }
      }
    }
  }

  @Test
  public void testRowAddedByCoprocessorIsInvalidated() throws Exception {
    addCoprocessor(AddMutationObserver.class);
    byte[] triggerRow = "trigger".getBytes();
    byte[] addedRow = "added".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, addedRow);
    table.put(new Put(addedRow).addColumn(CF1, Q1, "v1".getBytes()));
    admin.flush(tableName);
    table.get(new Get(addedRow));
    assertNotNull(rowCache.getRow(rowCacheKey));

    // A coprocessor writes the cached row along with another row
    AddMutationObserver.addedMutation = new Put(addedRow).addColumn(CF1, Q1, "v2".getBytes());
    AddMutationObserver.triggerRow = triggerRow;
    try {
      table.put(new Put(triggerRow).addColumn(CF1, Q1, "v".getBytes()));
    } finally {
      AddMutationObserver.triggerRow = null;
      AddMutationObserver.addedMutation = null;
    }

    // The row written by the coprocessor is invalidated
    assertNull(rowCache.getRow(rowCacheKey));
    assertArrayEquals("v2".getBytes(), table.get(new Get(addedRow)).getValue(CF1, Q1));
  }

  @Test
  public void testCacheHitChecksRegionState() throws Exception {
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);
    table.put(new Put(rowKey).addColumn(CF1, Q1, "v".getBytes()));
    admin.flush(tableName);
    table.get(new Get(rowKey));
    assertNotNull(rowCache.getRow(rowCacheKey));

    // A region that does not serve reads does not serve the cached row either
    Get get = new Get(rowKey);
    region.prepareGet(get);
    region.setReadsEnabled(false);
    try {
      assertThrows(IOException.class, () -> region.getScannerWithResults(get, new Scan(get),
        new ArrayList<>(), Mockito.mock(RpcCallContext.class)));
    } finally {
      region.setReadsEnabled(true);
    }
  }

  @Test
  public void testMultiGetDoesNotCacheMemStoreOnlyRow() throws IOException {
    // The memstore row is outside the key range of the HFile, so its Get scans no block
    byte[] flushedRow = "flushed".getBytes();
    byte[] memStoreRow = "memstore".getBytes();
    table.put(new Put(flushedRow).addColumn(CF1, Q1, "v".getBytes()));
    admin.flush(tableName);
    table.put(new Put(memStoreRow).addColumn(CF1, Q1, "v".getBytes()));

    // In one multi request, the get of the flushed row scans blocks before the other get
    table.get(List.of(new Get(flushedRow), new Get(memStoreRow)));

    assertNotNull(rowCache.getRow(new RowCacheKey(region, flushedRow)));
    assertNull(rowCache.getRow(new RowCacheKey(region, memStoreRow)));
  }

  /**
   * Adds {@link #cell} to the results of a Get without bypassing the Get.
   */
  public static class AddCellOnGetObserver implements RegionCoprocessor, RegionObserver {
    static volatile Cell cell;

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void preGetOp(ObserverContext<? extends RegionCoprocessorEnvironment> c, Get get,
      List<Cell> result) {
      Cell added = cell;
      if (added != null) {
        result.add(added);
      }
    }
  }

  @Test
  public void testCellsAddedByCoprocessorBeforeGetAreNotCached() throws Exception {
    addCoprocessor(AddCellOnGetObserver.class);
    byte[] rowKey = "row".getBytes();
    RowCacheKey rowCacheKey = new RowCacheKey(region, rowKey);
    table.put(new Put(rowKey).addColumn(CF1, Q1, "v".getBytes()));
    admin.flush(tableName);

    AddCellOnGetObserver.cell = new KeyValue(rowKey, CF2, Q2, "cp".getBytes());
    try {
      assertEquals(2, table.get(new Get(rowKey)).rawCells().length);
      // The cell added by the coprocessor is not served twice
      assertEquals(2, table.get(new Get(rowKey)).rawCells().length);
      assertNull(rowCache.getRow(rowCacheKey));
    } finally {
      AddCellOnGetObserver.cell = null;
    }
  }
}
