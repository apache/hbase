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
package org.apache.hadoop.hbase.quotas;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.ChoreService;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.metrics.ScanMetrics;
import org.apache.hadoop.hbase.regionserver.RegionServerServices;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.HBaseProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.QuotaProtos;

/**
 * Verifies that {@link QuotaCache} retries failed quota table loads on the configured retry cadence
 * and stops retrying once a reload succeeds.
 */
@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestQuotaCacheRefreshRetry {

  private static final TableName TABLE = TableName.valueOf("my_table");
  private static final int RETRY_PERIOD_MS = 100;

  @Test
  public void testFailedFirstLoadIsRetried() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    // Retain the long default refresh period while using a short retry cadence for failures.
    conf.setInt(QuotaCache.REFRESH_RETRY_CONF_KEY, RETRY_PERIOD_MS);

    QuotaProtos.Quotas quotas = QuotaProtos.Quotas.newBuilder()
      .setThrottle(QuotaProtos.Throttle.newBuilder()
        .setReadNum(QuotaProtos.TimedQuota.newBuilder().setTimeUnit(HBaseProtos.TimeUnit.MINUTES)
          .setSoftLimit(3737).setScope(QuotaProtos.QuotaScope.MACHINE).build())
        .build())
      .build();
    Result tableQuotaRow = Result.create(
      new Cell[] { new KeyValue(QuotaUtil.getTableRowKey(TABLE), QuotaUtil.QUOTA_FAMILY_INFO,
        QuotaUtil.QUOTA_QUALIFIER_SETTINGS, QuotaUtil.quotasToData(quotas)) });

    Table table = mock(Table.class);
    when(table.get(any(Get.class))).thenReturn(Result.EMPTY_RESULT);
    when(table.getScanner(any(Scan.class))).thenAnswer(invocation -> {
      Scan scan = invocation.getArgument(0);
      boolean tableScan =
        Bytes.startsWith(scan.getStartRow(), QuotaUtil.QUOTA_TABLE_ROW_KEY_PREFIX);
      return new ListResultScanner(
        tableScan ? Collections.singletonList(tableQuotaRow) : Collections.emptyList());
    });

    AtomicBoolean quotaTableReadable = new AtomicBoolean(false);
    AtomicInteger quotaTableReads = new AtomicInteger();
    Connection connection = mock(Connection.class);
    when(connection.getTable(any(TableName.class))).thenAnswer(invocation -> {
      quotaTableReads.incrementAndGet();
      if (!quotaTableReadable.get()) {
        throw new IOException("quota table is not available");
      }
      return table;
    });
    when(connection.getAdmin()).thenThrow(new IOException("admin is not available"));

    ChoreService choreService = new ChoreService(getClass().getSimpleName());
    RegionServerServices rsServices = mock(RegionServerServices.class);
    when(rsServices.getConfiguration()).thenReturn(conf);
    when(rsServices.getConnection()).thenReturn(connection);
    when(rsServices.getChoreService()).thenReturn(choreService);

    QuotaCache quotaCache = new QuotaCache(rsServices);
    try {
      quotaCache.start();

      // Initial load fails while hbase:quota is unavailable, leaving limits unpopulated.
      assertEquals(Long.MAX_VALUE, quotaCache.getTableLimiter(TABLE).getReadNumLimit());
      assertTrue(quotaCache.isRefreshFailed());
      // Each reload performs five hbase:quota reads.
      // Confirm retries continue while unavailable.
      Waiter.waitFor(conf, 30_000, () -> quotaTableReads.get() >= 15);
      assertTrue(quotaCache.isRefreshFailed());

      // Once hbase:quota becomes readable, the retry chore loads the configured throttle.
      quotaTableReadable.set(true);
      Waiter.waitFor(conf, 30_000, () -> !quotaCache.isRefreshFailed());
      assertEquals(3737, quotaCache.getTableLimiter(TABLE).getReadNumLimit());

      // No additional retry loads should occur after a successful reload.
      int reads = quotaTableReads.get();
      Thread.sleep(10 * RETRY_PERIOD_MS);
      assertEquals(reads, quotaTableReads.get());
    } finally {
      quotaCache.stop("test complete");
      choreService.shutdown();
    }
  }

  @Test
  public void testFailedFirstScanIsRetried() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(QuotaCache.REFRESH_RETRY_CONF_KEY, RETRY_PERIOD_MS);

    QuotaProtos.Quotas quotas = QuotaProtos.Quotas.newBuilder()
      .setThrottle(QuotaProtos.Throttle.newBuilder()
        .setReadNum(QuotaProtos.TimedQuota.newBuilder().setTimeUnit(HBaseProtos.TimeUnit.MINUTES)
          .setSoftLimit(3737).setScope(QuotaProtos.QuotaScope.MACHINE).build())
        .build())
      .build();
    Result tableQuotaRow = Result.create(
      new Cell[] { new KeyValue(QuotaUtil.getTableRowKey(TABLE), QuotaUtil.QUOTA_FAMILY_INFO,
        QuotaUtil.QUOTA_QUALIFIER_SETTINGS, QuotaUtil.quotasToData(quotas)) });

    // The table and its scanners are handed out without error, as they are by the connection of
    // a RegionServer. A read error is only reported once the scan results are iterated.
    ResultScanner failingScanner = mock(ResultScanner.class);
    when(failingScanner.next()).thenThrow(new IOException("quota table is not available"));
    when(failingScanner.iterator()).thenCallRealMethod();

    AtomicBoolean quotaTableReadable = new AtomicBoolean(false);
    AtomicInteger quotaTableScans = new AtomicInteger();
    Table table = mock(Table.class);
    when(table.get(any(Get.class))).thenReturn(Result.EMPTY_RESULT);
    when(table.getScanner(any(Scan.class))).thenAnswer(invocation -> {
      quotaTableScans.incrementAndGet();
      if (!quotaTableReadable.get()) {
        return failingScanner;
      }
      Scan scan = invocation.getArgument(0);
      boolean tableScan =
        Bytes.startsWith(scan.getStartRow(), QuotaUtil.QUOTA_TABLE_ROW_KEY_PREFIX);
      return new ListResultScanner(
        tableScan ? Collections.singletonList(tableQuotaRow) : Collections.emptyList());
    });
    Connection connection = mock(Connection.class);
    when(connection.getTable(any(TableName.class))).thenReturn(table);
    when(connection.getAdmin()).thenThrow(new IOException("admin is not available"));

    ChoreService choreService = new ChoreService(getClass().getSimpleName());
    RegionServerServices rsServices = mock(RegionServerServices.class);
    when(rsServices.getConfiguration()).thenReturn(conf);
    when(rsServices.getConnection()).thenReturn(connection);
    when(rsServices.getChoreService()).thenReturn(choreService);

    QuotaCache quotaCache = new QuotaCache(rsServices);
    try {
      quotaCache.start();

      // Initial load fails while hbase:quota cannot be scanned, leaving limits unpopulated.
      assertEquals(Long.MAX_VALUE, quotaCache.getTableLimiter(TABLE).getReadNumLimit());
      assertTrue(quotaCache.isRefreshFailed());
      // Each reload performs four hbase:quota scans.
      // Confirm retries continue while unavailable.
      Waiter.waitFor(conf, 30_000, () -> quotaTableScans.get() >= 12);
      assertTrue(quotaCache.isRefreshFailed());

      // Once hbase:quota can be scanned, the retry chore loads the configured throttle.
      quotaTableReadable.set(true);
      Waiter.waitFor(conf, 30_000, () -> !quotaCache.isRefreshFailed());
      assertEquals(3737, quotaCache.getTableLimiter(TABLE).getReadNumLimit());
    } finally {
      quotaCache.stop("test complete");
      choreService.shutdown();
    }
  }

  private static final class ListResultScanner implements ResultScanner {
    private final Iterator<Result> results;

    ListResultScanner(List<Result> results) {
      this.results = results.iterator();
    }

    @Override
    public Result next() {
      return results.hasNext() ? results.next() : null;
    }

    @Override
    public void close() {
    }

    @Override
    public boolean renewLease() {
      return false;
    }

    @Override
    public ScanMetrics getScanMetrics() {
      return null;
    }
  }
}
