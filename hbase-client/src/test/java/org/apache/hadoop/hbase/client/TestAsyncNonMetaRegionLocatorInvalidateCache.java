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
package org.apache.hadoop.hbase.client;

import static org.apache.hadoop.hbase.client.ConnectionConfiguration.HBASE_CLIENT_META_CACHE_INVALIDATE_INTERVAL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.io.netty.util.HashedWheelTimer;

/**
 * Verify error handling of periodic meta cache invalidation in {@link AsyncNonMetaRegionLocator},
 * and that it stops once the connection is closed.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncNonMetaRegionLocatorInvalidateCache {

  private static final long INTERVAL_MS = 50;

  private static final TableName FAILING_TABLE = TableName.valueOf("failing");

  private static final TableName DISABLED_TABLE = TableName.valueOf("disabled");

  private static final TableName NORMAL_TABLE = TableName.valueOf("normal");

  private final Configuration conf = HBaseConfiguration.create();

  private final AtomicBoolean closed = new AtomicBoolean(false);

  private final AtomicInteger failingCalls = new AtomicInteger();

  private final AtomicInteger normalCalls = new AtomicInteger();

  private HashedWheelTimer timer;

  private AsyncConnectionImpl conn;

  @BeforeEach
  public void setUp() {
    conf.setLong(HBASE_CLIENT_META_CACHE_INVALIDATE_INTERVAL, INTERVAL_MS);
    timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);
    AsyncAdmin admin = mock(AsyncAdmin.class);
    when(admin.isTableDisabled(any())).thenAnswer(invocation -> {
      TableName tableName = invocation.getArgument(0);
      if (tableName.equals(FAILING_TABLE)) {
        failingCalls.incrementAndGet();
        return FutureUtils.failedFuture(new IOException("Injected table state error"));
      }
      if (tableName.equals(NORMAL_TABLE)) {
        normalCalls.incrementAndGet();
        return CompletableFuture.completedFuture(false);
      }
      return CompletableFuture.completedFuture(tableName.equals(DISABLED_TABLE));
    });
    conn = mock(AsyncConnectionImpl.class);
    when(conn.getConfiguration()).thenReturn(conf);
    when(conn.getConnectionMetrics()).thenReturn(Optional.empty());
    when(conn.getAdmin()).thenReturn(admin);
    when(conn.isClosed()).thenAnswer(invocation -> closed.get());
  }

  @AfterEach
  public void tearDown() {
    timer.stop();
  }

  private static void cacheLocation(AsyncNonMetaRegionLocator locator, TableName tableName) {
    RegionInfo region = RegionInfoBuilder.newBuilder(tableName).build();
    locator
      .addLocationToCache(new HRegionLocation(region, ServerName.valueOf("127.0.0.1", 16020, 1L)));
  }

  /**
   * Verify that a table state lookup error neither aborts the current pass nor stops subsequent
   * scheduled passes.
   */
  @Test
  public void testTaskContinuesAfterTableStateError() throws Exception {
    AsyncNonMetaRegionLocator locator = new AsyncNonMetaRegionLocator(conn, timer);
    cacheLocation(locator, FAILING_TABLE);
    cacheLocation(locator, DISABLED_TABLE);

    Waiter.waitFor(conf, 10000, () -> failingCalls.get() >= 3);
    assertEquals(0, locator.getNumberOfCachedRegionLocations(DISABLED_TABLE));
    assertEquals(1, locator.getNumberOfCachedRegionLocations(FAILING_TABLE));
    closed.set(true);
  }

  /** Verify that no further pass is run or scheduled once the connection is closed. */
  @Test
  public void testTaskStopsAfterClose() throws Exception {
    AsyncNonMetaRegionLocator locator = new AsyncNonMetaRegionLocator(conn, timer);
    cacheLocation(locator, NORMAL_TABLE);

    Waiter.waitFor(conf, 10000, () -> normalCalls.get() >= 2);
    closed.set(true);
    // The timeout which is already pending still fires once, and then nothing is scheduled again.
    Waiter.waitFor(conf, 10000, () -> timer.pendingTimeouts() == 0);
    int callsAfterClose = normalCalls.get();
    Thread.sleep(INTERVAL_MS * 10);
    assertEquals(callsAfterClose, normalCalls.get());
    assertEquals(0, timer.pendingTimeouts());
  }
}
