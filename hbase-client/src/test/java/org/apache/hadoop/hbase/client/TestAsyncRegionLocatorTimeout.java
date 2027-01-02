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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.exceptions.TimeoutIOException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;
import org.apache.hbase.thirdparty.io.netty.util.HashedWheelTimer;

/**
 * Verify per-caller timeout isolation and timer cleanup in {@link AsyncRegionLocator} using a stub
 * registry whose meta lookup future is completed manually.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncRegionLocatorTimeout {

  private static final Configuration CONF = HBaseConfiguration.create();

  private final CompletableFuture<RegionLocations> metaLocsFuture = new CompletableFuture<>();

  private RegionLocations metaLocs;

  private AsyncConnectionImpl conn;

  private HashedWheelTimer timer;

  private AsyncRegionLocator locator;

  @BeforeEach
  public void setUp() throws IOException {
    RegionInfo metaRegionInfo = RegionInfoBuilder.newBuilder(TableName.META_TABLE_NAME).build();
    metaLocs = new RegionLocations(new HRegionLocation(metaRegionInfo,
      ServerName.valueOf("127.0.0.1", 12345, EnvironmentEdgeManager.currentTime())));
    User user = UserProvider.instantiate(CONF).getCurrent();
    conn = new AsyncConnectionImpl(CONF, new DoNothingConnectionRegistry(CONF, user) {

      @Override
      public CompletableFuture<RegionLocations> getMetaRegionLocations() {
        return metaLocsFuture;
      }
    }, "test", null, user);
    // Use a dedicated timer so pending timeout assertions reflect only this locator's tasks.
    timer = new HashedWheelTimer(10, TimeUnit.MILLISECONDS);
    locator = new AsyncRegionLocator(conn, timer);
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (timer != null) {
      timer.stop();
    }
    Closeables.close(conn, true);
  }

  /** Verify that one caller timing out does not fail other callers sharing the same lookup. */
  @Test
  public void testTimeoutDoesNotFailOtherWaiters() throws Exception {
    CompletableFuture<RegionLocations> withTimeout =
      locator.getRegionLocations(TableName.META_TABLE_NAME, HConstants.EMPTY_START_ROW,
        RegionLocateType.CURRENT, false, TimeUnit.MILLISECONDS.toNanos(100));
    CompletableFuture<HRegionLocation> noTimeout = locator.getRegionLocation(
      TableName.META_TABLE_NAME, HConstants.EMPTY_START_ROW, RegionLocateType.CURRENT, false, -1L);
    ExecutionException e = assertThrows(ExecutionException.class, withTimeout::get);
    assertThat(e.getCause(), instanceOf(TimeoutIOException.class));
    assertFalse(noTimeout.isDone(), "a timeout of another caller must not fail this caller");
    assertFalse(metaLocsFuture.isDone());
    metaLocsFuture.complete(metaLocs);
    assertEquals(metaLocs.getDefaultRegionLocation(), noTimeout.get(10, TimeUnit.SECONDS));
  }

  /** Verify that completing a lookup cancels its scheduled timeout task. */
  @Test
  public void testTimerCancelledOnSuccess() throws Exception {
    CompletableFuture<RegionLocations> plural =
      locator.getRegionLocations(TableName.META_TABLE_NAME, HConstants.EMPTY_START_ROW,
        RegionLocateType.CURRENT, false, TimeUnit.MINUTES.toNanos(10));
    CompletableFuture<HRegionLocation> single = locator.getRegionLocation(TableName.META_TABLE_NAME,
      HConstants.EMPTY_START_ROW, RegionLocateType.CURRENT, false, TimeUnit.MINUTES.toNanos(10));
    assertEquals(2, timer.pendingTimeouts());
    metaLocsFuture.complete(metaLocs);
    assertEquals(metaLocs, plural.get(10, TimeUnit.SECONDS));
    assertEquals(metaLocs.getDefaultRegionLocation(), single.get(10, TimeUnit.SECONDS));
    // Wait for the timer wheel to purge cancelled tasks on its next tick.
    Waiter.waitFor(CONF, 5000, () -> timer.pendingTimeouts() == 0);
  }
}
