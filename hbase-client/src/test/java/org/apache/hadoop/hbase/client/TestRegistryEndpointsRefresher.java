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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.Uninterruptibles;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestRegistryEndpointsRefresher {

  private static final String INITIAL_DELAY_SECS_CONFIG_NAME =
    "hbase.test.registry.initial.delay.secs";
  private static final String INTERVAL_SECS_CONFIG_NAME =
    "hbase.test.registry.refresh.interval.secs";
  private static final String MIN_INTERVAL_SECS_CONFIG_NAME =
    "hbase.test.registry.refresh.min.interval.secs";

  private Configuration conf;
  private RegistryEndpointsRefresher refresher;
  private AtomicInteger refreshCallCounter;
  private CopyOnWriteArrayList<Long> callTimestamps;

  @BeforeEach
  public void setUp() {
    conf = HBaseConfiguration.create();
    refreshCallCounter = new AtomicInteger(0);
    callTimestamps = new CopyOnWriteArrayList<>();
  }

  @AfterEach
  public void tearDown() {
    if (refresher != null) {
      refresher.stop();
    }
  }

  private void refresh() {
    refreshCallCounter.incrementAndGet();
    callTimestamps.add(EnvironmentEdgeManager.currentTime());
  }

  private void createRefresher(long initialDelaySecs, long intervalSecs, long minIntervalSecs) {
    conf.setLong(INITIAL_DELAY_SECS_CONFIG_NAME, initialDelaySecs);
    conf.setLong(INTERVAL_SECS_CONFIG_NAME, intervalSecs);
    conf.setLong(MIN_INTERVAL_SECS_CONFIG_NAME, minIntervalSecs);
    refresher = RegistryEndpointsRefresher.create(conf, INITIAL_DELAY_SECS_CONFIG_NAME,
      INTERVAL_SECS_CONFIG_NAME, MIN_INTERVAL_SECS_CONFIG_NAME, this::refresh);
  }

  @Test
  public void testDisableRefresh() {
    conf.setLong(INTERVAL_SECS_CONFIG_NAME, -1);
    assertNull(RegistryEndpointsRefresher.create(conf, INTERVAL_SECS_CONFIG_NAME,
      INTERVAL_SECS_CONFIG_NAME, MIN_INTERVAL_SECS_CONFIG_NAME, this::refresh));
  }

  @Test
  public void testInitialDelay() throws InterruptedException {
    createRefresher(1, 10, 0);
    // Wait for 2 seconds to see that at least 1 refresh have been made since the initial delay is 1
    // seconds
    Waiter.waitFor(conf, 2000, () -> refreshCallCounter.get() == 1);
    // Sleep more 5 seconds to make sure we have not made new calls since the interval is 10 seconds
    Thread.sleep(5000);
    assertEquals(1, refreshCallCounter.get());
  }

  @Test
  public void testDefaultInitialDelay() throws InterruptedException {
    // With initial delay unset, the default delay is one-tenth of the 10-second refresh interval.
    conf.setLong(INTERVAL_SECS_CONFIG_NAME, 10);
    conf.setLong(MIN_INTERVAL_SECS_CONFIG_NAME, 0);
    long startTime = EnvironmentEdgeManager.currentTime();
    refresher = RegistryEndpointsRefresher.create(conf, INITIAL_DELAY_SECS_CONFIG_NAME,
      INTERVAL_SECS_CONFIG_NAME, MIN_INTERVAL_SECS_CONFIG_NAME, this::refresh);
    Waiter.waitFor(conf, 5000, () -> refreshCallCounter.get() == 1);
    long firstRefreshDelayMs = callTimestamps.get(0) - startTime;
    assertTrue(firstRefreshDelayMs >= 900, String.valueOf(firstRefreshDelayMs));
    // Confirm no second refresh fires within the 10-second periodic interval.
    Thread.sleep(3000);
    assertEquals(1, refreshCallCounter.get());
  }

  @Test
  public void testPeriodicMasterEndPointRefresh() {
    // Refresh every 1 second.
    createRefresher(1, 1, 0);
    // Wait for > 3 seconds to see that at least 3 refresh have been made.
    Waiter.waitFor(conf, 5000, () -> refreshCallCounter.get() > 3);
  }

  @Test
  public void testDurationBetweenRefreshes() {
    // Disable periodic refresh
    // A minimum duration of 1s between refreshes
    createRefresher(Integer.MAX_VALUE, Integer.MAX_VALUE, 1);
    // Issue a ton of manual refreshes.
    for (int i = 0; i < 10000; i++) {
      refresher.refreshNow();
      Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
    }
    // Overall wait time is 10000 ms, so the number of requests should be <=10
    // Actual calls to refresh should be much lower than the refresh count.
    assertTrue(refreshCallCounter.get() <= 20, String.valueOf(refreshCallCounter.get()));
    assertTrue(callTimestamps.size() > 0);
    // Verify that the delta between subsequent refresh is at least 1sec as configured.
    for (int i = 1; i < callTimestamps.size() - 1; i++) {
      long delta = callTimestamps.get(i) - callTimestamps.get(i - 1);
      // Few ms cushion to account for any env jitter.
      assertTrue(delta > 990, callTimestamps.toString());
    }
  }
}
