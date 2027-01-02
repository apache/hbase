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
package org.apache.hadoop.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.client.AsyncClusterConnection;
import org.apache.hadoop.hbase.client.ConnectionRegistry;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verify that concurrent calls to {@link HBaseTestingUtility#getAsyncConnection()} initialize only
 * a single shared connection.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestHBaseTestingUtilitySharedConnection {

  private static final int THREADS = 8;

  private static final AtomicInteger CREATED = new AtomicInteger();

  private static volatile CountDownLatch ARRIVED;

  /**
   * Stub registry that counts connection instantiations without requiring a cluster, pausing
   * briefly during construction so concurrent callers overlap.
   */
  public static final class CountingConnectionRegistry implements ConnectionRegistry {

    public CountingConnectionRegistry(Configuration conf, User user) throws InterruptedException {
      CREATED.incrementAndGet();
      CountDownLatch arrived = ARRIVED;
      arrived.countDown();
      arrived.await(2, TimeUnit.SECONDS);
    }

    @Override
    public CompletableFuture<RegionLocations> getMetaRegionLocations() {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<String> getClusterId() {
      return CompletableFuture.completedFuture("test-cluster");
    }

    @Override
    public CompletableFuture<ServerName> getActiveMaster() {
      return CompletableFuture.completedFuture(null);
    }

    @Override
    public String getConnectionString() {
      return "counting";
    }

    @Override
    public void close() {
    }
  }

  @Test
  public void testConcurrentGetAsyncConnectionOpensOneConnection() throws Exception {
    CREATED.set(0);
    ARRIVED = new CountDownLatch(THREADS);
    HBaseTestingUtility util = new HBaseTestingUtility();
    util.getConfiguration().setClass(HConstants.CLIENT_CONNECTION_REGISTRY_IMPL_CONF_KEY,
      CountingConnectionRegistry.class, ConnectionRegistry.class);
    CyclicBarrier start = new CyclicBarrier(THREADS);
    ExecutorService executor = Executors.newFixedThreadPool(THREADS);
    try {
      List<Future<AsyncClusterConnection>> futures = new ArrayList<>();
      for (int i = 0; i < THREADS; i++) {
        futures.add(executor.submit(() -> {
          start.await();
          return util.getAsyncConnection();
        }));
      }
      AsyncClusterConnection first = futures.get(0).get(1, TimeUnit.MINUTES);
      for (Future<AsyncClusterConnection> future : futures) {
        assertSame(first, future.get(1, TimeUnit.MINUTES));
      }
      assertEquals(1, CREATED.get());
    } finally {
      executor.shutdownNow();
      util.closeConnection();
    }
  }
}
