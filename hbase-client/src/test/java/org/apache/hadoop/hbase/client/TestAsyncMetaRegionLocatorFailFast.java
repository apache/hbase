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

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncMetaRegionLocatorFailFast {

  private static Configuration CONF = HBaseConfiguration.create();
  private static AsyncConnectionImpl CONN;
  private static AsyncMetaRegionLocator LOCATOR;

  private static final class FaultyConnectionRegistry extends DoNothingConnectionRegistry {

    public FaultyConnectionRegistry(Configuration conf, User user) {
      super(conf, user);
    }

    @Override
    public CompletableFuture<RegionLocations> getMetaRegionLocations() {
      return FutureUtils.failedFuture(new DoNotRetryRegionException("inject error"));
    }
  }

  @BeforeAll
  public static void setUp() throws IOException, ExecutionException, InterruptedException {
    FaultyConnectionRegistry registry =
      new FaultyConnectionRegistry(CONF, UserProvider.instantiate(CONF).getCurrent());
    CONN = new AsyncConnectionImpl(CONF, registry, registry.getClusterId().get(), null,
      User.getCurrent());
    LOCATOR = new AsyncMetaRegionLocator(CONN);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    Closeables.close(CONN, true);
  }

  @Test
  public void test() throws IOException {
    assertThrows(DoNotRetryIOException.class,
      () -> FutureUtils.get(LOCATOR.getRegionLocations(RegionInfo.DEFAULT_REPLICA_ID, false)));
  }
}
