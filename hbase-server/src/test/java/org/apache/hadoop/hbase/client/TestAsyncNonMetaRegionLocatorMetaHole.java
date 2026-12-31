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
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseIOException;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;

/**
 * Verifies that region lookups landing in an {@code hbase:meta} hole fail promptly with a retryable
 * exception rather than spinning indefinitely on repeated meta scans.
 */
@Tag(MediumTests.TAG)
@Tag(ClientTests.TAG)
public class TestAsyncNonMetaRegionLocatorMetaHole {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();

  private static final TableName TABLE_NAME = TableName.valueOf("metaHole");

  private static final byte[] FAMILY = Bytes.toBytes("cf");

  private static final byte[] SPLIT_B = Bytes.toBytes("b");

  private static final byte[] SPLIT_D = Bytes.toBytes("d");

  private AsyncConnectionImpl conn;

  private AsyncNonMetaRegionLocator locator;

  @BeforeAll
  public static void setUp() throws Exception {
    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.createTable(TABLE_NAME, new byte[][] { FAMILY }, new byte[][] { SPLIT_B, SPLIT_D });
    TEST_UTIL.waitTableAvailable(TABLE_NAME);
    // Delete the middle region [b, d) from hbase:meta to create a hole in the key space.
    List<RegionInfo> regions = TEST_UTIL.getAdmin().getRegions(TABLE_NAME);
    RegionInfo middle = regions.stream().filter(r -> Bytes.equals(r.getStartKey(), SPLIT_B))
      .findFirst().orElseThrow(AssertionError::new);
    try (Table meta = TEST_UTIL.getConnection().getTable(TableName.META_TABLE_NAME)) {
      meta.delete(new Delete(middle.getRegionName()));
    }
  }

  @AfterAll
  public static void tearDown() throws Exception {
    TEST_UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUpBeforeTest() throws Exception {
    ConnectionRegistry registry =
      ConnectionRegistryFactory.create(TEST_UTIL.getConfiguration(), User.getCurrent());
    conn = new AsyncConnectionImpl(TEST_UTIL.getConfiguration(), registry,
      registry.getClusterId().get(), null, User.getCurrent());
    locator = new AsyncNonMetaRegionLocator(conn, AsyncConnectionImpl.RETRY_TIMER);
  }

  @AfterEach
  public void tearDownAfterTest() throws IOException {
    Closeables.close(conn, true);
  }

  private RegionLocations locate(byte[] row, RegionLocateType type) throws Exception {
    return locator
      .getRegionLocations(TABLE_NAME, row, RegionReplicaUtil.DEFAULT_REPLICA_ID, type, false)
      .get(30, TimeUnit.SECONDS);
  }

  private void assertHole(byte[] row, RegionLocateType type) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> locate(row, type));
    // Failure must be retryable so callers apply normal backoff and retry limits.
    assertThat(e.getCause(), instanceOf(HBaseIOException.class));
    assertThat(e.getCause(), not(instanceOf(DoNotRetryIOException.class)));
  }

  @Test
  public void testLocateInHole() throws Exception {
    assertHole(Bytes.toBytes("c"), RegionLocateType.CURRENT);
    assertHole(Bytes.toBytes("c"), RegionLocateType.AFTER);
    assertHole(SPLIT_D, RegionLocateType.BEFORE);
    // Rows outside the hole still locate normally.
    assertArrayEquals(HConstants.EMPTY_START_ROW,
      locate(Bytes.toBytes("a"), RegionLocateType.CURRENT).getDefaultRegionLocation().getRegion()
        .getStartKey());
    assertArrayEquals(SPLIT_D, locate(Bytes.toBytes("e"), RegionLocateType.CURRENT)
      .getDefaultRegionLocation().getRegion().getStartKey());
    assertArrayEquals(HConstants.EMPTY_START_ROW, locate(SPLIT_B, RegionLocateType.BEFORE)
      .getDefaultRegionLocation().getRegion().getStartKey());
  }
}
