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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link AsyncRegionLocationCache} preserves existing replica entries when caching
 * single-replica or partial location updates for a region.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncRegionLocationCache {

  private static final TableName TABLE = TableName.valueOf("test");
  private static final byte[] START = Bytes.toBytes("b");
  private static final byte[] END = Bytes.toBytes("d");
  private static final byte[] ROW = Bytes.toBytes("c");

  private static final ServerName SN0 = ServerName.valueOf("host0", 16020, 1);
  private static final ServerName SN1 = ServerName.valueOf("host1", 16020, 1);
  private static final ServerName SN2 = ServerName.valueOf("host2", 16020, 1);
  private static final ServerName SN3 = ServerName.valueOf("host3", 16020, 1);

  private AsyncRegionLocationCache cache;

  @BeforeEach
  public void setUp() {
    cache = new AsyncRegionLocationCache(TABLE);
  }

  private static RegionInfo region(long regionId, int replicaId) {
    return RegionInfoBuilder.newBuilder(TABLE).setStartKey(START).setEndKey(END)
      .setRegionId(regionId).setReplicaId(replicaId).build();
  }

  private static HRegionLocation loc(int replicaId, ServerName sn, long seqNum) {
    return new HRegionLocation(region(1, replicaId), sn, seqNum);
  }

  private RegionLocations cacheFullEntry() {
    RegionLocations locs = new RegionLocations(loc(0, SN0, 10), loc(1, SN1, 10), loc(2, SN2, 10));
    cache.add(locs);
    return locs;
  }

  private RegionLocations addSingle(HRegionLocation loc) {
    return cache.add(AsyncRegionLocatorHelper.createRegionLocations(loc), false);
  }

  private void assertServer(ServerName expected, int replicaId) {
    RegionLocations locs = cache.findForRow(ROW, replicaId);
    assertNotNull(locs, "no cached location for replica " + replicaId);
    assertEquals(expected, locs.getRegionLocation(replicaId).getServerName());
  }

  @Test
  public void testAddReplicaKeepsPrimaryAndOtherReplicas() {
    cacheFullEntry();
    addSingle(loc(1, SN3, 11));
    assertServer(SN0, 0);
    assertServer(SN3, 1);
    assertServer(SN2, 2);
  }

  @Test
  public void testAddPrimaryKeepsReplicas() {
    cacheFullEntry();
    addSingle(loc(0, SN3, 11));
    assertServer(SN3, 0);
    assertServer(SN1, 1);
    assertServer(SN2, 2);
  }

  @Test
  public void testAddReplicasOneByOne() {
    addSingle(loc(0, SN0, 10));
    addSingle(loc(1, SN1, 10));
    addSingle(loc(2, SN2, 10));
    assertServer(SN0, 0);
    assertServer(SN1, 1);
    assertServer(SN2, 2);
    assertEquals(1, cache.size());
  }

  @Test
  public void testAddOlderReplicaLocationIsIgnored() {
    RegionLocations locs = cacheFullEntry();
    assertSame(locs, addSingle(loc(1, SN3, 9)));
    assertSame(locs, cache.get(START));
  }

  @Test
  public void testAddLocationsWithoutPrimaryMergesWithCachedEntry() {
    cacheFullEntry();
    cache.add(new RegionLocations(null, loc(1, SN3, 11), loc(2, SN2, 10)), false);
    assertServer(SN0, 0);
    assertServer(SN3, 1);
    assertServer(SN2, 2);
  }

  @Test
  public void testAddReplicaOfDifferentRegionReplacesEntry() {
    cacheFullEntry();
    // Simulate a recreated table whose region at the same start key has a new region id.
    addSingle(new HRegionLocation(region(2, 1), SN3, 1));
    assertNull(cache.findForRow(ROW, 0));
    assertNull(cache.findForRow(ROW, 2));
    assertServer(SN3, 1);
  }

  @Test
  public void testAddAllReplicasDropsHigherReplicas() {
    cacheFullEntry();
    // Simulate region replication having been reduced, as seen in a later read of all replicas.
    cache.add(new RegionLocations(loc(0, SN0, 11), loc(1, SN1, 11)));
    assertServer(SN0, 0);
    assertServer(SN1, 1);
    assertNull(cache.findForRow(ROW, 2));
  }
}
