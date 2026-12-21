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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncRegionLocationCache {

  private static final TableName TABLE_NAME = TableName.valueOf("test");

  private static final ServerName FAILED_SERVER = ServerName.valueOf("failed", 1234, 1L);

  private static final ServerName OTHER_SERVER = ServerName.valueOf("other", 1234, 1L);

  private final AsyncRegionLocationCache cache = new AsyncRegionLocationCache(TABLE_NAME);

  private static RegionLocations regionLocations(ServerName primary, ServerName secondary) {
    RegionInfo region = RegionInfoBuilder.newBuilder(TABLE_NAME).build();
    return new RegionLocations(new HRegionLocation(region, primary, 1L),
      new HRegionLocation(RegionReplicaUtil.getRegionInfoForReplica(region, 1), secondary, 1L));
  }

  @Test
  public void testRemoveForServerRemovesAllReplicas() {
    cache.add(regionLocations(FAILED_SERVER, FAILED_SERVER));

    assertTrue(cache.removeForServer(FAILED_SERVER));
    assertNull(cache.get(HConstants.EMPTY_START_ROW));
  }

  @Test
  public void testRemoveForServerRemovesSomeReplicas() {
    cache.add(regionLocations(FAILED_SERVER, OTHER_SERVER));

    assertTrue(cache.removeForServer(FAILED_SERVER));
    RegionLocations locs = cache.get(HConstants.EMPTY_START_ROW);
    assertNotNull(locs);
    assertNull(locs.getRegionLocation(RegionReplicaUtil.DEFAULT_REPLICA_ID));
    assertNotNull(locs.getRegionLocation(1));
  }

  @Test
  public void testRemoveForServerRemovesNothing() {
    cache.add(regionLocations(OTHER_SERVER, OTHER_SERVER));

    assertFalse(cache.removeForServer(FAILED_SERVER));
    assertNotNull(cache.get(HConstants.EMPTY_START_ROW));
  }
}
