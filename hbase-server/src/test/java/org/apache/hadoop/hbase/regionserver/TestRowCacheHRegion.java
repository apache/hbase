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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.wal.WAL;
import org.apache.hadoop.hbase.wal.WALFactory;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestRowCacheHRegion {
  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  public static final byte[] CF = Bytes.toBytes("cf1");

  @BeforeAll
  public static void setupCluster() throws Exception {
    TEST_UTIL.startMiniCluster(1);
  }

  @AfterAll
  public static void teardownCluster() throws Exception {
    TEST_UTIL.shutdownMiniCluster();
  }

  @Test
  public void testOpenHRegion(TestInfo testInfo) throws Exception {
    Configuration conf = TEST_UTIL.getConfiguration();
    WALFactory walFactory =
      new WALFactory(conf, ServerName.valueOf(testInfo.getTestMethod().get().getName(), 16010,
        EnvironmentEdgeManager.currentTime()).toString());
    WAL wal = walFactory.getWAL(null);
    Path hbaseRootDir = CommonFSUtils.getRootDir(conf);
    TableName tableName = TableName.valueOf(testInfo.getTestMethod().get().getName());
    RegionInfo hri = RegionInfoBuilder.newBuilder(tableName).build();
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF)).build();
    HRegionServer regionServer = TEST_UTIL.getHBaseCluster().getRegionServer(0);
    TEST_UTIL.createRegionDir(hri, TEST_UTIL.getHBaseCluster().getMaster().getMasterFileSystem());
    HRegion region = HRegion.openHRegion(conf, FileSystem.get(conf), hbaseRootDir, hri, htd, wal,
      regionServer, null);
    long openSeqNum = region.getOpenSeqNum();
    long rowCacheSeqNum = region.getRowCacheSeqNum();
    assertNotEquals(HConstants.NO_SEQNUM, rowCacheSeqNum);
    region.close();

    // Recreate the region as truncate_region does, which resets its open sequence number
    HRegionFileSystem.deleteRegionFromFileSystem(conf, FileSystem.get(conf),
      CommonFSUtils.getTableDir(hbaseRootDir, tableName), hri);
    TEST_UTIL.createRegionDir(hri, TEST_UTIL.getHBaseCluster().getMaster().getMasterFileSystem());
    region = HRegion.openHRegion(conf, FileSystem.get(conf), hbaseRootDir, hri, htd, wal,
      regionServer, null);
    assertEquals(openSeqNum, region.getOpenSeqNum());

    // The row cache sequence number still differs, so rows cached before are not served
    assertNotEquals(rowCacheSeqNum, region.getRowCacheSeqNum());

    region.close();
    walFactory.close();
  }

  @Test
  public void testRowCacheDefaultTtl(TestInfo testInfo) throws Exception {
    TableName tableName = TableName.valueOf(testInfo.getTestMethod().get().getName());
    HRegion region = TEST_UTIL.createLocalHRegion(TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF)).build(), null, null);
    assertTrue(region.isRowCacheDefaultTtl());
    HBaseTestingUtil.closeRegionAndWAL(region);

    // A TTL on one of the column families keeps the rows of the region out of the row cache
    region = TEST_UTIL.createLocalHRegion(TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF))
      .setColumnFamily(
        ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes("cf2")).setTimeToLive(60).build())
      .build(), null, null);
    assertFalse(region.isRowCacheDefaultTtl());
    HBaseTestingUtil.closeRegionAndWAL(region);
  }
}
