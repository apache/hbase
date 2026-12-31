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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.JMXListener;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionLocator;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.coprocessor.CoprocessorHost;
import org.apache.hadoop.hbase.io.hfile.BlockCache;
import org.apache.hadoop.hbase.io.util.MemorySizeUtil;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionConfiguration;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Verify that the Online config Changes on the HRegionServer side are actually happening. We should
 * add tests for important configurations which will be changed online.
 */

@Tag(MediumTests.TAG)
public class TestRegionServerOnlineConfigChange {

  private static final Logger LOG =
    LoggerFactory.getLogger(TestRegionServerOnlineConfigChange.class.getName());
  private static final long WAIT_TIMEOUT = TimeUnit.MINUTES.toMillis(2);
  private static HBaseTestingUtil hbaseTestingUtility = new HBaseTestingUtil();
  private static Configuration conf = null;

  private static Table t1 = null;
  private static HRegionServer rs1 = null;
  private static HMaster hMaster = null;
  private static byte[] r1name = null;
  private static Region r1 = null;

  private final static String table1Str = "table1";
  private final static String columnFamily1Str = "columnFamily1";
  private final static TableName TABLE1 = TableName.valueOf(table1Str);
  private final static byte[] COLUMN_FAMILY1 = Bytes.toBytes(columnFamily1Str);
  private final static long MAX_FILE_SIZE = 20 * 1024 * 1024L;

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    conf = hbaseTestingUtility.getConfiguration();
    hbaseTestingUtility.startMiniCluster(2);
    t1 = hbaseTestingUtility.createTable(
      TableDescriptorBuilder.newBuilder(TABLE1).setMaxFileSize(MAX_FILE_SIZE).build(),
      new byte[][] { COLUMN_FAMILY1 }, conf);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    hbaseTestingUtility.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUp() throws Exception {
    try (RegionLocator locator = hbaseTestingUtility.getConnection().getRegionLocator(TABLE1)) {
      RegionInfo firstHRI = locator.getAllRegionLocations().get(0).getRegion();
      r1name = firstHRI.getRegionName();
      rs1 = hbaseTestingUtility.getHBaseCluster()
        .getRegionServer(hbaseTestingUtility.getHBaseCluster().getServerWith(r1name));
      r1 = rs1.getRegion(r1name);
      hMaster = hbaseTestingUtility.getHBaseCluster().getMaster();
    }
  }

  /**
   * Check if the number of compaction threads changes online
   */
  @Test
  public void testNumCompactionThreadsOnlineChange() {
    assertNotNull(rs1.getCompactSplitThread());
    int newNumSmallThreads = rs1.getCompactSplitThread().getSmallCompactionThreadNum() + 1;
    int newNumLargeThreads = rs1.getCompactSplitThread().getLargeCompactionThreadNum() + 1;

    conf.setInt("hbase.regionserver.thread.compaction.small", newNumSmallThreads);
    conf.setInt("hbase.regionserver.thread.compaction.large", newNumLargeThreads);
    rs1.getConfigurationManager().notifyAllObservers(conf);

    assertEquals(newNumSmallThreads, rs1.getCompactSplitThread().getSmallCompactionThreadNum());
    assertEquals(newNumLargeThreads, rs1.getCompactSplitThread().getLargeCompactionThreadNum());
  }

  /**
   * Test that the configurations in the CompactionConfiguration class change properly.
   */
  @Test
  public void testCompactionConfigurationOnlineChange() throws IOException {
    String strPrefix = "hbase.hstore.compaction.";
    Store s = r1.getStore(COLUMN_FAMILY1);
    if (!(s instanceof HStore)) {
      LOG.error("Can't test the compaction configuration of HStore class. "
        + "Got a different implementation other than HStore");
      return;
    }
    HStore hstore = (HStore) s;

    // Set the new compaction ratio to a different value.
    double newCompactionRatio =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getCompactionRatio() + 0.1;
    conf.setFloat(strPrefix + "ratio", (float) newCompactionRatio);

    // Notify all the observers, which includes the Store object.
    rs1.getConfigurationManager().notifyAllObservers(conf);

    // Check if the compaction ratio got updated in the Compaction Configuration
    assertEquals(newCompactionRatio,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getCompactionRatio(), 0.00001);

    // Check if the off peak compaction ratio gets updated.
    double newOffPeakCompactionRatio =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getCompactionRatioOffPeak() + 0.1;
    conf.setFloat(strPrefix + "ratio.offpeak", (float) newOffPeakCompactionRatio);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newOffPeakCompactionRatio,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getCompactionRatioOffPeak(), 0.00001);

    // Check if the throttle point gets updated.
    long newThrottlePoint =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getThrottlePoint() + 10;
    conf.setLong("hbase.regionserver.thread.compaction.throttle", newThrottlePoint);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newThrottlePoint,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getThrottlePoint());

    // Check if the minFilesToCompact gets updated.
    int newMinFilesToCompact =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMinFilesToCompact() + 1;
    conf.setLong(strPrefix + "min", newMinFilesToCompact);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMinFilesToCompact,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMinFilesToCompact());

    // Check if the maxFilesToCompact gets updated.
    int newMaxFilesToCompact =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMaxFilesToCompact() + 1;
    conf.setLong(strPrefix + "max", newMaxFilesToCompact);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMaxFilesToCompact,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMaxFilesToCompact());

    // Check OffPeak hours is updated in an online fashion.
    conf.setLong(CompactionConfiguration.HBASE_HSTORE_OFFPEAK_START_HOUR, 6);
    conf.setLong(CompactionConfiguration.HBASE_HSTORE_OFFPEAK_END_HOUR, 7);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertFalse(hstore.getOffPeakHours().isOffPeakHour(4));

    // Check if the minCompactSize gets updated.
    long newMinCompactSize =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMinCompactSize() + 1;
    conf.setLong(strPrefix + "min.size", newMinCompactSize);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMinCompactSize,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMinCompactSize());

    // Check if the maxCompactSize gets updated.
    long newMaxCompactSize =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMaxCompactSize() - 1;
    conf.setLong(strPrefix + "max.size", newMaxCompactSize);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMaxCompactSize,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMaxCompactSize());
    // Check if the offPeakMaxCompactSize gets updated.
    long newOffpeakMaxCompactSize =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getOffPeakMaxCompactSize() - 1;
    conf.setLong(CompactionConfiguration.HBASE_HSTORE_COMPACTION_MAX_SIZE_OFFPEAK_KEY,
      newOffpeakMaxCompactSize);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newOffpeakMaxCompactSize,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getOffPeakMaxCompactSize());

    // Check if majorCompactionPeriod gets updated.
    long newMajorCompactionPeriod =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMajorCompactionPeriod() + 10;
    conf.setLong(HConstants.MAJOR_COMPACTION_PERIOD, newMajorCompactionPeriod);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMajorCompactionPeriod,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMajorCompactionPeriod());

    // Check if majorCompactionJitter gets updated.
    float newMajorCompactionJitter =
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMajorCompactionJitter() + 0.02F;
    conf.setFloat("hbase.hregion.majorcompaction.jitter", newMajorCompactionJitter);
    rs1.getConfigurationManager().notifyAllObservers(conf);
    assertEquals(newMajorCompactionJitter,
      hstore.getStoreEngine().getCompactionPolicy().getConf().getMajorCompactionJitter(), 0.00001);
  }

  @Test
  public void removeClosedRegionFromConfigurationManager() throws Exception {
    try (Connection connection = ConnectionFactory.createConnection(conf)) {
      Admin admin = connection.getAdmin();
      assertTrue(rs1.getConfigurationManager().containsObserver(r1),
        "The open region doesn't register as a ConfigurationObserver");
      admin.move(r1name);
      hbaseTestingUtility.waitFor(WAIT_TIMEOUT, new Waiter.Predicate<Exception>() {
        @Override
        public boolean evaluate() throws Exception {
          return rs1.getOnlineRegion(r1name) == null;
        }
      });
      assertFalse(rs1.getConfigurationManager().containsObserver(r1),
        "The closed region is not removed from ConfigurationManager");
      admin.move(r1name, rs1.getServerName());
      hbaseTestingUtility.waitFor(WAIT_TIMEOUT, new Waiter.Predicate<Exception>() {
        @Override
        public boolean evaluate() throws Exception {
          return rs1.getOnlineRegion(r1name) != null;
        }
      });
    }
  }

  /**
   * Shrinks the block cache and the memstore below what is in use, then restores them.
   */
  @Test
  public void testHeapSizesOnlineChange() throws Exception {
    RegionServerAccounting accounting = rs1.getRegionServerAccounting();
    BlockCache blockCache = rs1.getBlockCache().get();
    Configuration original = new Configuration(conf);
    long originalLimit = accounting.getGlobalMemStoreLimit();
    long originalLowMark = accounting.getGlobalMemStoreLimitLowMark();
    long originalBlockCacheSize = blockCache.getMaxSize();

    byte[] value = new byte[100 * 1024];
    for (int i = 0; i < 60; i++) {
      t1.put(new Put(Bytes.toBytes(i)).addColumn(COLUMN_FAMILY1, COLUMN_FAMILY1, value));
    }
    Configuration updated = new Configuration(conf);
    updated.set(MemorySizeUtil.MEMSTORE_MEMORY_SIZE_KEY, "3m");
    updated.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.1f);
    long newLimit = MemorySizeUtil.getOnheapGlobalMemStoreSize(updated);
    assertTrue(accounting.getGlobalMemStoreHeapSize() > newLimit);
    long blockedMs = rs1.getMemStoreFlusher().getUpdatesBlockedMsHighWater().sum();
    try {
      rs1.getConfigurationManager().notifyAllObservers(updated);
      hbaseTestingUtility.waitFor(WAIT_TIMEOUT,
        () -> accounting.getGlobalMemStoreLimit() == newLimit);
      assertTrue(accounting.getGlobalMemStoreHeapSize() < newLimit);
      assertEquals(MemorySizeUtil.getOnHeapCacheSize(updated), blockCache.getMaxSize());
      assertEquals(blockedMs, rs1.getMemStoreFlusher().getUpdatesBlockedMsHighWater().sum());
      assertArrayEquals(value,
        t1.get(new Get(Bytes.toBytes(59))).getValue(COLUMN_FAMILY1, COLUMN_FAMILY1));
    } finally {
      rs1.getConfigurationManager().notifyAllObservers(original);
    }
    hbaseTestingUtility.waitFor(WAIT_TIMEOUT,
      () -> accounting.getGlobalMemStoreLimit() == originalLimit
        && blockCache.getMaxSize() == originalBlockCacheSize);
    assertEquals(originalLowMark, accounting.getGlobalMemStoreLimitLowMark());
  }

  @Test
  public void testStoreConfigurationOnlineChange() {
    rs1.getConfigurationManager().notifyAllObservers(conf);
    long actualMaxFileSize = r1.getStore(COLUMN_FAMILY1).getReadOnlyConfiguration()
      .getLong(TableDescriptorBuilder.MAX_FILESIZE, -1);
    assertEquals(MAX_FILE_SIZE, actualMaxFileSize);
  }

  @Test
  public void testCoprocessorConfigurationOnlineChange() {
    assertNull(rs1.getRegionServerCoprocessorHost().findCoprocessor(JMXListener.class.getName()));
    // Update configuration directly to simulate dynamic configuration reload
    Configuration rsConf = rs1.getConfiguration();
    rsConf.set(CoprocessorHost.REGIONSERVER_COPROCESSOR_CONF_KEY, JMXListener.class.getName());
    rs1.getConfigurationManager().notifyAllObservers(rsConf);
    assertNotNull(
      rs1.getRegionServerCoprocessorHost().findCoprocessor(JMXListener.class.getName()));
  }

  @Test
  public void testCoprocessorConfigurationOnlineChangeOnMaster() {
    assertNull(hMaster.getMasterCoprocessorHost().findCoprocessor(JMXListener.class.getName()));
    // Update configuration directly to simulate dynamic configuration reload
    Configuration masterConf = hMaster.getConfiguration();
    masterConf.set(CoprocessorHost.MASTER_COPROCESSOR_CONF_KEY, JMXListener.class.getName());
    assertFalse(hMaster.isInMaintenanceMode());
    hMaster.getConfigurationManager().notifyAllObservers(masterConf);
    assertNotNull(hMaster.getMasterCoprocessorHost().findCoprocessor(JMXListener.class.getName()));
  }

}
