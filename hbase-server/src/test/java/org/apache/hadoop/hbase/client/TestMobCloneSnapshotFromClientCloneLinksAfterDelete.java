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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RegionObserver;
import org.apache.hadoop.hbase.master.cleaner.TimeToLiveHFileCleaner;
import org.apache.hadoop.hbase.mob.MobConstants;
import org.apache.hadoop.hbase.mob.MobFileCleanupUtil;
import org.apache.hadoop.hbase.mob.MobUtils;
import org.apache.hadoop.hbase.regionserver.FlushLifeCycleTracker;
import org.apache.hadoop.hbase.regionserver.StoreFileInfo;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTrackerFactory;
import org.apache.hadoop.hbase.snapshot.MobSnapshotTestingUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotTestingUtils;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;

@Tag(LargeTests.TAG)
@Tag(ClientTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: regionReplication={0}")
public class TestMobCloneSnapshotFromClientCloneLinksAfterDelete
  extends CloneSnapshotFromClientCloneLinksAfterDeleteTestBase {

  public TestMobCloneSnapshotFromClientCloneLinksAfterDelete(int numReplicas) {
    super(numReplicas);
  }

  private static boolean delayFlush = false;

  /**
   * This coprocessor is used to delay the flush.
   */
  public static class DelayFlushCoprocessor implements RegionCoprocessor, RegionObserver {

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public void preFlush(ObserverContext<? extends RegionCoprocessorEnvironment> e,
      FlushLifeCycleTracker tracker) throws IOException {
      if (delayFlush) {
        try {
          if (
            Bytes.compareTo(e.getEnvironment().getRegionInfo().getStartKey(),
              HConstants.EMPTY_START_ROW) != 0
          ) {
            Thread.sleep(100);
          }
        } catch (InterruptedException e1) {
          throw new InterruptedIOException(e1.getMessage());
        }
      }
    }
  }

  protected static void setupConfiguration() {
    CloneSnapshotFromClientTestBase.setupConfiguration();
    TEST_UTIL.getConfiguration().setLong(TimeToLiveHFileCleaner.TTL_CONF_KEY, 0);
    TEST_UTIL.getConfiguration().setInt(MobConstants.MOB_FILE_CACHE_SIZE_KEY, 0);
  }

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    setupConfiguration();
    TEST_UTIL.startMiniCluster(3);
  }

  @Override
  protected void createTable() throws IOException, InterruptedException {
    MobSnapshotTestingUtils.createMobTable(TEST_UTIL, tableName,
      SnapshotTestingUtils.getSplitKeys(), numReplicas,
      StoreFileTrackerFactory.Trackers.DEFAULT.name(), DelayFlushCoprocessor.class.getName(),
      FAMILY);
  }

  @Override
  protected int numRowsToLoad() {
    return 20;
  }

  @Override
  protected int countRows(Table table) throws IOException {
    return MobSnapshotTestingUtils.countMobRows(table);
  }

  @TestTemplate
  public void testMobCleanerKeepsReferencedLinks() throws Exception {
    TableName clone = TableName.valueOf(getValidMethodName());
    admin.cloneSnapshot(snapshotName1, clone);
    try (Table table = TEST_UTIL.getConnection().getTable(clone)) {
      TEST_UTIL.deleteTable(tableName);
      SnapshotTestingUtils.deleteAllSnapshots(admin);
      assertEquals(snapshot1Rows, countRows(table));

      Configuration conf = new Configuration(TEST_UTIL.getConfiguration());
      conf.setLong(MobConstants.MIN_AGE_TO_ARCHIVE_KEY, 0);
      FileSystem fs = TEST_UTIL.getTestFileSystem();
      Path familyDir = MobUtils.getMobFamilyPath(conf, clone, Bytes.toString(FAMILY));
      FileStatus[] links = fs.listStatus(familyDir, p -> StoreFileInfo.isMobFileLink(p.getName()));
      assertTrue(links.length > 0, "Expected MOB links in the cloned table");

      MobFileCleanupUtil.cleanupObsoleteMobFiles(conf, clone, admin);
      TEST_UTIL.getMiniHBaseCluster().getMaster().getHFileCleaner().triggerCleanerNow().get();

      assertEquals(snapshot1Rows, countRows(table));
      for (FileStatus link : links) {
        assertTrue(fs.exists(link.getPath()), "Archived live MOB link " + link.getPath());
      }
    } finally {
      TEST_UTIL.deleteTable(clone);
    }
  }

  @TestTemplate
  public void testCloneLinksAfterDelete() throws IOException, InterruptedException {
    // delay the flush to make sure
    delayFlush = true;
    SnapshotTestingUtils.loadData(TEST_UTIL, tableName, 20, FAMILY);
    long tid = EnvironmentEdgeManager.currentTime();
    String snapshotName3 = "snaptb3-" + tid;
    TableName clonedTableName3 =
      TableName.valueOf(getValidMethodName() + EnvironmentEdgeManager.currentTime());
    admin.snapshot(snapshotName3, tableName);
    delayFlush = false;
    int snapshot3Rows = -1;
    try (Table table = TEST_UTIL.getConnection().getTable(tableName)) {
      snapshot3Rows = HBaseTestingUtil.countRows(table);
    }
    admin.cloneSnapshot(snapshotName3, clonedTableName3);
    admin.deleteSnapshot(snapshotName3);
    testCloneLinksAfterDelete0();
    verifyRowCount(TEST_UTIL, clonedTableName3, snapshot3Rows);
    admin.disableTable(clonedTableName3);
    admin.deleteTable(clonedTableName3);
  }
}
