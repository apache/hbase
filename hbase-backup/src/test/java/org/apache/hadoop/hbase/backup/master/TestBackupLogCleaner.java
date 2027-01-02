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
package org.apache.hadoop.hbase.backup.master;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.BackupInfo;
import org.apache.hadoop.hbase.backup.BackupType;
import org.apache.hadoop.hbase.backup.TestBackupBase;
import org.apache.hadoop.hbase.backup.impl.BackupSystemTable;
import org.apache.hadoop.hbase.backup.util.BackupBoundaries;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.JVMClusterUtil;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Tag(LargeTests.TAG)
public class TestBackupLogCleaner extends TestBackupBase {

  private static final Logger LOG = LoggerFactory.getLogger(TestBackupLogCleaner.class);

  // implements all test cases in 1 test since incremental full backup/
  // incremental backup has dependencies

  @BeforeAll
  public static void before() {
    TEST_UTIL.getConfiguration().setLong(BackupLogCleaner.TS_BUFFER_KEY, 0);
  }

  @Test
  public void testBackupLogCleaner() throws Exception {
    Path backupRoot1 = new Path(BACKUP_ROOT_DIR, "root1");
    Path backupRoot2 = new Path(BACKUP_ROOT_DIR, "root2");

    List<TableName> tableSetFull = List.of(table1, table2, table3, table4);
    List<TableName> tableSet14 = List.of(table1, table4);
    List<TableName> tableSet23 = List.of(table2, table3);

    try (BackupSystemTable systemTable = new BackupSystemTable(TEST_UTIL.getConnection())) {
      // Verify that we have no backup sessions yet
      assertFalse(systemTable.hasBackupSessions());

      BackupLogCleaner cleaner = new BackupLogCleaner();
      cleaner.setConf(TEST_UTIL.getConfiguration());
      cleaner.init(Map.of(HMaster.MASTER, TEST_UTIL.getHBaseCluster().getMaster()));

      // All WAL files can be deleted because we do not have backups
      List<FileStatus> walFilesBeforeBackup = getListOfWALFiles(TEST_UTIL.getConfiguration());
      Iterable<FileStatus> deletable = cleaner.getDeletableFiles(walFilesBeforeBackup);
      assertEquals(walFilesBeforeBackup, deletable);

      // Create a FULL backup B1 in backupRoot R1, containing all tables
      String backupIdB1 = backupTables(BackupType.FULL, tableSetFull, backupRoot1.toString());
      assertTrue(checkSucceeded(backupIdB1));

      // As part of a backup, WALs are rolled, so we expect a new WAL file
      Set<FileStatus> walFilesAfterB1 =
        mergeAsSet(walFilesBeforeBackup, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesBeforeBackup.size() < walFilesAfterB1.size());

      // Currently, we only have backup B1, so we can delete any WAL preceding B1
      deletable = cleaner.getDeletableFiles(walFilesAfterB1);
      assertEquals(toSet(walFilesBeforeBackup), toSet(deletable));

      // Insert some data
      Connection conn = TEST_UTIL.getConnection();
      try (Table t1 = conn.getTable(table1)) {
        Put p1;
        for (int i = 0; i < NB_ROWS_IN_BATCH; i++) {
          p1 = new Put(Bytes.toBytes("row-t1" + i));
          p1.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t1.put(p1);
        }
      }

      try (Table t2 = conn.getTable(table2)) {
        Put p2;
        for (int i = 0; i < 5; i++) {
          p2 = new Put(Bytes.toBytes("row-t2" + i));
          p2.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t2.put(p2);
        }
      }

      // Create an INCREMENTAL backup B2 in backupRoot R1, requesting tables 1 & 4.
      // Note that incremental tables always include all tables already included in the backup root,
      // i.e. the backup will contain all tables (1, 2, 3, 4), ignoring what we specify here.
      LOG.debug("Creating B2");
      String backupIdB2 = backupTables(BackupType.INCREMENTAL, tableSet14, backupRoot1.toString());
      assertTrue(checkSucceeded(backupIdB2));

      // As part of a backup, WALs are rolled, so we expect a new WAL file
      Set<FileStatus> walFilesAfterB2 =
        mergeAsSet(walFilesAfterB1, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterB1.size() < walFilesAfterB2.size());

      // At this point, we have backups in root R1: B1 and B2.
      // We only consider the most recent backup (B2) to determine which WALs can be deleted:
      // all WALs preceding B2
      deletable = cleaner.getDeletableFiles(walFilesAfterB2);
      assertEquals(toSet(walFilesAfterB1), toSet(deletable));

      // Create a FULL backup B3 in backupRoot R2, containing tables 1 & 4
      LOG.debug("Creating B3");
      String backupIdB3 = backupTables(BackupType.FULL, tableSetFull, backupRoot2.toString());
      assertTrue(checkSucceeded(backupIdB3));

      // As part of a backup, WALs are rolled, so we expect a new WAL file
      Set<FileStatus> walFilesAfterB3 =
        mergeAsSet(walFilesAfterB2, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterB2.size() < walFilesAfterB3.size());

      // At this point, we have backups in:
      // root R1: B1 (timestamp=0, all tables), B2 (TS=1, all tables)
      // root R2: B3 (TS=2, [T1, T4])
      //
      // To determine the WAL-deletion boundary, we only consider the most recent backup per root,
      // so [B2, B3]. From these, we take the least recent as WAL-deletion boundary: B2, it contains
      // all tables, so acts as the deletion boundary. I.e. only WALs preceding B2 are deletable.
      deletable = cleaner.getDeletableFiles(walFilesAfterB3);
      assertEquals(toSet(walFilesAfterB1), toSet(deletable));

      // Create a FULL backup B4 in backupRoot R1, with a subset of tables
      LOG.debug("Creating B4");
      String backupIdB4 = backupTables(BackupType.FULL, tableSet14, backupRoot1.toString());
      assertTrue(checkSucceeded(backupIdB4));

      // As part of a backup, WALs are rolled, so we expect a new WAL file
      Set<FileStatus> walFilesAfterB4 =
        mergeAsSet(walFilesAfterB3, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterB3.size() < walFilesAfterB4.size());

      // At this point, we have backups in:
      // root R1: B1 (timestamp=0, all tables), B2 (TS=1, all tables), B4 (TS=3, [T1, T4])
      // root R2: B3 (TS=2, [T1, T4])
      //
      // To determine the WAL-deletion boundary, we only consider the most recent backup per root,
      // so [B4, B3]. They contain the following timestamp boundaries per table:
      // B4: { T1: 3, T2: 1, T3: 1, T4: 3 }
      // B3: { T1: 2, T4: 2 }
      // Taking the minimum timestamp (= 1), this means all WALs preceding B2 can be deleted.
      deletable = cleaner.getDeletableFiles(walFilesAfterB4);
      assertEquals(toSet(walFilesAfterB1), toSet(deletable));

      // Create a FULL backup B5 in backupRoot R1, for tables 2 & 3
      String backupIdB5 = backupTables(BackupType.FULL, tableSet23, backupRoot1.toString());
      assertTrue(checkSucceeded(backupIdB5));

      // As part of a backup, WALs are rolled, so we expect a new WAL file
      Set<FileStatus> walFilesAfterB5 =
        mergeAsSet(walFilesAfterB4, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterB4.size() < walFilesAfterB5.size());

      // At this point, we have backups in:
      // root R1: ..., B2 (TS=1, all tables), B4 (TS=3, [T1, T4]), B5 (TS=4, [T2, T3])
      // root R2: B3 (TS=2, [T1, T4])
      //
      // To determine the WAL-deletion boundary, we only consider the most recent backup per root,
      // so [B5, B3]. They contain the following timestamp boundaries per table:
      // B4: { T1: 3, T2: 4, T3: 4, T4: 3 }
      // B3: { T1: 2, T4: 2 }
      // Taking the minimum timestamp (= 2), this means all WALs preceding B3 can be deleted.
      deletable = cleaner.getDeletableFiles(walFilesAfterB5);
      assertEquals(toSet(walFilesAfterB2), toSet(deletable));
    } finally {
      TEST_UTIL.truncateTable(BackupSystemTable.getTableName(TEST_UTIL.getConfiguration())).close();
    }
  }

  /**
   * Verify that when a table is no longer in the backup set, it doesn't block WAL cleanup.
   */
  @Test
  public void testRemovedBackupDoesNotPinWals() throws Exception {
    Path backupRoot = new Path(BACKUP_ROOT_DIR, "staleRoot");

    try {
      BackupLogCleaner cleaner = new BackupLogCleaner();
      cleaner.setConf(TEST_UTIL.getConfiguration());
      Map<String, Object> params = new HashMap<>(1);
      params.put(HMaster.MASTER, TEST_UTIL.getHBaseCluster().getMaster());
      cleaner.init(params);

      // Create FULL backup B1 with table1 and table2
      String backupIdB1 =
        backupTables(BackupType.FULL, Arrays.asList(table1, table2), backupRoot.toString());
      assertTrue(checkSucceeded(backupIdB1));

      Set<FileStatus> walFilesAfterB1 =
        new LinkedHashSet<>(getListOfWALFiles(TEST_UTIL.getConfiguration()));

      // Insert data so the next backup advances WAL positions for table1
      Connection conn = TEST_UTIL.getConnection();
      try (Table t1 = conn.getTable(table1)) {
        for (int i = 0; i < NB_ROWS_IN_BATCH; i++) {
          Put p = new Put(Bytes.toBytes("stale-row-t1" + i));
          p.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t1.put(p);
        }
      }

      // Create FULL backup B2 with only table1.
      // B2's tableSetTimestampMap carries forward the old timestamp from B1 for table2,
      // while table1 gets a fresh timestamp: { table1: ts(B2), table2: ts(B1) }
      String backupIdB2 =
        backupTables(BackupType.FULL, Collections.singletonList(table1), backupRoot.toString());
      assertTrue(checkSucceeded(backupIdB2));

      // Verify the stale table2 entry that this test relies on is indeed carried forward
      try (BackupSystemTable sysTable = new BackupSystemTable(conn)) {
        Map<String, Long> b1Table2 =
          sysTable.readBackupInfo(backupIdB1).getTableSetTimestampMap().get(table2);
        assertFalse(b1Table2.isEmpty());
        assertEquals(b1Table2,
          sysTable.readBackupInfo(backupIdB2).getTableSetTimestampMap().get(table2));
      }

      Set<FileStatus> walFilesAfterB2 =
        mergeAsSet(walFilesAfterB1, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterB1.size() < walFilesAfterB2.size());

      // Delete B1: since it is the only backup referencing table2,
      // table2 will be removed from the incremental backup set for this root.
      getBackupAdmin().deleteBackups(new String[] { backupIdB1 });

      // table2 is no longer in the backup set, so the boundary = ts(B2) instead of
      // min(ts(B2), ts(B1)) = ts(B1). WALs between B1 and B2 are now deletable.
      Iterable<FileStatus> deletable = cleaner.getDeletableFiles(walFilesAfterB2);
      assertTrue(toSet(deletable).containsAll(walFilesAfterB1),
        "WALs after B1 should be deletable once stale tables are removed from incr set");
    } finally {
      TEST_UTIL.truncateTable(BackupSystemTable.getTableName(TEST_UTIL.getConfiguration())).close();
    }
  }

  /**
   * Similar as {@link #testRemovedBackupDoesNotPinWals()} but for the case where a table is
   * deleted, while backups containing it are still retained.
   */
  @Test
  public void testRemovedTableDoesNotPinWals() throws Exception {
    Path backupRoot = new Path(BACKUP_ROOT_DIR, "removedTableRoot");

    try {
      BackupLogCleaner cleaner = new BackupLogCleaner();
      cleaner.setConf(TEST_UTIL.getConfiguration());
      cleaner.init(Map.of(HMaster.MASTER, TEST_UTIL.getHBaseCluster().getMaster()));

      // F1: Full backup of table1 and table2
      String backupIdF1 =
        backupTables(BackupType.FULL, Arrays.asList(table1, table2), backupRoot.toString());
      assertTrue(checkSucceeded(backupIdF1));

      Set<FileStatus> walFilesAfterF1 =
        new LinkedHashSet<>(getListOfWALFiles(TEST_UTIL.getConfiguration()));

      // Insert data into both tables, so the WALs after F1 contain edits of table2
      Connection conn = TEST_UTIL.getConnection();
      try (Table t1 = conn.getTable(table1)) {
        for (int i = 0; i < NB_ROWS_IN_BATCH; i++) {
          Put p = new Put(Bytes.toBytes("rem-t1-" + i));
          p.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t1.put(p);
        }
      }
      try (Table t2 = conn.getTable(table2)) {
        for (int i = 0; i < NB_ROWS_IN_BATCH; i++) {
          Put p = new Put(Bytes.toBytes("rem-t2-" + i));
          p.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t2.put(p);
        }
      }

      // Delete table2 from HBase. After this point, no new backup can reference it.
      TEST_UTIL.deleteTable(table2);

      // I1: Incremental backup. The table list is left empty since incremental backups always
      // cover the root's incremental backup set. I1 only covers table1, since table2 no longer
      // exists, so I1 carries forward the timestamps of table2 from F1.
      String backupIdI1 =
        backupTables(BackupType.INCREMENTAL, Collections.emptyList(), backupRoot.toString());
      assertTrue(checkSucceeded(backupIdI1));

      Set<FileStatus> walFilesAfterI1 =
        mergeAsSet(walFilesAfterF1, getListOfWALFiles(TEST_UTIL.getConfiguration()));
      assertTrue(walFilesAfterF1.size() < walFilesAfterI1.size());

      // table2 no longer exists, so it no longer pins WALs, even though F1 (which contains table2)
      // is still retained. The boundary is based solely on table1, so all WALs after F1 should be
      // deletable.
      Iterable<FileStatus> deletable = cleaner.getDeletableFiles(walFilesAfterI1);
      assertTrue(toSet(deletable).containsAll(walFilesAfterF1),
        "WALs after F1 should be deletable once removed table no longer pins them");
    } finally {
      // Recreate table2 if it was deleted during the test
      if (!TEST_UTIL.getAdmin().tableExists(table2)) {
        TEST_UTIL.createTable(table2, famName);
      }
      TEST_UTIL.truncateTable(BackupSystemTable.getTableName(TEST_UTIL.getConfiguration())).close();
    }
  }

  @Test
  public void testDoesNotDeleteWALsFromNewServers() throws Exception {
    Path backupRoot1 = new Path(BACKUP_ROOT_DIR, "backup1");
    List<TableName> tableSetFull = List.of(table1, table2, table3, table4);

    JVMClusterUtil.RegionServerThread rsThread = null;
    try (BackupSystemTable systemTable = new BackupSystemTable(TEST_UTIL.getConnection())) {
      LOG.info("Creating initial backup B1");
      String backupIdB1 = backupTables(BackupType.FULL, tableSetFull, backupRoot1.toString());
      assertTrue(checkSucceeded(backupIdB1));

      List<FileStatus> walsAfterB1 = getListOfWALFiles(TEST_UTIL.getConfiguration());
      LOG.info("WALs after B1: {}", walsAfterB1.size());

      // Add a new RegionServer to the cluster
      LOG.info("Adding new RegionServer to cluster");
      rsThread = TEST_UTIL.getMiniHBaseCluster().startRegionServer();
      ServerName newServerName = rsThread.getRegionServer().getServerName();
      LOG.info("New RegionServer started: {}", newServerName);

      // Move a region to the new server to ensure it creates a WAL
      List<RegionInfo> regions = TEST_UTIL.getAdmin().getRegions(table1);
      RegionInfo regionToMove = regions.get(0);

      LOG.info("Moving region {} to new server {}", regionToMove.getEncodedName(), newServerName);
      TEST_UTIL.getAdmin().move(regionToMove.getEncodedNameAsBytes(), newServerName);

      TEST_UTIL.waitFor(30000, () -> {
        try {
          HRegionLocation location = TEST_UTIL.getConnection().getRegionLocator(table1)
            .getRegionLocation(regionToMove.getStartKey());
          return location.getServerName().equals(newServerName);
        } catch (IOException e) {
          return false;
        }
      });

      // Write some data to trigger WAL creation on the new server
      try (Table t1 = TEST_UTIL.getConnection().getTable(table1)) {
        for (int i = 0; i < 100; i++) {
          Put p = new Put(Bytes.toBytes("newserver-row-" + i));
          p.addColumn(famName, qualName, Bytes.toBytes("val" + i));
          t1.put(p);
        }
      }
      TEST_UTIL.getAdmin().flushRegion(regionToMove.getEncodedNameAsBytes());

      List<FileStatus> walsAfterNewServer = getListOfWALFiles(TEST_UTIL.getConfiguration());
      LOG.info("WALs after adding new server: {}", walsAfterNewServer.size());
      assertTrue(walsAfterNewServer.size() > walsAfterB1.size(),
        "Should have more WALs after new server");

      List<FileStatus> newServerWALs = new ArrayList<>(walsAfterNewServer);
      newServerWALs.removeAll(walsAfterB1);
      assertFalse(newServerWALs.isEmpty(), "Should have WALs from new server");

      BackupLogCleaner cleaner = new BackupLogCleaner();
      cleaner.setConf(TEST_UTIL.getConfiguration());
      cleaner.init(Map.of(HMaster.MASTER, TEST_UTIL.getHBaseCluster().getMaster()));

      Set<FileStatus> deletable = toSet(cleaner.getDeletableFiles(walsAfterNewServer));
      for (FileStatus newWAL : newServerWALs) {
        assertFalse(deletable.contains(newWAL),
          "WAL from new server should NOT be deletable: " + newWAL.getPath());
      }
    } finally {
      TEST_UTIL.truncateTable(BackupSystemTable.getTableName(TEST_UTIL.getConfiguration())).close();
      // Clean up the RegionServer we added
      if (rsThread != null) {
        LOG.info("Stopping the RegionServer added for test");
        TEST_UTIL.getMiniHBaseCluster()
          .stopRegionServer(rsThread.getRegionServer().getServerName());
        TEST_UTIL.getMiniHBaseCluster()
          .waitForRegionServerToStop(rsThread.getRegionServer().getServerName(), 30000);
      }
    }
  }

  @Test
  public void testCanDeleteFileWithNewServerWALs() {
    BackupInfo backup = new BackupInfo();
    backup.setState(BackupInfo.BackupState.COMPLETE);
    backup.setBackupRootDir("root1");
    TableName table = TableName.valueOf("table1");
    Map<String, Set<TableName>> incrTableSetPerRoot = Map.of("root1", Set.of(table));
    backup.setTableSetTimestampMap(Map.of(table, Map.of("server1:60020", 1000000L)));
    BackupBoundaries boundaries =
      BackupLogCleaner.calculatePreservationBoundary(List.of(backup), incrTableSetPerRoot, 0L);

    // Old WAL from before the backup
    Path oldWAL = new Path("/hbase/oldWALs/server1%2C60020%2C12345.500000");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, oldWAL),
      "WAL older than backup should be deletable");

    // WAL from exactly at the backup boundary
    Path boundaryWAL = new Path("/hbase/oldWALs/server1%2C60020%2C12345.1000000");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, boundaryWAL),
      "WAL at boundary should be deletable");

    // WAL created after the backup boundary
    Path newWal = new Path("/hbase/oldWALs/server1%2C60020%2C12345.1500000");
    assertFalse(BackupLogCleaner.canDeleteFile(boundaries, newWal),
      "WAL newer than backup should not be deletable");

    // WAL from a new server that joined AFTER the backup
    Path newServerWAL = new Path("/hbase/oldWALs/newserver%2C60020%2C99999.1500000");
    assertFalse(BackupLogCleaner.canDeleteFile(boundaries, newServerWAL),
      "WAL from new server (after backup) should NOT be deletable");
  }

  @Test
  public void testMixedCaseHostUsesHostBoundary() {
    BackupInfo backup = new BackupInfo();
    backup.setState(BackupInfo.BackupState.COMPLETE);
    backup.setBackupRootDir("root1");
    TableName table = TableName.valueOf("table1");
    Map<String, Set<TableName>> incrTableSetPerRoot = Map.of("root1", Set.of(table));
    backup.setTableSetTimestampMap(Map.of(table, Map.of("Server1:60020", 1000000L)));
    BackupBoundaries boundaries =
      BackupLogCleaner.calculatePreservationBoundary(List.of(backup), incrTableSetPerRoot, 1000L);

    // WAL names contain the lowercased hostname. This WAL is older than the host boundary, but
    // newer than the default boundary, so it is only deletable if the host boundary is found.
    Path wal = new Path("/hbase/oldWALs/server1%2C60020%2C12345.999500");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, wal),
      "WAL older than the boundary of its host should be deletable");
  }

  @Test
  public void testFirstBackupProtectsFiles() {
    TableName table = TableName.valueOf("table1");

    BackupInfo backup = new BackupInfo();
    backup.setBackupId("backup_1");
    backup.setState(BackupInfo.BackupState.RUNNING);
    backup.setStartTs(100L);
    backup.setBackupRootDir("root1");
    // Running backups have no TableSetTimestampMap

    Map<String, Set<TableName>> incrTableSetPerRoot = Map.of("root1", Set.of(table));

    BackupBoundaries boundaries =
      BackupLogCleaner.calculatePreservationBoundary(List.of(backup), incrTableSetPerRoot, 5L);

    // There's only a single backup, and it is still running, so it's a FULL backup.
    // We expect files preceding the snapshot are deletable, but files after the start are not.
    // Because this is not region-server-specific, the buffer is taken into account.
    Path path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.94");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, path));
    path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.95");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, path));
    path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.96");
    assertFalse(BackupLogCleaner.canDeleteFile(boundaries, path));

    // If there is an already completed backup in the same root, only that one matters.
    // In this case, a region-server-specific timestamp is available, so the buffer is not used.
    BackupInfo backup2 = new BackupInfo();
    backup2.setBackupId("backup_2");
    backup2.setState(BackupInfo.BackupState.COMPLETE);
    backup2.setStartTs(80L);
    backup2.setTableSetTimestampMap(Map.of(table, Map.of("server1:60020", 90L)));
    backup2.setBackupRootDir("root1");

    boundaries = BackupLogCleaner.calculatePreservationBoundary(List.of(backup, backup2),
      incrTableSetPerRoot, 5L);

    path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.89");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, path));
    path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.90");
    assertTrue(BackupLogCleaner.canDeleteFile(boundaries, path));
    path = new Path("/hbase/oldWALs/server1%2C60020%2C12345.91");
    assertFalse(BackupLogCleaner.canDeleteFile(boundaries, path));
  }

  @Test
  public void testCleansUpHMasterWal() {
    Path path = new Path("/hbase/MasterData/WALs/hmaster,60000,1718808578163");
    assertTrue(BackupLogCleaner.canDeleteFile(BackupBoundaries.builder(0L).build(), path));
  }

  @Test
  public void testCleansUpArchivedHMasterWal() {
    BackupBoundaries empty = BackupBoundaries.builder(0L).build();
    Path normalPath =
      new Path("/hbase/oldWALs/hmaster%2C60000%2C1716224062663.1716247552189$masterlocalwal$");
    assertTrue(BackupLogCleaner.canDeleteFile(empty, normalPath));

    Path masterPath = new Path(
      "/hbase/MasterData/oldWALs/hmaster%2C60000%2C1716224062663.1716247552189$masterlocalwal$");
    assertTrue(BackupLogCleaner.canDeleteFile(empty, masterPath));
  }

  private Set<FileStatus> mergeAsSet(Collection<FileStatus> toCopy, Collection<FileStatus> toAdd) {
    Set<FileStatus> result = new LinkedHashSet<>(toCopy);
    result.addAll(toAdd);
    return result;
  }

  private <T> Set<T> toSet(Iterable<T> iterable) {
    Set<T> result = new LinkedHashSet<>();
    iterable.forEach(result::add);
    return result;
  }
}
