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
package org.apache.hadoop.hbase.backup;

import static org.apache.hadoop.hbase.backup.BackupRestoreConstants.CONF_CONTINUOUS_BACKUP_PITR_WINDOW_DAYS;
import static org.apache.hadoop.hbase.backup.BackupRestoreConstants.CONF_CONTINUOUS_BACKUP_WAL_DIR;
import static org.apache.hadoop.hbase.backup.BackupRestoreConstants.DEFAULT_CONTINUOUS_BACKUP_PITR_WINDOW_DAYS;
import static org.apache.hadoop.hbase.backup.HBackupFileSystem.BACKUP_COMPLETE_FILE_NAME;
import static org.apache.hadoop.hbase.backup.replication.ContinuousBackupReplicationEndpoint.ONE_DAY_IN_MILLISECONDS;
import static org.apache.hadoop.hbase.backup.util.BackupFileSystemManager.WALS_DIR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.IntegrationTestingUtility;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.impl.BackupAdminImpl;
import org.apache.hadoop.hbase.backup.impl.BackupManager;
import org.apache.hadoop.hbase.backup.util.BackupUtils;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.KeyOnlyFilter;
import org.apache.hadoop.hbase.testclassification.IntegrationTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This test class runs the integration test for HBase's Point-In-Time Restore (PITR) feature. The
 * test cases covered are listed in the <a href=
 * "https://docs.google.com/document/d/1yyZg0GIx_d-1_CbiFynYbeGdZd8yut0uWPO_zR8H_KQ/edit?tab=t.0#heading=h.9q62qhad6hcc">integration
 * test design doc</a>.
 * <p>
 * Note: Test Case 11 - "Backup Set Restore" is not addressed in this integration test. Instead, it
 * is addressed in a separate unit test (see:
 * {@link TestPointInTimeRestore#testPointInTimeRestore_SuccessfulRestoreUsingBackupSet()}).
 */
@Tag(IntegrationTests.TAG)
public class IntegrationTestPointInTimeRestore extends IntegrationTestBackupRestoreBase {
  private static final String CLASS_NAME = IntegrationTestPointInTimeRestore.class.getSimpleName();
  private static final Logger LOG =
    LoggerFactory.getLogger(IntegrationTestPointInTimeRestore.class);
  private static final String PITR_TABLE_BASE_NAME = CLASS_NAME + ".pitr.success";
  private static final String RESTORED_TABLE = CLASS_NAME + ".restoredTable";
  private static final TableName NON_CONTINUOUS_TABLE =
    TableName.valueOf(CLASS_NAME + ".non-continuous.pitr.failure");
  private static final TableName NON_CONTINUOUS_RESTORED_TABLE =
    TableName.valueOf(CLASS_NAME + ".nonContinuousRestoredTable");
  private static final int PITR_DEFAULT_NUMBER_OF_TABLES = 2;
  private static final int PITR_DEFAULT_ROWS_IN_ITERATION = 5000;
  private static final int PITR_DEFAULT_NUM_ITERATIONS = 2;

  // Allowed clock difference between this client and the RegionServers
  private static final long CLOCK_SKEW_MARGIN_MS = 1000;

  private Path restoreRootDir;

  // PITR restores data in sourceTables[i] at the provided timestamp and stores it in
  // restoredTables[i]
  private List<TableName> sourceTables;
  private List<TableName> restoredTables;

  /**
   * A point in time to restore to, and the row counts the restored tables should have after a PITR
   * to that time.
   */
  private record RestorePoint(long timestamp, Map<TableName, Integer> targetRowCounts) {
  }

  /**
   * Default to 2 tables to cover the multi-table continuous backup and restore case. This is also
   * the minimum allowed value, which {@link #setUp()} enforces. Two or more tables are required to
   * handle the "multi-table mapping" test case for PITR.
   */
  @Override
  protected int getDefaultNumberOfTables() {
    return PITR_DEFAULT_NUMBER_OF_TABLES;
  }

  /**
   * Default to fewer rows per iteration than the base class to keep the test's runtime reasonable
   * since each iteration runs multiple PITRs.
   */
  @Override
  protected int getDefaultRowsInIteration() {
    return PITR_DEFAULT_ROWS_IN_ITERATION;
  }

  /**
   * Default to fewer iterations than the base class to keep the test's runtime reasonable since
   * each iteration runs multiple PITRs.
   */
  @Override
  protected int getDefaultNumIterations() {
    return PITR_DEFAULT_NUM_ITERATIONS;
  }

  @Override
  @BeforeEach
  public void setUp() throws Exception {
    initializeTestParameters();
    assertTrue(numIterations >= 1, "numIterations must be at least 1, but was " + numIterations);
    assertTrue(numTables >= PITR_DEFAULT_NUMBER_OF_TABLES,
      "numTables must be at least " + PITR_DEFAULT_NUMBER_OF_TABLES + ", but was " + numTables);

    setUpContinuousBackupCluster();

    restoreRootDir = BackupUtils.getTmpRestoreOutputDir(fs, conf);
    LOG.info("The restore root directory is: {}", restoreRootDir);
  }

  @Override
  @AfterEach
  public void tearDown() throws IOException {
    try {
      if (util.isDistributedCluster()) {
        deletePitrTablesIfAny();
      }
    } finally {
      super.tearDown();
    }
  }

  /**
   * Deletes the tables created by this test that the base class tearDown() does not know about: the
   * PITR target tables and the non-continuous backup tables.
   */
  private void deletePitrTablesIfAny() throws IOException {
    List<TableName> tables = new ArrayList<>();
    // restoredTables is null if the test failed before it was set
    if (restoredTables != null) {
      tables.addAll(restoredTables);
    }
    tables.add(NON_CONTINUOUS_TABLE);
    tables.add(NON_CONTINUOUS_RESTORED_TABLE);
    for (TableName table : tables) {
      LOG.info("Deleting table {} if it exists", table);
      util.deleteTableIfAny(table);
    }
  }

  @Test
  public void testPointInTimeRestore() throws Exception {
    LOG.info("Running Point-In-Time-Restore integration test");
    try (Connection conn = util.getConnection(); BackupAdmin client = new BackupAdminImpl(conn)) {
      createTables(PITR_TABLE_BASE_NAME);
      sourceTables = Arrays.stream(tableNames).toList();
      restoredTables = getTargetTablesForPitrRestore(sourceTables.size());
      List<String> backupIds = new ArrayList<>();

      loadRandomDataIntoTables();
      long timeBeforeFullBackup = getCurrentTimeMilliseconds();

      // Create a full backup with continuous backup enabled
      BackupRequest fullBackupRequest = createFullBackupRequest(sourceTables, true);
      LOG.info("Starting continuous full backup on tables: {}", sourceTables);
      String fullBackupId = backup(fullBackupRequest, client, backupIds);
      LOG.info("Finished full backup on tables {} with backup ID: {}", sourceTables, fullBackupId);
      RestorePoint afterFullBackup = captureRestorePoint();

      // Covers multiple test cases. In both cases, PITR should fail with proper error messages.
      // Test Case 1 - Continuous Backup Not Enabled
      // Attempt PITR on a table not configured for continuous backup
      // Test Case 2 - Partial Restore (Multi-Table)
      // Only some tables satisfy PITR conditions
      runPitrFailsForNonContinuousTables(client);

      // Add rows to the table
      LOG.info("Loading more data into each table after the continuous full backup");
      loadRandomDataIntoTables();
      waitForCheckpointToUpdateForAllTables(conn);
      RestorePoint afterPostBackupLoad = captureRestorePoint();

      // Test Case 3 - Validation-Only Mode
      // Runs PITR in validation mode. A valid request should succeed but not trigger any restore,
      // and an invalid request should fail.
      runPitrValidationOnly(conn, client, timeBeforeFullBackup);

      // Test Case 4 - No Backup Before requestedToTime
      // PITR fails because the restore time is before the oldest backup
      runPitrFailsBeforeOldestBackup(client, timeBeforeFullBackup);

      // Test Case 5 - Restore Time Outside PITR Window
      // PITR fails because the restore time is outside the PITR retention window
      runPitrFailsOutsideWindow(client);

      Map<TableName, Integer> sourceRowCountsBeforePitr = getSourceTableRowCounts();

      // Covers multiple test cases. Note: All PITRs from this point on use a multi-table mapping.
      // Test Case 6 - Multi-Table Mapping
      // Uses a mapping to restore to different target tables. Data at the provided timestamp is
      // restored from the source tables to the target tables.
      // Test Case 7 - Happy Path
      // PITR correctly restores tables using DefaultPitrRestoreHandler
      runDefaultHandlerPitrAndVerifyRowCount(client, afterPostBackupLoad);

      // PITR should not change the source tables
      verifyExpectedRowCountInAllTables(sourceRowCountsBeforePitr);

      // Take "numIterations" incremental backups, running PITRs before and after each one
      BackupRequest incrBackupRequest = createIncrementalBackupRequest(sourceTables, true);
      RestorePoint afterLatestIncrBackup =
        runPitrWithIncrementalBackups(conn, client, backupIds, incrBackupRequest);

      // Test Case 8 - Ignore Incomplete Backups
      // Makes the latest incremental backup incomplete. PITR should skip it and use the latest
      // complete backup instead. Filtering of FAILED/RUNNING backups is covered by the unit test
      // TestDefaultPitrRestoreHandler.
      RestorePoint afterReplacementBackup =
        runPitrSkipsIncompleteBackup(client, backupIds, incrBackupRequest, afterLatestIncrBackup);

      // Delete a row from each source table. Verify PITR restores the row when restoring to
      // a time before the delete operation. Also verify PITR replays the delete operation when
      // restoring to a time after it occurred.
      runPitrWithDeletedRows(conn, client);

      // Test Case 9 - Missing WALs
      // PITR does a partial restore using the full backup, but no WALs are used since they
      // are missing. Restoring to a time after performing the full backup and loading more data
      // should only return the rows from the full backup. Restoring to just after the newest
      // backup verifies PITR uses the newest backup as the base image.
      RestorePoint fullBackupCountsAfterLoad =
        new RestorePoint(afterPostBackupLoad.timestamp(), afterFullBackup.targetRowCounts());
      runPitrWithMissingWals(client, fullBackupCountsAfterLoad, afterReplacementBackup);

      // Test Case 10 - Custom Location Restore
      // Restores data from a user-provided backup location. Data is restored correctly using
      // backups from the custom path. Note: This test case is also covered earlier in
      // runPitrWithIncrementalBackups() when restoreUsingBackupRootDir is true and by the PITR in
      // Test Case 8. PITR should restore the rows loaded after the full backup once the WALs are
      // returned.
      runCustomLocationPitrAndVerifyRowCount(client, afterPostBackupLoad);

      // Deleting the full backup base image deletes all backups
      delete(new String[] { fullBackupId }, client);
      verifyNoBackupsExist(backupIds);
    }
  }

  /**
   * Tests two PITR failure cases due to continuous backup not being enabled:
   * <ol>
   * <li>Restore a table that only has a non-continuous full backup.</li>
   * <li>Restore a mix of continuous and non-continuous tables.</li>
   * </ol>
   * @param client the backup admin client
   */
  private void runPitrFailsForNonContinuousTables(BackupAdmin client) throws Exception {
    // This table will be backed up via a non-continuous full backup
    createTable(NON_CONTINUOUS_TABLE);
    loadRandomData(NON_CONTINUOUS_TABLE, rowsInIteration);

    // Create a full non-continuous backup
    BackupRequest fullBackupRequest = createFullBackupRequest(List.of(NON_CONTINUOUS_TABLE), false);
    String backupId = backup(fullBackupRequest, client, null);

    long restoreTime = getCurrentTimeMilliseconds();

    // Run a PITR that should fail since the full backup is not continuous
    PointInTimeRestoreRequest pitrRequest = createPitrRequestWithDefaultHandler(
      List.of(NON_CONTINUOUS_TABLE), List.of(NON_CONTINUOUS_RESTORED_TABLE), restoreTime);
    LOG.info("Running Point-In-Time-Restore on a non-continuous full backup. "
      + "Expecting a failure to occur");
    String expectedMsg = String.format(
      "Continuous Backup is not enabled for the following tables: %s", NON_CONTINUOUS_TABLE);
    assertPitrFails(client, pitrRequest, expectedMsg);

    // Run a PITR that should fail because a mixture of continuous and non-continuous backup tables
    // are used
    List<TableName> mixedSourceTables = new ArrayList<>(sourceTables);
    mixedSourceTables.add(NON_CONTINUOUS_TABLE);
    List<TableName> mixedTargetTables = new ArrayList<>(restoredTables);
    mixedTargetTables.add(NON_CONTINUOUS_RESTORED_TABLE);
    pitrRequest =
      createPitrRequestWithDefaultHandler(mixedSourceTables, mixedTargetTables, restoreTime);
    LOG.info("Running Point-In-Time-Restore on a mixture of continuous and non-continuous tables. "
      + "Expecting a failure to occur");
    IOException e = assertPitrFails(client, pitrRequest, expectedMsg);
    // Only the non-continuous table should be named in the error message
    // Verify the "continuous backup" table is not in the error message
    for (TableName continuousTable : sourceTables) {
      assertFalse(e.getMessage().contains(continuousTable.getNameAsString()),
        "Error message should not name continuous backup table " + continuousTable + ": "
          + e.getMessage());
    }

    // This non-continuous backup is no longer needed
    LOG.info("Deleting non-continuous full backup with ID: {}", backupId);
    delete(new String[] { backupId }, client);
  }

  /**
   * Runs PITR in validation-only mode. A valid request should succeed, but no restored tables
   * should be created. An invalid request should fail, which shows the mode actually validates.
   * @param conn                    the connection to the cluster
   * @param client                  the backup admin client
   * @param invalidRestoreTimestamp a time before the oldest backup
   */
  private void runPitrValidationOnly(Connection conn, BackupAdmin client,
    long invalidRestoreTimestamp) throws IOException, InterruptedException {
    long restoreTime = getCurrentTimeMilliseconds();

    // Create request for PITR in validation-only mode
    PointInTimeRestoreRequest pitrRequest =
      createCheckOnlyPitrRequest(sourceTables, restoredTables, restoreTime);

    // Run PITR in validation-only mode
    LOG.info("Running Point-In-Time-Restore in validation-only mode");
    pointInTimeRestore(pitrRequest, client);
    LOG.info("Finished running Point-In-Time-Restore in validation-only mode");

    // The restored tables should not exist because PITR ran in validation-only mode
    try (Admin admin = conn.getAdmin()) {
      for (TableName table : restoredTables) {
        assertFalse(admin.tableExists(table),
          "Table " + table + " should not exist after validation-only PITR");
      }
    }

    // Ensure validation-only mode actually validates the PITR request
    PointInTimeRestoreRequest invalidRequest =
      createCheckOnlyPitrRequest(sourceTables, restoredTables, invalidRestoreTimestamp);
    LOG.info("Running validation-only Point-In-Time-Restore using a date before the "
      + "oldest backup. Expecting a failure to occur");
    assertPitrFails(client, invalidRequest, noValidBackupMsg(invalidRestoreTimestamp));
  }

  /**
   * Verifies PITR fails when the restore time is before the oldest backup.
   * @param client           the backup admin client
   * @param restoreTimestamp a time before the oldest backup
   */
  private void runPitrFailsBeforeOldestBackup(BackupAdmin client, long restoreTimestamp) {
    // Create bad PITR request due to the time being before the oldest backup
    PointInTimeRestoreRequest pitrRequest =
      createPitrRequestWithDefaultHandler(sourceTables, restoredTables, restoreTimestamp);

    // Run actual PITR
    LOG.info("Performing faulty Point-In-Time-Restore on tables {} due to bad restore date",
      sourceTables);
    assertPitrFails(client, pitrRequest, noValidBackupMsg(restoreTimestamp));
  }

  /** Error message PITR gives when no backup exists before the restore time */
  private String noValidBackupMsg(long restoreTimestamp) {
    return String.format(
      "PITR failed: No valid backup/WALs found for source table %s (target: %s) before time %d",
      sourceTables.get(0), restoredTables.get(0), restoreTimestamp);
  }

  /**
   * Verifies PITR fails when the restore time is outside the PITR window: either in the future or
   * older than the configured window.
   * @param client the backup admin client
   */
  private void runPitrFailsOutsideWindow(BackupAdmin client) throws InterruptedException {
    long now = getCurrentTimeMilliseconds();
    Map<Long, String> expectedMsgByTimestamp = getExpectedMsgByTimestamp(now);

    // Run PITR using each invalid timestamp and expect the appropriate error message
    for (Map.Entry<Long, String> entry : expectedMsgByTimestamp.entrySet()) {
      long restoreTimestamp = entry.getKey();
      String expectedMsg = entry.getValue();
      PointInTimeRestoreRequest pitrRequest =
        createPitrRequestWithDefaultHandler(sourceTables, restoredTables, restoreTimestamp);

      // Run actual PITR
      LOG.info("Performing faulty Point-In-Time-Restore on table {} using restore time {}, "
        + "which is outside the allowed PITR window", sourceTables, restoreTimestamp);
      assertPitrFails(client, pitrRequest, expectedMsg);
    }
  }

  /**
   * Run PITR and verify it throws an IOException with the expected error message
   * @return the thrown IOException, so callers can make further assertions on it
   */
  private IOException assertPitrFails(BackupAdmin client, PointInTimeRestoreRequest request,
    String expectedMsg) {
    IOException e = assertThrows(IOException.class, () -> pointInTimeRestore(request, client));
    assertTrue(e.getMessage().contains(expectedMsg),
      "Expected: " + expectedMsg + "\nGot: " + e.getMessage());
    return e;
  }

  private Map<Long, String> getExpectedMsgByTimestamp(long now) {
    long pitrWindowDays = conf.getLong(CONF_CONTINUOUS_BACKUP_PITR_WINDOW_DAYS,
      DEFAULT_CONTINUOUS_BACKUP_PITR_WINDOW_DAYS);
    long tooOldTimestamp = now - (pitrWindowDays + 1) * ONE_DAY_IN_MILLISECONDS;
    long futureTimestamp = now + ONE_DAY_IN_MILLISECONDS;

    // Maps each restore timestamp to the error message expected when using it
    Map<Long, String> expectedMsgByTimestamp = new LinkedHashMap<>();
    expectedMsgByTimestamp.put(futureTimestamp,
      String.format("Requested recovery time (%d) is in the future", futureTimestamp));
    expectedMsgByTimestamp.put(tooOldTimestamp,
      String.format("Requested recovery time (%d) is out of the allowed PITR window (last %d days)",
        tooOldTimestamp, pitrWindowDays));
    return expectedMsgByTimestamp;
  }

  private void runSuccessfulPitrAndVerifyRowCount(BackupAdmin client, RestorePoint restorePoint,
    boolean restoreUsingBackupRootDir) throws IOException {
    // Create PITR request
    PointInTimeRestoreRequest pitrRequest = createPitrRequest(sourceTables, restoredTables,
      restorePoint.timestamp(), restoreUsingBackupRootDir, false);

    // Run PITR
    LOG.info("Performing Point-In-Time-Restore on tables {} and restoring to tables {}",
      sourceTables, restoredTables);
    pointInTimeRestore(pitrRequest, client);
    LOG.info("Finished Point-In-Time-Restore on tables {} to tables {}", sourceTables,
      restoredTables);

    // Verify row count post-PITR
    LOG.info("Verifying row counts for restored tables {} after PITR", restoredTables);
    verifyExpectedRowCountInAllTables(restorePoint.targetRowCounts());
  }

  /** Runs PITR using DefaultPitrRestoreHandler and verifies the restored row counts */
  private void runDefaultHandlerPitrAndVerifyRowCount(BackupAdmin client, RestorePoint restorePoint)
    throws IOException {
    runSuccessfulPitrAndVerifyRowCount(client, restorePoint, false);
  }

  /** Runs PITR using CustomBackupLocationPitrRestoreHandler and verifies the restored row counts */
  private void runCustomLocationPitrAndVerifyRowCount(BackupAdmin client, RestorePoint restorePoint)
    throws IOException {
    runSuccessfulPitrAndVerifyRowCount(client, restorePoint, true);
  }

  /**
   * Takes "numIterations" incremental backups. Each iteration loads data, takes an incremental
   * backup, and runs two PITRs:
   * <ol>
   * <li>Restore to just before the incremental backup. The base image is the previous backup, so
   * this also verifies that PITR replays the WALs written since then.</li>
   * <li>Restore to just after the incremental backup after more data has been loaded. The newest
   * incremental backup is the base image.</li>
   * </ol>
   * Iterations alternate between handlers: odd iterations use DefaultPitrRestoreHandler and even
   * iterations use CustomBackupLocationPitrRestoreHandler (Test Case 10 - Custom Location Restore).
   * @param conn              the connection to the cluster
   * @param client            the backup admin client
   * @param backupIds         IDs of all backups taken so far; each new backup ID is added to it
   * @param incrBackupRequest request used to take each incremental backup
   * @return the restore point of the last PITR, which is after the latest incremental backup
   */
  private RestorePoint runPitrWithIncrementalBackups(Connection conn, BackupAdmin client,
    List<String> backupIds, BackupRequest incrBackupRequest)
    throws IOException, InterruptedException {
    RestorePoint latestRestorePoint = null;

    for (int i = 1; i <= numIterations; i++) {
      LOG.info("Starting incremental backup iteration {} of {}", i, numIterations);
      boolean restoreUsingBackupRootDir = i % 2 == 0;

      // Add data to the tables at this time; note the timestamp after replication completes
      loadRandomDataIntoTables();
      waitForCheckpointToUpdateForAllTables(conn);
      RestorePoint beforeIncrBackup = captureRestorePoint();

      LOG.info("Creating incremental backup number {} of {} for tables: {}", i, numIterations,
        sourceTables);
      String incrementalBackupId = backup(incrBackupRequest, client, backupIds);
      LOG.info("Finished creating incremental backup number {} of {} on tables {} with ID: {}", i,
        numIterations, sourceTables, incrementalBackupId);

      // The restored tables should not include the new rows added here
      loadRandomDataIntoTables();
      Map<TableName, Integer> sourceRowCountsBeforePitr = getSourceTableRowCounts();
      runSuccessfulPitrAndVerifyRowCount(client, beforeIncrBackup, restoreUsingBackupRootDir);

      // PITR should not change the source tables
      verifyExpectedRowCountInAllTables(sourceRowCountsBeforePitr);

      // Use the incremental backup as the base image for this iteration's PITR. The restored
      // tables should have the recently added data as well
      waitForCheckpointToUpdateForAllTables(conn);
      latestRestorePoint = captureRestorePoint();
      runSuccessfulPitrAndVerifyRowCount(client, latestRestorePoint, restoreUsingBackupRootDir);
      LOG.info("Finished incremental backup iteration {} of {}", i, numIterations);
    }
    return latestRestorePoint;
  }

  /**
   * Verifies PITR skips an incomplete backup and uses the latest successful one instead. The most
   * recent incremental backup is made incomplete by removing its .backup.complete marker file, and
   * its image data is corrupted. PITR then runs against the custom backup location and must still
   * produce the expected row counts. After, the incomplete backup is deleted and replaced with a
   * new incremental backup.
   * <p>
   * This test case only covers CustomBackupLocationPitrRestoreHandler. See
   * {@link org.apache.hadoop.hbase.backup.impl.TestDefaultPitrRestoreHandler} for coverage of
   * DefaultPitrRestoreHandler, including skipping FAILED and RUNNING backups.
   * @param client            the backup admin client
   * @param backupIds         IDs of all backups taken so far; the last one must be incremental
   * @param incrBackupRequest request used to take the replacement incremental backup
   * @param restorePoint      the time to restore to and the expected row counts after PITR
   * @return a restore point right after the replacement backup, with no writes in between
   */
  private RestorePoint runPitrSkipsIncompleteBackup(BackupAdmin client, List<String> backupIds,
    BackupRequest incrBackupRequest, RestorePoint restorePoint)
    throws IOException, InterruptedException {
    // Removing the .backup.complete marker file from the backup directory means PITR should skip
    // this backup image
    String latestIncrBackupId = backupIds.get(backupIds.size() - 1);
    Path backupCompleteFile =
      new Path(HBackupFileSystem.getBackupPath(backupRootDir, latestIncrBackupId),
        BACKUP_COMPLETE_FILE_NAME);
    assertTrue(fs.exists(backupCompleteFile), "Expected file to exist: " + backupCompleteFile);
    fs.delete(backupCompleteFile, false);
    assertFalse(fs.exists(backupCompleteFile),
      "Expected file to have been deleted: " + backupCompleteFile);

    // Corrupting the backup will help us verify the backup with no .backup.complete file is
    // skipped by PITR. If PITR doesn't skip this backup, then it will try to restore a corrupted
    // backup and the row count assertion will fail
    corruptBackupImageData(latestIncrBackupId);
    runCustomLocationPitrAndVerifyRowCount(client, restorePoint);

    // Delete the intentionally corrupted incremental backup and replace it with a new one
    // Deleting the most recent backup should not affect any of the older backups
    deleteMostRecentIncrementalBackup(backupIds, client);
    verifyAllBackupsAreValid(backupIds);
    backup(incrBackupRequest, client, backupIds);
    return captureRestorePoint();
  }

  /**
   * Deletes the contents of each table's image directory in the given backup, while keeping the
   * directories and the backup manifest. The image still passes BackupUtils.validate(), but a
   * restore from it either fails or is missing the rows that only this image holds. PITR only
   * succeeds with the expected row counts if it skips this backup.
   */
  private void corruptBackupImageData(String backupId) throws IOException {
    for (TableName table : sourceTables) {
      Path tableImageDir =
        HBackupFileSystem.getTableBackupPath(table, new Path(backupRootDir), backupId);
      assertTrue(fs.exists(tableImageDir), "Expected image dir to exist: " + tableImageDir);
      for (FileStatus child : fs.listStatus(tableImageDir)) {
        LOG.info("Deleting {} to corrupt backup image {}", child.getPath(), backupId);
        fs.delete(child.getPath(), true);
      }
    }
  }

  /**
   * Deletes the first row from each source table and runs two PITRs with the default handler:
   * <ol>
   * <li>Restore to just before the delete operation. Each restored table should still have the
   * deleted row.</li>
   * <li>Restore to just after the delete operation. The delete operation only exists in the WALs,
   * so each restored table should not have the deleted row. This verifies PITR replays
   * deletes.</li>
   * </ol>
   * @param conn   the connection to the cluster
   * @param client the backup admin client
   */
  private void runPitrWithDeletedRows(Connection conn, BackupAdmin client)
    throws IOException, InterruptedException {
    // The source table row counts are used to verify the rows were deleted. The restore point
    // derives its expected target table row counts from the source table row counts
    Map<TableName, Integer> sourceTableRowCountsPreDelete = getSourceTableRowCounts();
    RestorePoint beforeRowDelete = captureRestorePoint(sourceTableRowCountsPreDelete);

    // Delete a row from each table and save the deleted row
    Map<TableName, byte[]> deletedRowBySourceTable = deleteFirstRowFromEachTable(conn);
    verifyRowsWereDeleted(conn, deletedRowBySourceTable, sourceTableRowCountsPreDelete);
    waitForCheckpointToUpdateForAllTables(conn);
    RestorePoint afterRowDelete = captureRestorePoint();

    // Run PITR and verify the deleted row has been restored in each table
    runDefaultHandlerPitrAndVerifyRowCount(client, beforeRowDelete);
    verifyEachRestoredTableHasDeletedRow(conn, deletedRowBySourceTable);

    // Restore to just after deleting the row. The delete operation only exists in the WALs,
    // so this verifies PITR replays deletes
    runDefaultHandlerPitrAndVerifyRowCount(client, afterRowDelete);
    verifyEachRestoredTableDoesNotHaveDeletedRow(conn, deletedRowBySourceTable);
  }

  /**
   * Simulates missing WALs by moving every backup WAL to a temporary directory, then runs two PITRs
   * with the default handler. PITR does not validate WAL coverage, so each one should still succeed
   * with a partial restore that only includes the rows from its base backup image:
   * <ol>
   * <li>Restore to a time after the full backup but before any incremental backup. The full backup
   * is the base image.</li>
   * <li>Restore to just after the newest backup. Without WALs, the expected row counts can only
   * come from the newest backup. This verifies PITR picks it as the base image.</li>
   * </ol>
   * The WALs are always moved back after, even if a PITR fails, so later restores can use them.
   * @param client            the backup admin client
   * @param afterBaseBackup   a time after the full backup, paired with the full backup's row
   *                          counts. Without WALs, only the full backup's rows should be restored.
   * @param afterNewestBackup a restore point right after the newest backup, with no writes in
   *                          between
   */
  private void runPitrWithMissingWals(BackupAdmin client, RestorePoint afterBaseBackup,
    RestorePoint afterNewestBackup) throws IOException {
    Path backupWalsDir = new Path(conf.get(CONF_CONTINUOUS_BACKUP_WAL_DIR), WALS_DIR);
    Path movedWalsDir = util.getDataTestDirOnTestFS("movedBackupWALs");
    // Delete any moved WALs that may be left over from a previous run
    fs.delete(movedWalsDir, true);
    moveDirectoryContents(backupWalsDir, movedWalsDir);
    try {
      // PITR will only restore rows from the base backup since there are no WALs in the backup
      // location
      runDefaultHandlerPitrAndVerifyRowCount(client, afterBaseBackup);

      // With no WALs, these counts can only come from the newest backup. If PITR used an older
      // backup as the base, the restored tables would have fewer rows
      runDefaultHandlerPitrAndVerifyRowCount(client, afterNewestBackup);
    } finally {
      // Always return the WALs, even if one of the above PITRs fails
      moveDirectoryContents(movedWalsDir, backupWalsDir);
      fs.delete(movedWalsDir, true);
    }
  }

  /**
   * Moves every file and directory in srcDir into destDir. srcDir itself is kept because PITR fails
   * with FileNotFoundException if the backup WALs directory is missing.
   * <p>
   * The continuous backup endpoint keeps running while the WALs are moved, and it can create a new
   * day directory (e.g. WALs/2026-12-08) at any time. Because of this:
   * <ul>
   * <li>We cannot assert srcDir is empty when this method finishes since it may not be empty.</li>
   * <li>A directory with the same name may already exist in destDir. FileSystem.rename() would then
   * nest the source inside it (WALs/2026-12-08/2026-12-08) where PITR can't find it. Instead, we
   * merge the two directories' contents.</li>
   * </ul>
   */
  private void moveDirectoryContents(Path srcDir, Path destDir) throws IOException {
    fs.mkdirs(destDir);
    for (FileStatus child : fs.listStatus(srcDir)) {
      Path dest = new Path(destDir, child.getPath().getName());
      if (child.isDirectory() && fs.exists(dest)) {
        moveDirectoryContents(child.getPath(), dest);
      } else {
        LOG.info("Moving {} to {}", child.getPath(), dest);
        assertTrue(fs.rename(child.getPath(), dest), "Failed to move " + child.getPath());
      }
    }
  }

  /**
   * Builds a PITR request that restores fromTables into toTables as of restoreToDatetime. The
   * request always enables overwrite and uses restoreRootDir as the restore output directory.
   * @param fromTables                the source tables to restore
   * @param toTables                  the target tables, paired with fromTables by position
   * @param restoreToDatetime         the point in time (epoch millis) to restore to
   * @param restoreUsingBackupRootDir if true, the request sets backupRootDir, so PITR uses
   *                                  CustomBackupLocationPitrRestoreHandler. If false, the backup
   *                                  root is left null and PITR uses DefaultPitrRestoreHandler
   * @param isCheckOnly               if true, only validate that the restore can run, without
   *                                  restoring any data
   */
  private PointInTimeRestoreRequest createPitrRequest(List<TableName> fromTables,
    List<TableName> toTables, long restoreToDatetime, boolean restoreUsingBackupRootDir,
    boolean isCheckOnly) {
    String backupRoot = restoreUsingBackupRootDir ? backupRootDir : null;
    PointInTimeRestoreRequest.Builder pitrBuilder = new PointInTimeRestoreRequest.Builder();
    return pitrBuilder.withBackupRootDir(backupRoot)
      .withFromTables(fromTables.toArray(new TableName[0]))
      .withToTables(toTables.toArray(new TableName[0])).withToDateTime(restoreToDatetime)
      .withRestoreRootDir(restoreRootDir.toString()).withCheck(isCheckOnly).withOverwrite(true)
      .build();
  }

  /** Creates a PITR request using that uses DefaultPitrRestoreHandler */
  private PointInTimeRestoreRequest createPitrRequestWithDefaultHandler(List<TableName> fromTables,
    List<TableName> toTables, long restoreToDatetime) {
    return createPitrRequest(fromTables, toTables, restoreToDatetime, false, false);
  }

  /** Creates a validation-only PITR request that uses DefaultPitrRestoreHandler */
  private PointInTimeRestoreRequest createCheckOnlyPitrRequest(List<TableName> fromTables,
    List<TableName> toTables, long restoreToDatetime) {
    return createPitrRequest(fromTables, toTables, restoreToDatetime, false, true);
  }

  /**
   * Captures the expected row counts of the restored tables, followed by the current time. This
   * method should only be called after all writes to the source tables have finished to ensure the
   * counts match the timestamp.
   */
  private RestorePoint captureRestorePoint() throws IOException, InterruptedException {
    return captureRestorePoint(getSourceTableRowCounts());
  }

  /**
   * Same as {@link #captureRestorePoint()}, but reuses source row counts that have already been
   * calculated
   */
  private RestorePoint captureRestorePoint(Map<TableName, Integer> sourceRowCounts)
    throws InterruptedException {
    return new RestorePoint(getCurrentTimeMilliseconds(), toTargetCounts(sourceRowCounts));
  }

  /**
   * Returns the current time to use as a point-in-time restore (PITR) point.
   * <p>
   * PITR compares the restore time against cell timestamps, which are set by the RegionServer
   * clocks, not this client's clock. On a distributed cluster, those clocks can differ by a few ms.
   * To keep every write on the correct side of the returned time, this method sleeps for
   * {@link #CLOCK_SKEW_MARGIN_MS} before reading the clock (earlier writes are safely before the
   * returned time) and again after (later writes are safely after the returned time).
   * @return the client's current time in ms
   * @throws InterruptedException if interrupted while sleeping
   */
  private long getCurrentTimeMilliseconds() throws InterruptedException {
    Thread.sleep(CLOCK_SKEW_MARGIN_MS);
    long currentTime = System.currentTimeMillis();
    Thread.sleep(CLOCK_SKEW_MARGIN_MS);
    return currentTime;
  }

  /**
   * Loads random data into every source table. Table {@code i} gets
   * {@code rowsInIteration / (i + 1)} rows (at least 1), meaning each table has a different row
   * count.
   * <p>
   * Restores are checked by row count. The different counts help catch a restore that maps a source
   * table to the wrong target table.
   * @throws IOException if loading data into a table fails
   */
  private void loadRandomDataIntoTables() throws IOException {
    for (int i = 0; i < sourceTables.size(); i++) {
      TableName tableName = sourceTables.get(i);
      int numRows = Math.max(1, rowsInIteration / (i + 1));
      LOG.info("Loading {} rows into table {}", numRows, tableName);
      loadRandomData(tableName, numRows);
    }
  }

  /** Deletes the first row from each source table */
  private Map<TableName, byte[]> deleteFirstRowFromEachTable(Connection conn) throws IOException {
    Map<TableName, byte[]> deletedRows = new LinkedHashMap<>();
    for (TableName tableName : sourceTables) {
      try (Table table = conn.getTable(tableName)) {
        deletedRows.put(tableName, deleteFirstRow(table));
      }
    }
    return deletedRows;
  }

  /** Deletes the first row from the provided table */
  private byte[] deleteFirstRow(Table table) throws IOException {
    byte[] firstRowKey = null;

    // Scan for exactly one row, returning only keys
    Scan scan = new Scan().setOneRowLimit().setFilter(new KeyOnlyFilter());

    try (ResultScanner scanner = table.getScanner(scan)) {
      Result result = scanner.next();
      if (result != null && !result.isEmpty()) {
        firstRowKey = result.getRow();
      }
    }

    // The table should always have data at this point, so fail fast if it is empty
    assertNotNull(firstRowKey,
      "Expected table " + table.getName() + " to have at least one row to delete");
    table.delete(new Delete(firstRowKey));

    return firstRowKey;
  }

  /**
   * Verifies each table no longer has the deleted row. Tables and the deleted row for each
   * corresponding table stored as key-value pairs in the deletedRows map
   */
  private void verifyRowsWereDeleted(Connection conn, Map<TableName, byte[]> deletedRows,
    Map<TableName, Integer> preDeleteRowCounts) throws IOException {
    Map<TableName, Integer> postDeleteRowCounts = getSourceTableRowCounts();

    // Verify each table now has one less row and the deleted row is no longer in the table
    for (Map.Entry<TableName, Integer> entry : postDeleteRowCounts.entrySet()) {
      TableName tableName = entry.getKey();
      int actualRowCount = entry.getValue();
      int expectedRowCount = preDeleteRowCounts.get(tableName) - 1;
      byte[] deletedRow = deletedRows.get(tableName);

      // Verify the table now has one less row
      String msg = String.format("Expected actual row count for table %s to be %d, got %d instead",
        tableName, expectedRowCount, actualRowCount);
      assertEquals(expectedRowCount, actualRowCount, msg);

      // Verify the deleted row is no longer in the table
      try (Table table = conn.getTable(tableName)) {
        msg = String.format("Expected row to be deleted from table %s: %s", tableName,
          Bytes.toStringBinary(deletedRow));
        assertFalse(table.exists(new Get(deletedRow)), msg);
      }
    }
  }

  private void verifyEachRestoredTableHasDeletedRow(Connection conn,
    Map<TableName, byte[]> deletedRows) throws IOException {
    verifyDeletedRowExistence(conn, deletedRows, true);
  }

  private void verifyEachRestoredTableDoesNotHaveDeletedRow(Connection conn,
    Map<TableName, byte[]> deletedRows) throws IOException {
    verifyDeletedRowExistence(conn, deletedRows, false);
  }

  /**
   * Verifies each table restored with PITR contains or does not contain the row that was deleted
   * from the corresponding source table
   * @param conn        Connection object
   * @param deletedRows map of "source table" to "row deleted from that table"
   * @param exists      when true, verify the deleted row exists; otherwise verify it does not
   */
  private void verifyDeletedRowExistence(Connection conn, Map<TableName, byte[]> deletedRows,
    boolean exists) throws IOException {
    // Verify each restored table has or does not have the row originally deleted
    // from its source table
    for (int i = 0; i < sourceTables.size(); i++) {
      TableName sourceTable = sourceTables.get(i);
      TableName restoredTable = restoredTables.get(i);
      byte[] deletedRow = deletedRows.get(sourceTable);
      assertNotNull(deletedRow, "No deleted row recorded for source table " + sourceTable);
      try (Table table = conn.getTable(restoredTable)) {
        String msg = String.format("Expected row to %s in table %s (source: %s): %s",
          exists ? "exist" : "not exist", restoredTable, sourceTable,
          Bytes.toStringBinary(deletedRow));
        assertEquals(exists, table.exists(new Get(deletedRow)), msg);
      }
    }
  }

  /**
   * Gets a current row count for each table and verifies this count against an expected row count
   * stored in a map. For the map, each table is a key and its expected row count is the
   * corresponding value.
   */
  private void verifyExpectedRowCountInAllTables(Map<TableName, Integer> expectedCurrentRowCounts)
    throws IOException {
    for (Map.Entry<TableName, Integer> entry : expectedCurrentRowCounts.entrySet()) {
      TableName table = entry.getKey();
      int expectedNumRows = entry.getValue();
      String msg = String.format("Expected table %s to have %d rows", table, expectedNumRows);
      LOG.info("Verifying table {} has {} rows", table, expectedNumRows);
      assertEquals(expectedNumRows, PITRTestUtil.getRowCount(util, table), msg);
    }
  }

  /**
   * Gets the current row count for each source table
   * @return map where keys are each source table and the values are each table's row count
   */
  private Map<TableName, Integer> getSourceTableRowCounts() throws IOException {
    Map<TableName, Integer> tableRowCounts = new LinkedHashMap<>();
    for (TableName table : sourceTables) {
      int numRows = PITRTestUtil.getRowCount(util, table);
      tableRowCounts.put(table, numRows);
      LOG.info("Current row count for table {} is: {}", table, numRows);
    }
    return tableRowCounts;
  }

  /**
   * Re-keys source table row counts by their matching target table. Old keys: source tables -> New
   * keys: target tables
   */
  private Map<TableName, Integer> toTargetCounts(Map<TableName, Integer> sourceCounts) {
    Map<TableName, Integer> targetCounts = new LinkedHashMap<>();
    for (int i = 0; i < sourceTables.size(); i++) {
      targetCounts.put(restoredTables.get(i), sourceCounts.get(sourceTables.get(i)));
    }
    return targetCounts;
  }

  /**
   * Waits for the replication checkpoint timestamp of each region server to meet or pass the
   * timestamp of the latest mutation (Put or Delete) on each backed-up table.
   * @param conn minicluster connection
   */
  private void waitForCheckpointToUpdateForAllTables(Connection conn)
    throws IOException, InterruptedException {
    long waitStartTime = System.currentTimeMillis();
    for (TableName tableName : sourceTables) {
      LOG.info("Waiting for checkpoint timestamp to update for table {}", tableName);
      try (Table tableConn = conn.getTable(tableName)) {
        long latestMutationTimestamp = getLatestMutationTimestamp(tableConn);
        waitForCheckpointTimestampsToUpdate(conn, latestMutationTimestamp, tableName);
      }
    }
    LOG.info(
      "Done waiting for checkpoint timestamps to update for tables {}. "
        + "Total wait time: {} seconds",
      sourceTables, (System.currentTimeMillis() - waitStartTime) / 1000);
  }

  /**
   * Returns a list of target tables. These tables are used to store point-in-time restore data.
   */
  private List<TableName> getTargetTablesForPitrRestore(int numTables) {
    List<TableName> targetTables = new ArrayList<>();
    for (int i = 0; i < numTables; i++) {
      targetTables.add(TableName.valueOf(RESTORED_TABLE + i));
    }
    return targetTables;
  }

  /** Returns status of CLI execution */
  @Override
  public int runTestFromCommandLine() throws Exception {
    // Check if backup is enabled
    if (!BackupManager.isBackupEnabled(getConf())) {
      System.err.println(BackupRestoreConstants.ENABLE_BACKUP);
      return -1;
    }
    System.out.println(BackupRestoreConstants.VERIFY_BACKUP);
    testPointInTimeRestore();
    return 0;
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = HBaseConfiguration.create();
    IntegrationTestingUtility.setUseDistributedCluster(conf);
    int status = ToolRunner.run(conf, new IntegrationTestPointInTimeRestore(), args);
    System.exit(status);
  }
}
