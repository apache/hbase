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
package org.apache.hadoop.hbase.master.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.master.procedure.MasterProcedureEnv;
import org.apache.hadoop.hbase.procedure2.ProcedureExecutor;
import org.apache.hadoop.hbase.procedure2.ProcedureTestingUtility;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;

/**
 * Verifies that cloning a snapshot onto an existing table with a different name fails with
 * {@link TableExistsException} instead of inadvertently restoring the snapshot's source table.
 */
@Tag(MasterTests.TAG)
@Tag(MediumTests.TAG)
public class TestCloneSnapshotOntoExistingTable {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final byte[] FAMILY = Bytes.toBytes("cf");

  @BeforeAll
  public static void setUp() throws Exception {
    UTIL.getConfiguration().setBoolean(SnapshotManager.HBASE_SNAPSHOT_ENABLED, true);
    UTIL.startMiniCluster(1);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Test
  public void testCloneOntoExistingTableOfDifferentName() throws Exception {
    TableName sourceTable = TableName.valueOf("testCloneOntoExistingSource");
    TableName existingTable = TableName.valueOf("testCloneOntoExistingTarget");
    String snapshotName = "testCloneOntoExistingSnapshot";
    Admin admin = UTIL.getAdmin();

    int snapshotRows;
    try (Table table = UTIL.createTable(sourceTable, FAMILY)) {
      snapshotRows = UTIL.loadTable(table, FAMILY);
    }
    admin.snapshot(snapshotName, sourceTable);

    // Mutate the source table after snapshotting so an unintended restore is detectable.
    try (Table table = UTIL.getConnection().getTable(sourceTable)) {
      table.put(new Put(Bytes.toBytes("after-snapshot")).addColumn(FAMILY, FAMILY, FAMILY));
    }
    int sourceRows = UTIL.countRows(sourceTable);
    assertEquals(snapshotRows + 1, sourceRows);
    admin.disableTable(sourceTable);

    UTIL.createTable(existingTable, FAMILY).close();

    HMaster master = UTIL.getHBaseCluster().getMaster();
    SnapshotDescription request = SnapshotDescription.newBuilder().setName(snapshotName)
      .setTable(existingTable.getNameAsString()).build();
    assertThrows(TableExistsException.class,
      () -> master.restoreSnapshot(request, HConstants.NO_NONCE, HConstants.NO_NONCE, false, null));

    // Confirm both the source table and the existing target table remain unmodified.
    assertTrue(admin.isTableDisabled(sourceTable));
    admin.enableTable(sourceTable);
    assertEquals(sourceRows, UTIL.countRows(sourceTable));
    assertEquals(0, UTIL.countRows(existingTable));

    // In-place restore onto the snapshot's original source table continues to succeed.
    admin.disableTable(sourceTable);
    SnapshotDescription restore = SnapshotDescription.newBuilder().setName(snapshotName)
      .setTable(sourceTable.getNameAsString()).build();
    long procId =
      master.restoreSnapshot(restore, HConstants.NO_NONCE, HConstants.NO_NONCE, false, null);
    ProcedureExecutor<MasterProcedureEnv> procExec = master.getMasterProcedureExecutor();
    ProcedureTestingUtility.waitProcedure(procExec, procId);
    ProcedureTestingUtility.assertProcNotFailed(procExec, procId);
    admin.enableTable(sourceTable);
    assertEquals(snapshotRows, UTIL.countRows(sourceTable));
  }
}
