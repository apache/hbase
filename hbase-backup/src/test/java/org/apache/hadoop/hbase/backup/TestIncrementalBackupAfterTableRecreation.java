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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.impl.BackupAdminImpl;
import org.apache.hadoop.hbase.backup.impl.BackupManifest;
import org.apache.hadoop.hbase.backup.impl.BackupSystemTable;
import org.apache.hadoop.hbase.backup.util.BackupUtils;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(LargeTests.TAG)
public class TestIncrementalBackupAfterTableRecreation extends TestBackupBase {

  @Test
  public void testRecreatedTableRequiresFullBackup() throws Exception {
    TableName source = TableName.valueOf("recreated");
    TableName other = TableName.valueOf("other");
    String secondRoot = BACKUP_ROOT_DIR + "-other";
    TableDescriptor descriptor = descriptor(source);
    String oldFull;
    String secondRootFull;
    try (Admin admin = TEST_UTIL.getConnection().getAdmin()) {
      admin.createTable(descriptor);
      admin.createTable(descriptor(other));
      put(source, "A");
      put(other, "U");
      oldFull = backupTables(BackupType.FULL, List.of(source, other), BACKUP_ROOT_DIR);
      secondRootFull = backupTables(BackupType.FULL, List.of(source), secondRoot);
      put(source, "A1");
      put(other, "U1");
      admin.disableTable(source);
      admin.deleteTable(source);
      admin.createTable(descriptor);
      put(source, "B");
    }
    assertEquals(Map.of("B", "value-B"), scan(source));
    assertRequiresFullBackup(source, BACKUP_ROOT_DIR);
    assertRequiresFullBackup(source, secondRoot);

    try (BackupSystemTable systemTable = new BackupSystemTable(TEST_UTIL.getConnection())) {
      assertEquals(Set.of(other), systemTable.getIncrementalBackupTableSet(BACKUP_ROOT_DIR));
      assertEquals(Set.of(other), systemTable.readLogTimestampMap(BACKUP_ROOT_DIR).keySet());
      assertTrue(systemTable.getIncrementalBackupTableSet(secondRoot).isEmpty());
      assertTrue(systemTable.readLogTimestampMap(secondRoot).isEmpty());
    }

    String newFull = backupTables(BackupType.FULL, List.of(source), BACKUP_ROOT_DIR);
    assertRequiresFullBackup(source, secondRoot);
    put(source, "C");
    String incremental = backupTables(BackupType.INCREMENTAL, List.of(source), BACKUP_ROOT_DIR);
    BackupManifest manifest =
      HBackupFileSystem.getManifest(conf1, new Path(BACKUP_ROOT_DIR), incremental);
    assertEquals(List.of(newFull, incremental), manifest.getDependentListByTable(source).stream()
      .map(BackupManifest.BackupImage::getBackupId).toList());
    assertEquals(Map.of("B", "value-B", "C", "value-C"),
      restore(BACKUP_ROOT_DIR, incremental, source, "recreated_new_restore"));
    assertEquals(Map.of("U", "value-U", "U1", "value-U1"),
      restore(BACKUP_ROOT_DIR, incremental, other, "other_restore"));
    assertEquals(Map.of("A", "value-A"),
      restore(BACKUP_ROOT_DIR, oldFull, source, "recreated_old_restore"));
    assertEquals(Map.of("A", "value-A"),
      restore(secondRoot, secondRootFull, source, "recreated_other_root_restore"));

    try (BackupAdmin admin = getBackupAdmin()) {
      assertEquals(1, admin.deleteBackups(new String[] { newFull }));
    }
    assertRequiresFullBackup(source, BACKUP_ROOT_DIR);
    assertEquals(Map.of("A", "value-A"),
      restore(BACKUP_ROOT_DIR, oldFull, source, "recreated_old_restore_after_delete"));
  }

  @Test
  public void testDeleteDuringBackupRollback() throws Exception {
    TableName source = TableName.valueOf("concurrent_delete");
    TableName other = TableName.valueOf("concurrent_other");
    String root = BACKUP_ROOT_DIR + "-concurrent";
    try (Admin admin = TEST_UTIL.getConnection().getAdmin();
      BackupSystemTable systemTable = new BackupSystemTable(TEST_UTIL.getConnection())) {
      admin.createTable(descriptor(source));
      admin.createTable(descriptor(other));
      put(source, "A");
      put(other, "U");
      backupTables(BackupType.FULL, List.of(source, other), root);
      systemTable.registerBulkLoad(source, Bytes.toBytes("region"),
        Map.of(famName, List.of(new Path("bulk-file"))));
      admin.disableTable(source);

      systemTable.startBackupExclusiveOperation();
      try {
        BackupSystemTable.snapshot(TEST_UTIL.getConnection());
        IOException e = assertThrows(IOException.class, () -> admin.deleteTable(source));
        assertTrue(e.getMessage().contains("while a backup operation is active"), e::toString);
        assertTrue(admin.tableExists(source));
        assertEquals(1, systemTable.readBulkloadRows(List.of(source)).size());
        BackupSystemTable.restoreFromSnapshot(TEST_UTIL.getConnection());
      } finally {
        BackupSystemTable.deleteSnapshot(TEST_UTIL.getConnection());
        systemTable.finishBackupExclusiveOperation();
      }
      assertTrue(systemTable.getIncrementalBackupTableSet(root).contains(source));
      String staleSnapshot = "pre-delete-backup-metadata";
      admin.snapshot(staleSnapshot, BackupSystemTable.getTableName(conf1));
      admin.deleteTable(source);
      assertTrue(systemTable.readBulkloadRows(List.of(source)).isEmpty());
      admin.createTable(descriptor(source));
      put(source, "B");

      BackupRequest request = createBackupRequest(BackupType.INCREMENTAL, null, root);
      try (BackupAdminImpl backupAdmin = new BackupAdminImpl(TEST_UTIL.getConnection())) {
        String id = backupAdmin.backupTables(request);
        BackupManifest manifest = HBackupFileSystem.getManifest(conf1, new Path(root), id);
        // The previous full backup is an ancestor for the other table, and also contains source.
        assertEquals(List.of(other), manifest.getTableList());
        assertFalse(backupAdmin.validateRequest(BackupUtils.createRestoreRequest(root, id, true,
          new TableName[] { source }, new TableName[] { source }, true)));
        IOException e = assertThrows(IOException.class,
          () -> backupAdmin.restore(BackupUtils.createRestoreRequest(root, id, false,
            new TableName[] { source }, new TableName[] { source }, true)));
        assertTrue(e.getMessage().contains("is not in backup"), e::toString);
      }
      assertEquals(Map.of("B", "value-B"), scan(source));

      // Even a repair from an older metadata snapshot cannot make an old full backup valid again.
      admin.restoreBackupSystemTable(staleSnapshot);
      assertTrue(systemTable.getIncrementalBackupTableSet(root).contains(source));
      assertRequiresFullBackup(source, root);

      backupTables(BackupType.FULL, List.of(source), root);
      String newerSnapshot = "new-generation-backup-metadata";
      admin.snapshot(newerSnapshot, BackupSystemTable.getTableName(conf1));
      admin.disableTable(source);
      admin.deleteTable(source);

      // Replaying a deletion with older metadata must preserve the newer deletion boundary.
      admin.restoreBackupSystemTable(staleSnapshot);
      admin.deleteSnapshot(staleSnapshot);
      admin.createTable(descriptor(source));
      admin.disableTable(source);
      admin.deleteTable(source);
      admin.restoreBackupSystemTable(newerSnapshot);
      admin.deleteSnapshot(newerSnapshot);
      admin.createTable(descriptor(source));
      assertRequiresFullBackup(source, root);
    }
  }

  private void assertRequiresFullBackup(TableName name, String root) {
    IOException e = assertThrows(IOException.class,
      () -> backupTables(BackupType.INCREMENTAL, List.of(name), root));
    assertTrue(e.getMessage().contains("full backup") && e.getMessage().contains(name.toString()),
      e::toString);
  }

  private TableDescriptor descriptor(TableName name) {
    return TableDescriptorBuilder.newBuilder(name)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(famName)).build();
  }

  private Map<String, String> restore(String root, String id, TableName name, String targetName)
    throws IOException {
    TableName target = TableName.valueOf(targetName);
    try (BackupAdmin admin = getBackupAdmin()) {
      admin.restore(BackupUtils.createRestoreRequest(root, id, false, new TableName[] { name },
        new TableName[] { target }, false));
    }
    return scan(target);
  }

  private void put(TableName name, String key) throws IOException {
    try (Table table = TEST_UTIL.getConnection().getTable(name)) {
      table.put(
        new Put(Bytes.toBytes(key)).addColumn(famName, qualName, Bytes.toBytes("value-" + key)));
    }
  }

  private Map<String, String> scan(TableName name) throws IOException {
    Map<String, String> rows = new TreeMap<>();
    try (Table table = TEST_UTIL.getConnection().getTable(name);
      ResultScanner scanner = table.getScanner(new Scan().addColumn(famName, qualName))) {
      for (Result result : scanner) {
        rows.put(Bytes.toString(result.getRow()),
          Bytes.toString(result.getValue(famName, qualName)));
      }
    }
    return rows;
  }
}
