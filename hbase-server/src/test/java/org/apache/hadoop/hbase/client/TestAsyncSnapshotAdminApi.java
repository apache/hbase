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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.TableExistsException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTrackerFactory;
import org.apache.hadoop.hbase.snapshot.RestoreSnapshotException;
import org.apache.hadoop.hbase.snapshot.SnapshotDoesNotExistException;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.TableDescriptorChecker;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.TestTemplate;

@Tag(LargeTests.TAG)
@Tag(ClientTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: policy = {0}")
public class TestAsyncSnapshotAdminApi extends TestAsyncAdminBase {

  private static final Pattern MATCH_ALL = Pattern.compile(".*");

  String snapshotName1 = "snapshotName1";
  String snapshotName2 = "snapshotName2";
  String snapshotName3 = "snapshotName3";

  public TestAsyncSnapshotAdminApi(Supplier<AsyncAdmin> admin) {
    super(admin);
  }

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    TestAsyncAdminBase.setUpBeforeClass();
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    TestAsyncAdminBase.tearDownAfterClass();
  }

  @AfterEach
  public void cleanup() throws Exception {
    admin.deleteSnapshots(MATCH_ALL).get();
    admin.listTableNames().get().forEach(t -> admin.disableTable(t).join());
    admin.listTableNames().get().forEach(t -> admin.deleteTable(t).join());
  }

  @TestTemplate
  public void testTakeSnapshot() throws Exception {
    Admin syncAdmin = TEST_UTIL.getAdmin();

    Table table = TEST_UTIL.createTable(tableName, Bytes.toBytes("f1"));
    for (int i = 0; i < 3000; i++) {
      table.put(new Put(Bytes.toBytes(i)).addColumn(Bytes.toBytes("f1"), Bytes.toBytes("cq"),
        Bytes.toBytes(i)));
    }

    admin.snapshot(snapshotName1, tableName).get();
    admin.snapshot(snapshotName2, tableName).get();
    List<SnapshotDescription> snapshots = syncAdmin.listSnapshots();
    Collections.sort(snapshots, (snap1, snap2) -> {
      assertNotNull(snap1);
      assertNotNull(snap1.getName());
      assertNotNull(snap2);
      assertNotNull(snap2.getName());
      return snap1.getName().compareTo(snap2.getName());
    });

    assertEquals(snapshotName1, snapshots.get(0).getName());
    assertEquals(tableName, snapshots.get(0).getTableName());
    assertEquals(SnapshotType.FLUSH, snapshots.get(0).getType());
    assertEquals(snapshotName2, snapshots.get(1).getName());
    assertEquals(tableName, snapshots.get(1).getTableName());
    assertEquals(SnapshotType.FLUSH, snapshots.get(1).getType());
  }

  @TestTemplate
  public void testCloneSnapshot() throws Exception {
    TableName tableName2 = TableName.valueOf("testCloneSnapshot2");
    Admin syncAdmin = TEST_UTIL.getAdmin();

    Table table = TEST_UTIL.createTable(tableName, Bytes.toBytes("f1"));
    for (int i = 0; i < 3000; i++) {
      table.put(new Put(Bytes.toBytes(i)).addColumn(Bytes.toBytes("f1"), Bytes.toBytes("cq"),
        Bytes.toBytes(i)));
    }

    admin.snapshot(snapshotName1, tableName).get();
    List<SnapshotDescription> snapshots = syncAdmin.listSnapshots();
    assertEquals(1, snapshots.size());
    assertEquals(snapshotName1, snapshots.get(0).getName());
    assertEquals(tableName, snapshots.get(0).getTableName());
    assertEquals(SnapshotType.FLUSH, snapshots.get(0).getType());

    // cloneSnapshot into a existed table.
    boolean failed = false;
    try {
      admin.cloneSnapshot(snapshotName1, tableName).get();
    } catch (Exception e) {
      failed = true;
    }
    assertTrue(failed);

    // cloneSnapshot into a new table.
    assertTrue(!syncAdmin.tableExists(tableName2));
    admin.cloneSnapshot(snapshotName1, tableName2).get();
    syncAdmin.tableExists(tableName2);
  }

  @TestTemplate
  public void testCloneWithSelectedFamilies() throws Exception {
    byte[] row = Bytes.toBytes("row");
    byte[] qualifier = Bytes.toBytes("q");
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY_0))
      .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY_1).setMobEnabled(true)
        .setMobThreshold(0).build())
      .build();
    try (Table table = TEST_UTIL.createTable(descriptor, null)) {
      table.put(new Put(row).addColumn(FAMILY_0, qualifier, Bytes.toBytes("keep"))
        .addColumn(FAMILY_1, qualifier, Bytes.toBytes("omit")));
    }
    admin.snapshot(snapshotName1, tableName).get();
    TEST_UTIL.deleteTable(tableName);

    TableDescriptor source = admin.getSnapshotTableDescriptor(snapshotName1).get();
    assertEquals(tableName, source.getTableName());
    TableName clone = TableName.valueOf("selectedFamilies");
    TableDescriptor withoutMob = TableDescriptorBuilder.newBuilder(clone, source)
      .modifyColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY_1)).build();
    assertThrows(RestoreSnapshotException.class,
      () -> TEST_UTIL.getAdmin().cloneSnapshot(snapshotName1, withoutMob));
    assertFalse(admin.tableExists(clone).get());

    TableDescriptor target =
      TableDescriptorBuilder.newBuilder(clone, source).removeColumnFamily(FAMILY_1)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY))
        .modifyColumnFamily(ColumnFamilyDescriptorBuilder
          .newBuilder(source.getColumnFamily(FAMILY_0)).setMaxVersions(3).build())
        .setCompactionEnabled(false).build();
    admin.cloneSnapshot(snapshotName1, target).get();
    assertEquals(target, admin.getDescriptor(clone).get());
    assertFalse(TEST_UTIL.getHBaseCluster().getRegions(clone).get(0).getTableDescriptor()
      .isCompactionEnabled());
    assertEquals(source, admin.getSnapshotTableDescriptor(snapshotName1).get());

    // Adding the omitted family back must not expose any of its snapshot files.
    admin.addColumnFamily(clone, source.getColumnFamily(FAMILY_1)).get();
    try (Table table = TEST_UTIL.getConnection().getTable(clone)) {
      Result result = table.get(new Get(row));
      assertArrayEquals(Bytes.toBytes("keep"), result.getValue(FAMILY_0, qualifier));
      assertFalse(result.containsColumn(FAMILY_1, qualifier));
      assertFalse(result.containsColumn(FAMILY, qualifier));
    }
  }

  @TestTemplate
  public void testCloneRequiresMatchingFamilyName() throws Exception {
    createTableWithDefaultConf(tableName, null, FAMILY_0, FAMILY_1);
    admin.snapshot(snapshotName1, tableName).get();
    TableName clone = TableName.valueOf("matchingFamily");
    TableDescriptorBuilder target = TableDescriptorBuilder.newBuilder(clone)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY));
    Admin syncAdmin = TEST_UTIL.getAdmin();
    assertThrows(RestoreSnapshotException.class,
      () -> syncAdmin.cloneSnapshot(snapshotName1, target.build()));
    assertFalse(syncAdmin.tableExists(clone));

    // A matching family is sufficient even if the snapshot has no HFiles.
    TableDescriptor matching =
      target.setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY_1)).build();
    admin.cloneSnapshot(snapshotName1, matching).get();
    String tracker = StoreFileTrackerFactory.getStoreFileTrackerName(TEST_UTIL.getConfiguration());
    assertEquals(target.setValue(StoreFileTrackerFactory.TRACKER_IMPL, tracker).build(),
      admin.getDescriptor(clone).get());
  }

  @TestTemplate
  public void testDescriptorCloneErrors() throws Exception {
    Admin syncAdmin = TEST_UTIL.getAdmin();
    assertThrows(SnapshotDoesNotExistException.class,
      () -> syncAdmin.getSnapshotTableDescriptor(snapshotName1));
    createTableWithDefaultConf(tableName);
    TableDescriptor source = syncAdmin.getDescriptor(tableName);
    syncAdmin.snapshot(snapshotName1, tableName);
    // The restore RPC can overwrite a disabled table. The clone RPC must reject it.
    syncAdmin.disableTable(tableName);
    try {
      assertThrows(TableExistsException.class,
        () -> syncAdmin.cloneSnapshot(snapshotName1, source));
    } finally {
      syncAdmin.enableTable(tableName);
    }
    TableName clone = TableName.valueOf("invalidClone");
    TableDescriptor empty = TableDescriptorBuilder.newBuilder(clone)
      .setValue(TableDescriptorChecker.TABLE_SANITY_CHECKS, "false").build();
    assertThrows(DoNotRetryIOException.class, () -> syncAdmin.cloneSnapshot(snapshotName1, empty));
    assertFalse(syncAdmin.tableExists(clone));
    assertThrows(SnapshotDoesNotExistException.class,
      () -> syncAdmin.cloneSnapshot(snapshotName2, TableDescriptorBuilder.copy(clone, source)));
  }

  private void assertResult(TableName tableName, int expectedRowCount) throws IOException {
    try (Table table = TEST_UTIL.getConnection().getTable(tableName)) {
      Scan scan = new Scan();
      try (ResultScanner scanner = table.getScanner(scan)) {
        Result result;
        int rowCount = 0;
        while ((result = scanner.next()) != null) {
          assertArrayEquals(result.getRow(), Bytes.toBytes(rowCount));
          assertArrayEquals(result.getValue(Bytes.toBytes("f1"), Bytes.toBytes("cq")),
            Bytes.toBytes(rowCount));
          rowCount += 1;
        }
        assertEquals(rowCount, expectedRowCount);
      }
    }
  }

  @TestTemplate
  public void testRestoreSnapshot() throws Exception {
    Table table = TEST_UTIL.createTable(tableName, Bytes.toBytes("f1"));
    for (int i = 0; i < 3000; i++) {
      table.put(new Put(Bytes.toBytes(i)).addColumn(Bytes.toBytes("f1"), Bytes.toBytes("cq"),
        Bytes.toBytes(i)));
    }
    assertEquals(0, admin.listSnapshots().get().size());

    admin.snapshot(snapshotName1, tableName).get();
    admin.snapshot(snapshotName2, tableName).get();
    assertEquals(2, admin.listSnapshots().get().size());

    admin.disableTable(tableName).get();
    admin.restoreSnapshot(snapshotName1, true).get();
    admin.enableTable(tableName).get();
    assertResult(tableName, 3000);

    admin.disableTable(tableName).get();
    admin.restoreSnapshot(snapshotName2, false).get();
    admin.enableTable(tableName).get();
    assertResult(tableName, 3000);
  }

  @TestTemplate
  public void testListSnapshots(TestInfo testInfo) throws Exception {
    tableName = TableName.valueOf(testInfo.getTestMethod().get().getName());
    Table table = TEST_UTIL.createTable(tableName, Bytes.toBytes("f1"));
    for (int i = 0; i < 3000; i++) {
      table.put(new Put(Bytes.toBytes(i)).addColumn(Bytes.toBytes("f1"), Bytes.toBytes("cq"),
        Bytes.toBytes(i)));
    }
    assertEquals(0, admin.listSnapshots().get().size());

    admin.snapshot(snapshotName1, tableName).get();
    admin.snapshot(snapshotName2, tableName).get();
    admin.snapshot(snapshotName3, tableName).get();
    assertEquals(3, admin.listSnapshots().get().size());

    assertEquals(3, admin.listSnapshots(Pattern.compile("(.*)")).get().size());
    assertEquals(3, admin.listSnapshots(Pattern.compile("snapshotName(\\d+)")).get().size());
    assertEquals(2, admin.listSnapshots(Pattern.compile("snapshotName[1|3]")).get().size());
    assertEquals(3, admin.listSnapshots(Pattern.compile("snapshot(.*)")).get().size());
    assertEquals(3,
      admin.listTableSnapshots(Pattern.compile("testListSnapshots"), Pattern.compile("s(.*)")).get()
        .size());
    assertEquals(0,
      admin.listTableSnapshots(Pattern.compile("fakeTableName"), Pattern.compile("snap(.*)")).get()
        .size());
    assertEquals(2,
      admin.listTableSnapshots(Pattern.compile("test(.*)"), Pattern.compile("snap(.*)[1|3]")).get()
        .size());
  }

  @TestTemplate
  public void testDeleteSnapshots() throws Exception {
    Table table = TEST_UTIL.createTable(tableName, Bytes.toBytes("f1"));
    for (int i = 0; i < 3000; i++) {
      table.put(new Put(Bytes.toBytes(i)).addColumn(Bytes.toBytes("f1"), Bytes.toBytes("cq"),
        Bytes.toBytes(i)));
    }
    assertEquals(0, admin.listSnapshots().get().size());

    admin.snapshot(snapshotName1, tableName).get();
    admin.snapshot(snapshotName2, tableName).get();
    admin.snapshot(snapshotName3, tableName).get();
    assertEquals(3, admin.listSnapshots().get().size());

    admin.deleteSnapshot(snapshotName1).get();
    assertEquals(2, admin.listSnapshots().get().size());

    admin.deleteSnapshots(Pattern.compile("(.*)abc")).get();
    assertEquals(2, admin.listSnapshots().get().size());

    admin.deleteSnapshots(Pattern.compile("(.*)1")).get();
    assertEquals(2, admin.listSnapshots().get().size());

    admin.deleteTableSnapshots(Pattern.compile("(.*)"), Pattern.compile("(.*)1")).get();
    assertEquals(2, admin.listSnapshots().get().size());

    admin.deleteTableSnapshots(Pattern.compile("(.*)"), Pattern.compile("(.*)2")).get();
    assertEquals(1, admin.listSnapshots().get().size());

    admin.deleteTableSnapshots(Pattern.compile("(.*)"), Pattern.compile("(.*)3")).get();
    assertEquals(0, admin.listSnapshots().get().size());
  }
}
