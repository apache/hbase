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
package org.apache.hadoop.hbase.security.access;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.security.PrivilegedExceptionAction;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies early authorization of client region compaction requests while preserving access for
 * authorized callers and internal compactions.
 */
@Tag(SecurityTests.TAG)
@Tag(MediumTests.TAG)
public class TestCompactRegionPermission {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final TableName TABLE = TableName.valueOf("TestCompactRegionPermission");
  private static final byte[] FAMILY = Bytes.toBytes("f");

  private static User noPermsUser;
  private static User readWriteUser;
  private static User createUser;
  private static User adminUser;

  @BeforeAll
  public static void setUp() throws Exception {
    Configuration conf = UTIL.getConfiguration();
    SecureTestUtil.enableSecurity(conf);
    SecureTestUtil.verifyConfiguration(conf);
    UTIL.startMiniCluster();
    UTIL.waitTableAvailable(PermissionStorage.ACL_TABLE_NAME.getName(), 30 * 1000);
    UTIL.createTable(TABLE, FAMILY);
    noPermsUser = User.createUserForTesting(conf, "compact_no_perms", new String[0]);
    readWriteUser = User.createUserForTesting(conf, "compact_rw", new String[0]);
    createUser = User.createUserForTesting(conf, "compact_create", new String[0]);
    adminUser = User.createUserForTesting(conf, "compact_admin", new String[0]);
    SecureTestUtil.grantOnTable(UTIL, readWriteUser.getShortName(), TABLE, null, null,
      Permission.Action.READ, Permission.Action.WRITE);
    SecureTestUtil.grantOnTable(UTIL, createUser.getShortName(), TABLE, null, null,
      Permission.Action.CREATE);
    SecureTestUtil.grantGlobal(UTIL, adminUser.getShortName(), Permission.Action.ADMIN);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  private static HRegion region() {
    return UTIL.getMiniHBaseCluster().getRegions(TABLE).get(0);
  }

  private static void writeTwoFiles() throws IOException {
    try (Table table = UTIL.getConnection().getTable(TABLE)) {
      for (int i = 0; i < 2; i++) {
        table.put(new Put(Bytes.toBytes("row" + i)).addColumn(FAMILY, FAMILY, Bytes.toBytes(i)));
        UTIL.flush(TABLE);
      }
    }
  }

  private static void majorCompactAs(User user) throws Exception {
    byte[] regionName = region().getRegionInfo().getRegionName();
    user.runAs((PrivilegedExceptionAction<Void>) () -> {
      try (Connection conn = ConnectionFactory.createConnection(UTIL.getConfiguration());
        Admin admin = conn.getAdmin()) {
        admin.majorCompactRegion(regionName);
      }
      return null;
    });
  }

  private static void assertDenied(User user) {
    Exception e = assertThrows(Exception.class, () -> majorCompactAs(user));
    Throwable t = e;
    while (t != null && !(t instanceof AccessDeniedException)) {
      t = t.getCause();
    }
    assertTrue(t instanceof AccessDeniedException, "Expected AccessDeniedException, got " + e);
  }

  @Test
  public void testDeniedBeforeQueued() throws Exception {
    writeTwoFiles();
    HRegion region = region();
    assertDenied(noPermsUser);
    assertDenied(readWriteUser);
    assertTrue(region.getStore(FAMILY).getStorefilesCount() >= 2);
  }

  @Test
  public void testPermittedCallersCompact() throws Exception {
    writeTwoFiles();
    majorCompactAs(createUser);
    UTIL.waitFor(60000, () -> region().getStore(FAMILY).getStorefilesCount() == 1);
    writeTwoFiles();
    majorCompactAs(adminUser);
    UTIL.waitFor(60000, () -> region().getStore(FAMILY).getStorefilesCount() == 1);
  }

  @Test
  public void testServerCompactionUnaffected() throws Exception {
    writeTwoFiles();
    // Direct region compaction bypasses the RPC layer and runs under the server identity.
    region().compact(true);
    assertEquals(1, region().getStore(FAMILY).getStorefilesCount());
  }
}
