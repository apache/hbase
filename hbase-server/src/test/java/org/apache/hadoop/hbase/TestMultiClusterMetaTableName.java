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
package org.apache.hadoop.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.RegionLocator;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.apache.hadoop.hbase.util.JVMClusterUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import org.apache.hadoop.hbase.shaded.protobuf.generated.RegistryProtos.GetClusterIdRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RegistryProtos.GetClusterIdResponse;

/**
 * Proves that a single JVM can talk to two clusters whose meta tables have different names
 * (HBASE-29691 / HBASE-29881).
 * <p>
 * Cluster A uses the default {@code hbase:meta}. Cluster B is configured with
 * {@code hbase.meta.table.suffix=replica1}, so its meta table is {@code hbase:meta_replica1}. The
 * JVM-wide {@link TableName#META_TABLE_NAME} static is computed at class load from a configuration
 * without the suffix, so it is {@code hbase:meta} and does not match cluster B. Both clusters run
 * in this JVM, and the client connections are built from a configuration that has no suffix, so
 * every client and server code path has to use the dynamically discovered name for this test to
 * pass.
 * <p>
 * Tests are ordered because the later ones (meta server crash, master restart) disrupt cluster B.
 */
@Tag(MiscTests.TAG)
@Tag(LargeTests.TAG)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestMultiClusterMetaTableName {

  private static final String SUFFIX = "replica1";
  private static final TableName DEFAULT_META = TableName.valueOf("hbase:meta");
  private static final TableName SUFFIXED_META = TableName.valueOf("hbase:meta_" + SUFFIX);

  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");

  private static final HBaseTestingUtil UTIL_A = new HBaseTestingUtil();
  private static final HBaseTestingUtil UTIL_B = new HBaseTestingUtil();

  /** Client connections built from a suffix-free configuration, both open at once. */
  private static Connection connA;
  private static Connection connB;

  @BeforeAll
  public static void setUp() throws Exception {
    UTIL_A.startMiniZKCluster();
    String zkPort = UTIL_A.getConfiguration().get(HConstants.ZOOKEEPER_CLIENT_PORT);
    UTIL_A.getConfiguration().set(HConstants.ZOOKEEPER_ZNODE_PARENT, "/clusterA");

    Configuration confB = UTIL_B.getConfiguration();
    confB.set(HConstants.ZOOKEEPER_ZNODE_PARENT, "/clusterB");
    confB.set(HConstants.ZOOKEEPER_CLIENT_PORT, zkPort);
    confB.set(HConstants.HBASE_META_TABLE_SUFFIX, SUFFIX);
    UTIL_B.setZkCluster(UTIL_A.getZkCluster());

    UTIL_A.startMiniCluster(2);
    UTIL_B.startMiniCluster(2);

    connA = createClientConnection(UTIL_A);
    connB = createClientConnection(UTIL_B);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    closeQuietly(connA);
    closeQuietly(connB);
    UTIL_B.shutdownMiniCluster();
    UTIL_A.shutdownMiniCluster();
  }

  /**
   * Builds a client connection from a fresh configuration that does not carry the meta suffix, so
   * the only way the client can learn cluster B's meta table name is from the cluster itself.
   */
  private static Connection createClientConnection(HBaseTestingUtil util) throws Exception {
    Configuration clientConf = HBaseConfiguration.create();
    clientConf.unset(HConstants.HBASE_META_TABLE_SUFFIX);
    return ConnectionFactory.createConnection(new URI(util.getRpcConnnectionURI()), clientConf);
  }

  private static void closeQuietly(Connection conn) {
    if (conn != null) {
      try {
        conn.close();
      } catch (IOException e) {
        // ignore
      }
    }
  }

  @Test
  @Order(1)
  public void testEachConnectionDiscoversItsOwnMetaTableName() throws Exception {
    // Precondition: the JVM-wide static does not match cluster B. Without this the test would not
    // prove anything.
    @SuppressWarnings("deprecation")
    TableName jvmStatic = TableName.META_TABLE_NAME;
    assertEquals(DEFAULT_META, jvmStatic);

    assertEquals(DEFAULT_META, UTIL_A.getMiniHBaseCluster().getMaster().getMetaTableName());
    assertEquals(SUFFIXED_META, UTIL_B.getMiniHBaseCluster().getMaster().getMetaTableName());

    assertEquals(DEFAULT_META, connA.getMetaTableName());
    assertEquals(SUFFIXED_META, connB.getMetaTableName());
    assertEquals(SUFFIXED_META, connB.getMetaTable().getName());

    try (AsyncConnection asyncB = FutureUtils.get(ConnectionFactory.createAsyncConnection(
      new URI(UTIL_B.getRpcConnnectionURI()), HBaseConfiguration.create()))) {
      assertEquals(SUFFIXED_META, asyncB.getMetaTableName());
    }

    // Region servers learn the name from their master, too.
    for (JVMClusterUtil.RegionServerThread t : UTIL_B.getMiniHBaseCluster()
      .getLiveRegionServerThreads()) {
      assertEquals(SUFFIXED_META, t.getRegionServer().getMetaTableName());
    }
  }

  @Test
  @Order(2)
  public void testMetaTableLaidOutUnderClusterSpecificName() throws Exception {
    FileSystem fs = UTIL_B.getTestFileSystem();
    Path rootDir = CommonFSUtils.getRootDir(UTIL_B.getConfiguration());
    assertTrue(fs.exists(CommonFSUtils.getTableDir(rootDir, SUFFIXED_META)),
      "cluster B should store its meta table as " + SUFFIXED_META);
    assertFalse(fs.exists(CommonFSUtils.getTableDir(rootDir, DEFAULT_META)),
      "cluster B should not have a " + DEFAULT_META + " table");
  }

  @Test
  @Order(3)
  public void testDataPathAgainstBothClustersInterleaved() throws Exception {
    TableName tn = TableName.valueOf("testDataPath");
    createTable(connA, tn);
    createTable(connB, tn);

    try (Table tA = connA.getTable(tn); Table tB = connB.getTable(tn)) {
      tA.put(new Put(Bytes.toBytes("rowA")).addColumn(FAMILY, QUALIFIER, Bytes.toBytes("a")));
      tB.put(new Put(Bytes.toBytes("rowB")).addColumn(FAMILY, QUALIFIER, Bytes.toBytes("b")));

      assertArrayEquals(Bytes.toBytes("a"),
        tA.get(new Get(Bytes.toBytes("rowA"))).getValue(FAMILY, QUALIFIER));
      assertArrayEquals(Bytes.toBytes("b"),
        tB.get(new Get(Bytes.toBytes("rowB"))).getValue(FAMILY, QUALIFIER));

      // The two clusters are isolated from each other.
      assertTrue(tA.get(new Get(Bytes.toBytes("rowB"))).isEmpty());
      assertTrue(tB.get(new Get(Bytes.toBytes("rowA"))).isEmpty());

      assertEquals(1, countRows(tA));
      assertEquals(1, countRows(tB));
    }
  }

  @Test
  @Order(4)
  public void testAdminAndLocatorPathsOnSuffixedCluster() throws Exception {
    TableName tn = TableName.valueOf("testAdminAndLocator");
    createTable(connB, tn);

    try (Admin admin = connB.getAdmin(); RegionLocator locator = connB.getRegionLocator(tn)) {
      assertEquals(1, admin.getRegions(tn).size());
      assertEquals(1, locator.getAllRegionLocations().size());
      assertEquals(1, locator.getRegionLocationsPage(HConstants.EMPTY_START_ROW, 10).size());

      RegionInfo metaRegion = RegionInfoBuilder.firstMetaRegionInfo(SUFFIXED_META);
      assertEquals(1, admin.getRegions(SUFFIXED_META).size());
      assertEquals(metaRegion.getRegionNameAsString(),
        admin.getRegions(SUFFIXED_META).get(0).getRegionNameAsString());
    }

    // The client can read cluster B's meta table directly and finds the user table's region.
    try (Table meta = connB.getMetaTable()) {
      assertTrue(countRowsWithPrefix(meta, tn) >= 1, "meta should contain a row for " + tn);
    }
  }

  @Test
  @Order(5)
  public void testSplitOnSuffixedCluster() throws Exception {
    TableName tn = TableName.valueOf("testSplit");
    createTable(connB, tn);
    try (Table t = connB.getTable(tn)) {
      for (char c = 'a'; c <= 'z'; c++) {
        t.put(
          new Put(Bytes.toBytes(String.valueOf(c))).addColumn(FAMILY, QUALIFIER, Bytes.toBytes(c)));
      }
    }
    try (Admin admin = connB.getAdmin()) {
      admin.flush(tn);
      admin.split(tn, Bytes.toBytes("m"));
      UTIL_B.waitFor(60_000, () -> admin.getRegions(tn).size() == 2);
    }
    try (Table t = connB.getTable(tn); RegionLocator locator = connB.getRegionLocator(tn)) {
      assertEquals(2, locator.getAllRegionLocations().size());
      assertNotNull(t.get(new Get(Bytes.toBytes("b"))).getValue(FAMILY, QUALIFIER));
      assertNotNull(t.get(new Get(Bytes.toBytes("y"))).getValue(FAMILY, QUALIFIER));
    }
  }

  @Test
  @Order(6)
  public void testMetaReassignedAfterMetaServerCrash() throws Exception {
    TableName tn = TableName.valueOf("testMetaServerCrash");
    createTable(connB, tn);

    HRegionServer metaServer = findServerHoldingMeta(UTIL_B, SUFFIXED_META);
    assertNotNull(metaServer, "some region server in cluster B should host " + SUFFIXED_META);
    UTIL_B.getMiniHBaseCluster().killRegionServer(metaServer.getServerName());
    UTIL_B.getMiniHBaseCluster().waitForRegionServerToStop(metaServer.getServerName(), 60_000);

    // Keep cluster B at two region servers so reassignment has somewhere to go.
    UTIL_B.getMiniHBaseCluster().startRegionServer();
    UTIL_B.waitFor(120_000, () -> {
      HRegionServer rs = findServerHoldingMeta(UTIL_B, SUFFIXED_META);
      return rs != null && !rs.getServerName().equals(metaServer.getServerName());
    });
    UTIL_B.waitUntilNoRegionsInTransition(120_000);

    assertPutAndGet(connB, tn, "afterMetaCrash");
    // Cluster A is untouched.
    assertPutAndGet(connA, TableName.valueOf("testDataPath"), "stillWorks");
  }

  @Test
  @Order(7)
  public void testMasterRestartReloadsMetaTableName() throws Exception {
    TableName tn = TableName.valueOf("testMasterRestart");
    createTable(connB, tn);

    SingleProcessHBaseCluster clusterB = UTIL_B.getMiniHBaseCluster();
    clusterB.stopMaster(0);
    clusterB.waitOnMaster(0);
    clusterB.startMaster();
    assertTrue(clusterB.waitForActiveAndReadyMaster(120_000));

    HMaster master = clusterB.getMaster();
    assertEquals(SUFFIXED_META, master.getMetaTableName());
    assertTrue(master.waitForMetaOnline());

    assertPutAndGet(connB, tn, "afterMasterRestart");
    try (Admin admin = connB.getAdmin()) {
      assertEquals(1, admin.getRegions(tn).size());
    }
  }

  /**
   * Meta tables are catalog tables on every cluster, including another cluster's meta table that is
   * visible on shared storage. None of them may be modified, disabled or deleted.
   */
  @Test
  @Order(8)
  public void testNoClusterCanModifyAnyMetaTable() throws Exception {
    HMaster masterA = UTIL_A.getMiniHBaseCluster().getMaster();
    HMaster masterB = UTIL_B.getMiniHBaseCluster().getMaster();
    for (HMaster master : new HMaster[] { masterA, masterB }) {
      for (TableName meta : new TableName[] { DEFAULT_META, SUFFIXED_META,
        TableName.valueOf("hbase:meta_othercluster") }) {
        IOException e = assertThrows(IOException.class, () -> master.checkTableModifiable(meta),
          master.getServerName() + " must refuse to modify " + meta);
        assertEquals("Can't modify catalog tables", e.getMessage());
      }
    }
  }

  /**
   * A backup master has not loaded the persisted name, so it answers GetClusterId with its
   * configured meta table name. That is this cluster's name, not the JVM-wide static.
   */
  @Test
  @Order(9)
  public void testBackupMasterAnswersGetClusterIdWithConfiguredName() throws Exception {
    SingleProcessHBaseCluster clusterB = UTIL_B.getMiniHBaseCluster();
    HMaster active = clusterB.getMaster();
    HMaster backup = clusterB.startMaster().getMaster();
    UTIL_B.waitFor(60_000, () -> active.getBackupMasters().contains(backup.getServerName()));
    assertFalse(backup.isActiveMaster(), "the new master should be a backup");
    assertEquals(SUFFIXED_META, backup.getMetaTableName());
    GetClusterIdResponse resp =
      backup.getRpcServices().getClusterId(null, GetClusterIdRequest.getDefaultInstance());
    assertEquals(SUFFIXED_META.getNameAsString(), resp.getMetaTableName());
  }

  private static void createTable(Connection conn, TableName tn) throws IOException {
    try (Admin admin = conn.getAdmin()) {
      admin.createTable(TableDescriptorBuilder.newBuilder(tn)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY)).build());
    }
  }

  private static void assertPutAndGet(Connection conn, TableName tn, String row)
    throws IOException {
    try (Table t = conn.getTable(tn)) {
      t.put(new Put(Bytes.toBytes(row)).addColumn(FAMILY, QUALIFIER, Bytes.toBytes(row)));
      assertArrayEquals(Bytes.toBytes(row),
        t.get(new Get(Bytes.toBytes(row))).getValue(FAMILY, QUALIFIER));
    }
  }

  private static int countRows(Table t) throws IOException {
    int count = 0;
    try (ResultScanner scanner = t.getScanner(new Scan())) {
      for (Result ignored : scanner) {
        count++;
      }
    }
    return count;
  }

  private static int countRowsWithPrefix(Table meta, TableName tn) throws IOException {
    int count = 0;
    try (ResultScanner scanner =
      meta.getScanner(new Scan().setRowPrefixFilter(Bytes.toBytes(tn.getNameAsString() + ",")))) {
      for (Result ignored : scanner) {
        count++;
      }
    }
    return count;
  }

  private static HRegionServer findServerHoldingMeta(HBaseTestingUtil util, TableName metaName) {
    List<JVMClusterUtil.RegionServerThread> threads =
      util.getMiniHBaseCluster().getLiveRegionServerThreads();
    for (JVMClusterUtil.RegionServerThread t : threads) {
      HRegionServer rs = t.getRegionServer();
      if (!rs.isStopped() && !rs.getRegions(metaName).isEmpty()) {
        return rs;
      }
    }
    return null;
  }
}
