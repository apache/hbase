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

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.InvalidFamilyOperationException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RegionCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RegionObserver;
import org.apache.hadoop.hbase.mob.MobUtils;
import org.apache.hadoop.hbase.regionserver.CompactSplit;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.InternalScanner;
import org.apache.hadoop.hbase.regionserver.NoSuchColumnFamilyException;
import org.apache.hadoop.hbase.regionserver.ScanType;
import org.apache.hadoop.hbase.regionserver.Store;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionConfiguration;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionLifeCycleTracker;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionRequest;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Verifies that {@link CompactType#MOB} compaction requests target only MOB-enabled stores on
 * RegionServers and that Admin and AsyncAdmin report their combined state across regions.
 */
@Tag(MediumTests.TAG)
@Tag(ClientTests.TAG)
public class TestAsyncAdminMobCompaction {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();

  private static final byte[] MOB_FAMILY = Bytes.toBytes("mob");

  private static final byte[] NORMAL_FAMILY = Bytes.toBytes("normal");

  private static final byte[] QUALIFIER = Bytes.toBytes("q");

  private static final int FLUSHES = 4;

  private static AsyncConnection ASYNC_CONN;

  private TableName tableName;

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    // Suppress automatic minor compactions while loading data.
    TEST_UTIL.getConfiguration().setInt(CompactionConfiguration.HBASE_HSTORE_COMPACTION_MIN_KEY,
      100);
    // Both compactions must be able to reach preCompact before either is released.
    TEST_UTIL.getConfiguration().setInt(CompactSplit.SMALL_COMPACTION_THREADS, 2);
    TEST_UTIL.startMiniCluster(1);
    ASYNC_CONN = ConnectionFactory.createAsyncConnection(TEST_UTIL.getConfiguration()).get();
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    if (ASYNC_CONN != null) {
      ASYNC_CONN.close();
    }
    TEST_UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUp(TestInfo testInfo) {
    tableName = TableName.valueOf(testInfo.getTestMethod().get().getName());
  }

  private TableDescriptorBuilder tableBuilder(boolean withMobFamily) {
    TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(NORMAL_FAMILY));
    if (withMobFamily) {
      builder.setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(MOB_FAMILY)
        .setMobEnabled(true).setMobThreshold(0).build());
    }
    return builder;
  }

  private void createTable(boolean withMobFamily) throws Exception {
    ASYNC_CONN.getAdmin().createTable(tableBuilder(withMobFamily).build()).get();
  }

  private void createTableWithObserver(byte[]... splitKeys) throws Exception {
    TableDescriptor desc =
      tableBuilder(true).setCoprocessor(BlockingObserver.class.getName()).build();
    ASYNC_CONN.getAdmin().createTable(desc, splitKeys).get();
    loadAndFlush(MOB_FAMILY, NORMAL_FAMILY);
  }

  private void loadAndFlush(byte[]... families) throws Exception {
    AsyncTable<?> table = ASYNC_CONN.getTable(tableName);
    for (int i = 0; i < FLUSHES; i++) {
      List<CompletableFuture<Void>> futures = new ArrayList<>();
      for (int k = 0; k < 10; k++) {
        // Each flush must write to both sides of the row-5 split.
        Put put = new Put(Bytes.toBytes("row-" + k + "-" + i));
        for (byte[] family : families) {
          put.addColumn(family, QUALIFIER, Bytes.toBytes("value-" + i + "-" + k));
        }
        futures.add(table.put(put));
      }
      CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0])).get();
      TEST_UTIL.flush(tableName);
    }
  }

  private int countStoreFiles(byte[] family) {
    int count = 0;
    for (HRegion region : TEST_UTIL.getHBaseCluster().getRegions(tableName)) {
      count += region.getStoreFileList(new byte[][] { family }).size();
    }
    return count;
  }

  private void assertMajorCompactsOnlyMobFamily(CompletableFuture<Void> request) throws Exception {
    request.get();
    TEST_UTIL.waitFor(60000, () -> countStoreFiles(MOB_FAMILY) == 1);
    assertEquals(FLUSHES, countStoreFiles(NORMAL_FAMILY));
  }

  // Hold the compaction open while both Admin APIs query its state.
  public static class BlockingObserver implements RegionCoprocessor, RegionObserver {
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @Override
    public Optional<RegionObserver> getRegionObserver() {
      return Optional.of(this);
    }

    @Override
    public InternalScanner preCompact(ObserverContext<? extends RegionCoprocessorEnvironment> c,
      Store store, InternalScanner scanner, ScanType scanType, CompactionLifeCycleTracker tracker,
      CompactionRequest request) throws IOException {
      started.countDown();
      try {
        if (!release.await(60, TimeUnit.SECONDS)) {
          throw new IOException("Timed out waiting for the compaction state check");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException(e);
      }
      return scanner;
    }
  }

  private static void allowMinorCompaction(HRegion region, byte[] family) {
    // Allow a minor compaction only after the test has finished flushing.
    region.getStore(family).getStoreEngine().getCompactionPolicy().getConf()
      .setMinFilesToCompact(FLUSHES);
  }

  private void assertCompactionState(CompactionState expectedState,
    CompactionState expectedMobState) throws Exception {
    AsyncAdmin admin = ASYNC_CONN.getAdmin();
    assertEquals(expectedState, admin.getCompactionState(tableName).get());
    assertEquals(expectedMobState, admin.getCompactionState(tableName, CompactType.MOB).get());
    assertEquals(expectedMobState,
      TEST_UTIL.getAdmin().getCompactionState(tableName, CompactType.MOB));
  }

  private void checkCompactionState(CompactType type, CompactionState expectedState,
    CompactionState expectedMobState) throws Exception {
    AsyncAdmin admin = ASYNC_CONN.getAdmin();
    createTableWithObserver();
    Set<String> mobFiles = listMobFiles();
    HRegion region = TEST_UTIL.getHBaseCluster().getRegions(tableName).get(0);
    BlockingObserver observer = region.getCoprocessorHost().findCoprocessor(BlockingObserver.class);
    byte[] family = type == CompactType.MOB ? MOB_FAMILY : NORMAL_FAMILY;
    try {
      if (expectedState == CompactionState.MINOR) {
        allowMinorCompaction(region, family);
        admin.compact(tableName, family, type).get();
      } else {
        admin.majorCompact(tableName, family, type).get();
      }
      assertTrue(observer.started.await(30, TimeUnit.SECONDS), "Compaction did not start");
      assertCompactionState(expectedState, expectedMobState);
    } finally {
      observer.release.countDown();
    }
    waitForNoCompaction();
    assertEquals(CompactionState.NONE, admin.getCompactionState(tableName, CompactType.MOB).get());
    if (type == CompactType.MOB) {
      // Both requests select all store files here, even when the reported state is MINOR.
      assertFalse(mobFiles.containsAll(listMobFiles()));
    } else {
      assertEquals(mobFiles, listMobFiles());
    }
  }

  @Test
  public void testMobCompactionState() throws Exception {
    checkCompactionState(CompactType.MOB, CompactionState.MAJOR, CompactionState.MAJOR);
  }

  @Test
  public void testMobCompactionStateMinor() throws Exception {
    checkCompactionState(CompactType.MOB, CompactionState.MINOR, CompactionState.MINOR);
  }

  @Test
  public void testMobCompactionStateIgnoresNormalFamily() throws Exception {
    checkCompactionState(CompactType.NORMAL, CompactionState.MAJOR, CompactionState.NONE);
  }

  private void checkConcurrentCompactions(byte[] majorFamily, CompactionState expectedMobState)
    throws Exception {
    createTableWithObserver(Bytes.toBytes("row-5"));
    List<HRegion> regions = TEST_UTIL.getHBaseCluster().getRegions(tableName);
    assertEquals(2, regions.size());
    HRegion majorRegion = regions.get(0);
    HRegion minorRegion = regions.get(1);
    allowMinorCompaction(minorRegion, MOB_FAMILY);
    // Each region has its own observer. Wait for both before checking the table state.
    BlockingObserver majorObserver =
      majorRegion.getCoprocessorHost().findCoprocessor(BlockingObserver.class);
    BlockingObserver minorObserver =
      minorRegion.getCoprocessorHost().findCoprocessor(BlockingObserver.class);
    AsyncAdmin admin = ASYNC_CONN.getAdmin();
    byte[] majorRegionName = majorRegion.getRegionInfo().getRegionName();
    byte[] minorRegionName = minorRegion.getRegionInfo().getRegionName();
    try {
      admin.majorCompactRegion(majorRegionName, majorFamily).get();
      admin.compactRegion(minorRegionName, MOB_FAMILY).get();
      assertTrue(majorObserver.started.await(30, TimeUnit.SECONDS),
        "Major compaction did not start");
      assertTrue(minorObserver.started.await(30, TimeUnit.SECONDS),
        "Minor compaction did not start");
      assertEquals(CompactionState.MAJOR, admin.getCompactionStateForRegion(majorRegionName).get());
      assertEquals(CompactionState.MINOR, admin.getCompactionStateForRegion(minorRegionName).get());
      assertCompactionState(CompactionState.MAJOR_AND_MINOR, expectedMobState);
    } finally {
      majorObserver.release.countDown();
      minorObserver.release.countDown();
    }
    waitForNoCompaction();
    assertCompactionState(CompactionState.NONE, CompactionState.NONE);
  }

  @Test
  public void testMobCompactionStateAcrossRegions() throws Exception {
    checkConcurrentCompactions(MOB_FAMILY, CompactionState.MAJOR_AND_MINOR);
  }

  @Test
  public void testConcurrentMobAndNormalCompactions() throws Exception {
    checkConcurrentCompactions(NORMAL_FAMILY, CompactionState.MINOR);
  }

  @Test
  public void testMajorCompactTable() throws Exception {
    createTable(true);
    loadAndFlush(MOB_FAMILY, NORMAL_FAMILY);
    assertEquals(FLUSHES, countStoreFiles(MOB_FAMILY));
    assertEquals(FLUSHES, countStoreFiles(NORMAL_FAMILY));
    assertMajorCompactsOnlyMobFamily(
      ASYNC_CONN.getAdmin().majorCompact(tableName, CompactType.MOB));
  }

  @Test
  public void testMajorCompactFamily() throws Exception {
    createTable(true);
    loadAndFlush(MOB_FAMILY, NORMAL_FAMILY);
    assertMajorCompactsOnlyMobFamily(
      ASYNC_CONN.getAdmin().majorCompact(tableName, MOB_FAMILY, CompactType.MOB));
  }

  @Test
  public void testSyncAdminMajorCompact() throws Exception {
    createTable(true);
    loadAndFlush(MOB_FAMILY, NORMAL_FAMILY);
    try (Admin admin = TEST_UTIL.getConnection().getAdmin()) {
      admin.majorCompact(tableName, CompactType.MOB);
    }
    TEST_UTIL.waitFor(60000, () -> countStoreFiles(MOB_FAMILY) == 1);
    assertEquals(FLUSHES, countStoreFiles(NORMAL_FAMILY));
  }

  private Set<String> listMobFiles() throws IOException {
    Path mobFamilyDir = MobUtils.getMobFamilyPath(TEST_UTIL.getConfiguration(), tableName,
      Bytes.toString(MOB_FAMILY));
    Set<String> names = new HashSet<>();
    for (FileStatus status : TEST_UTIL.getTestFileSystem().listStatus(mobFamilyDir)) {
      names.add(status.getPath().getName());
    }
    return names;
  }

  private void waitForNoCompaction() throws Exception {
    TEST_UTIL.waitFor(60000,
      () -> ASYNC_CONN.getAdmin().getCompactionState(tableName).get() == CompactionState.NONE);
  }

  /**
   * The minimum file count exceeds the number of store files in this test, so neither minor
   * compaction request selects any files. An explicit major compaction still rewrites the MOB
   * files.
   */
  @Test
  public void testMinorCompact() throws Exception {
    createTable(true);
    loadAndFlush(MOB_FAMILY, NORMAL_FAMILY);
    Set<String> mobFiles = listMobFiles();
    assertEquals(FLUSHES, mobFiles.size());

    AsyncAdmin admin = ASYNC_CONN.getAdmin();
    admin.compact(tableName, CompactType.MOB).get();
    admin.compact(tableName, MOB_FAMILY, CompactType.MOB).get();
    waitForNoCompaction();
    assertEquals(mobFiles, listMobFiles());
    assertEquals(FLUSHES, countStoreFiles(NORMAL_FAMILY));

    // A major compaction of the same table writes a new MOB file. The files it replaces stay
    // until the MOB file cleaner removes them.
    admin.majorCompact(tableName, CompactType.MOB).get();
    TEST_UTIL.waitFor(60000, () -> !mobFiles.containsAll(listMobFiles()));
    assertEquals(FLUSHES, countStoreFiles(NORMAL_FAMILY));
  }

  private static void assertFailsWith(Class<? extends Throwable> expected,
    CompletableFuture<Void> request) {
    ExecutionException e = assertThrows(ExecutionException.class, request::get);
    assertThat(e.getCause(), instanceOf(expected));
  }

  @Test
  public void testInvalidRequests() throws Exception {
    createTable(true);
    AsyncAdmin admin = ASYNC_CONN.getAdmin();
    assertFailsWith(InvalidFamilyOperationException.class,
      admin.majorCompact(tableName, NORMAL_FAMILY, CompactType.MOB));
    assertFailsWith(NoSuchColumnFamilyException.class,
      admin.compact(tableName, Bytes.toBytes("missing"), CompactType.MOB));
    assertFailsWith(TableNotFoundException.class,
      admin.majorCompact(TableName.valueOf("missingTable"), CompactType.MOB));
  }

  @Test
  public void testTableWithoutMobFamily() throws Exception {
    createTable(false);
    assertFailsWith(InvalidFamilyOperationException.class,
      ASYNC_CONN.getAdmin().majorCompact(tableName, CompactType.MOB));
  }
}
