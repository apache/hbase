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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeepDeletedCells;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.ManualEnvironmentEdge;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestScanEvaluationTimestamp {
  private static final byte[] FAMILY = Bytes.toBytes("f");
  private static final byte[] ROW = Bytes.toBytes("r");
  private static final byte[] QUALIFIER = Bytes.toBytes("q");
  private static final long BASE = 1700000000000L;
  private static final long TARGET = BASE + 5000;
  private final HBaseTestingUtil util = new HBaseTestingUtil();
  private final ManualEnvironmentEdge edge = new ManualEnvironmentEdge();
  private HRegion region;

  @BeforeEach
  public void setUp() {
    edge.setValue(BASE);
    EnvironmentEdgeManager.injectEdge(edge);
  }

  @AfterEach
  public void tearDown() throws IOException {
    try {
      if (region != null) {
        HBaseTestingUtil.closeRegionAndWAL(region);
      }
    } finally {
      EnvironmentEdgeManager.reset();
      util.cleanupTestDir();
    }
  }

  private void createRegion(boolean newVersionBehavior, int ttl) throws IOException {
    createRegion(newVersionBehavior, ttl, KeepDeletedCells.FALSE);
  }

  private void createRegion(boolean newVersionBehavior, int ttl, KeepDeletedCells keepDeletedCells)
    throws IOException {
    region = util.createLocalHRegion(
      TableDescriptorBuilder.newBuilder(TableName.valueOf("evaluation")).setCompactionEnabled(false)
        .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY).setMaxVersions(5)
          .setTimeToLive(ttl).setNewVersionBehavior(newVersionBehavior)
          .setKeepDeletedCells(keepDeletedCells).build())
        .build(),
      null, null);
  }

  private List<ExtendedCell> scan(Scan scan) throws IOException {
    List<ExtendedCell> cells = new ArrayList<>();
    try (RegionScanner scanner = region.getScanner(scan)) {
      boolean more;
      do {
        List<ExtendedCell> batch = new ArrayList<>();
        more = scanner.next(batch);
        cells.addAll(batch);
      } while (more);
    }
    return cells;
  }

  private void assertVersions(Get get, long... timestamps) throws IOException {
    Result result = region.get(get);
    assertArrayEquals(timestamps,
      result.isEmpty()
        ? new long[0]
        : result.listCells().stream().mapToLong(Cell::getTimestamp).toArray());
    assertArrayEquals(timestamps,
      scan(new Scan(get)).stream().mapToLong(Cell::getTimestamp).toArray());
    assertArrayEquals(timestamps, scan(new Scan(get).addColumn(FAMILY, QUALIFIER)).stream()
      .mapToLong(Cell::getTimestamp).toArray());
  }

  private void put(byte[] row, long timestamp) throws IOException {
    region.put(new Put(row).addColumn(FAMILY, QUALIFIER, timestamp, Bytes.toBytes(timestamp)));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testTtlsAndExpiredFileSelection(boolean newVersionBehavior) throws IOException {
    createRegion(newVersionBehavior, 10);
    region.put(new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cf-alive"), BASE, ROW));
    region.put(new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cf-boundary"), BASE - 5000, ROW));
    region.put(
      new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cf-expired"), BASE - 6000, ROW).setTTL(30000));
    region.put(new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cell-alive"), BASE, ROW).setTTL(7000));
    region
      .put(new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cell-boundary"), BASE, ROW).setTTL(5000));
    region
      .put(new Put(ROW).addColumn(FAMILY, Bytes.toBytes("cell-expired"), BASE, ROW).setTTL(4000));
    for (boolean flushed : new boolean[] { false, true }) {
      if (flushed) {
        region.flush(true);
        edge.setValue(BASE + 30000);
        assertTrue(region.get(new Get(ROW)).isEmpty());
        assertTrue(scan(new Scan()).isEmpty());
      }
      Get get = new Get(ROW).setEvaluationTimestamp(TARGET);
      assertEquals(4, region.get(get).size());
      assertEquals(List.of("cell-alive", "cell-boundary", "cf-alive", "cf-boundary"),
        scan(new Scan(get)).stream().map(c -> Bytes.toString(CellUtil.cloneQualifier(c)))
          .collect(Collectors.toList()));
      assertEquals(2, region.get(new Get(ROW).setEvaluationTimestamp(TARGET + 1)).size());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testResetEvaluationTimestamp(boolean newVersionBehavior) throws IOException {
    createRegion(newVersionBehavior, 10);
    put(ROW, BASE);
    put(ROW, BASE + 10000);
    region.flush(true);
    edge.setValue(BASE + 15000);

    Get get = new Get(ROW).readAllVersions().setEvaluationTimestamp(TARGET);
    Scan scan = new Scan(get);
    assertVersions(get, BASE);
    assertArrayEquals(new long[] { BASE },
      scan(scan).stream().mapToLong(Cell::getTimestamp).toArray());

    get.setEvaluationTimestamp(HConstants.LATEST_TIMESTAMP);
    scan.setEvaluationTimestamp(HConstants.LATEST_TIMESTAMP);
    assertVersions(get, BASE + 10000);
    assertArrayEquals(new long[] { BASE + 10000 },
      scan(scan).stream().mapToLong(Cell::getTimestamp).toArray());
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testFuturePutsAndTimeRanges(boolean newVersionBehavior) throws IOException {
    createRegion(newVersionBehavior, HConstants.FOREVER);
    byte[] secondRow = Bytes.toBytes("s");
    byte[] futureRow = Bytes.toBytes("t");
    for (byte[] row : new byte[][] { ROW, secondRow }) {
      for (long timestamp = TARGET - 1; timestamp <= TARGET + 3; timestamp++) {
        put(row, timestamp);
      }
    }
    put(futureRow, TARGET + 1);
    for (boolean flushed : new boolean[] { false, true }) {
      if (flushed) {
        region.flush(true);
      }
      assertVersions(new Get(ROW), TARGET + 3);
      assertVersions(new Get(ROW).setEvaluationTimestamp(TARGET), TARGET);
      assertVersions(new Get(ROW).setEvaluationTimestamp(TARGET).readVersions(2), TARGET,
        TARGET - 1);
      assertVersions(new Get(ROW).setEvaluationTimestamp(TARGET).setTimeRange(0, TARGET),
        TARGET - 1);
      assertVersions(new Get(ROW).setEvaluationTimestamp(TARGET).setTimestamp(TARGET), TARGET);
      assertVersions(new Get(ROW).setEvaluationTimestamp(TARGET).setTimeRange(TARGET, TARGET + 1)
        .setColumnFamilyTimeRange(FAMILY, 0, TARGET), TARGET - 1);
      assertVersions(new Get(futureRow).setEvaluationTimestamp(TARGET));
      List<ExtendedCell> reversed =
        scan(new Scan().setEvaluationTimestamp(TARGET).setReversed(true));
      assertEquals(2, reversed.size());
      assertArrayEquals(secondRow, CellUtil.cloneRow(reversed.get(0)));
      assertArrayEquals(ROW, CellUtil.cloneRow(reversed.get(1)));
      assertTrue(reversed.stream().allMatch(c -> c.getTimestamp() == TARGET));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testFutureAndEffectiveDeletes(boolean newVersionBehavior) throws IOException {
    createRegion(newVersionBehavior, HConstants.FOREVER);
    byte[] column = Bytes.toBytes("column");
    byte[] family = Bytes.toBytes("family");
    byte[] boundary = Bytes.toBytes("boundary");
    byte[] version = Bytes.toBytes("version");
    byte[] familyVersion = Bytes.toBytes("family-version");
    for (byte[] row : new byte[][] { column, family, boundary, version, familyVersion }) {
      put(row, TARGET - 1);
      put(row, TARGET);
    }
    // Keep puts in separate files so flushing the deletes cannot discard them.
    region.flush(true);
    for (int i = 1; i <= 12; i++) {
      region.delete(new Delete(column).addColumns(FAMILY, QUALIFIER, TARGET + i));
    }
    region.delete(new Delete(family).addFamily(FAMILY, TARGET + 1));
    region.delete(new Delete(boundary).addColumns(FAMILY, QUALIFIER, TARGET));
    region.delete(new Delete(version).addColumn(FAMILY, QUALIFIER, TARGET));
    region.delete(new Delete(familyVersion).addFamilyVersion(FAMILY, TARGET));
    for (boolean flushed : new boolean[] { false, true }) {
      if (flushed) {
        region.flush(true);
      }
      for (byte[] row : new byte[][] { column, family }) {
        assertVersions(new Get(row).setEvaluationTimestamp(TARGET), TARGET);
        assertVersions(new Get(row).setTimeRange(0, TARGET + 1));
      }
      assertVersions(new Get(boundary).setEvaluationTimestamp(TARGET));
      assertVersions(new Get(boundary).setEvaluationTimestamp(TARGET - 1), TARGET - 1);
      assertVersions(new Get(version).setEvaluationTimestamp(TARGET), TARGET - 1);
      assertVersions(new Get(familyVersion).setEvaluationTimestamp(TARGET), TARGET - 1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testRawScanStillReturnsExpiredAndDeletedCells(boolean newVersionBehavior)
    throws IOException {
    createRegion(newVersionBehavior, 10);
    region.put(new Put(ROW).addColumn(FAMILY, QUALIFIER, BASE, ROW).setTTL(1000));
    region.flush(true);
    region.delete(new Delete(ROW).addColumns(FAMILY, QUALIFIER, TARGET));
    put(ROW, TARGET + 1);
    region.flush(true);
    edge.setValue(BASE + 30000);
    Scan scan = new Scan().setRaw(true).readAllVersions().setEvaluationTimestamp(TARGET);
    List<ExtendedCell> cells = scan(scan);
    assertEquals(2, cells.size());
    assertTrue(CellUtil.isDelete(cells.get(0)));
    assertEquals(TARGET, cells.get(0).getTimestamp());
    assertEquals(BASE, cells.get(1).getTimestamp());
    assertTrue(region.get(new Get(ROW).setEvaluationTimestamp(TARGET)).isEmpty());
    assertEquals(3, scan(new Scan().setRaw(true).readAllVersions()).size());
    assertEquals(3, scan(scan.setEvaluationTimestamp(HConstants.LATEST_TIMESTAMP)).size());
  }

  @Test
  public void testHistoricalFilesAreIncluded() throws IOException {
    util.getConfiguration().setBoolean(StoreFileWriter.ENABLE_HISTORICAL_COMPACTION_FILES, true);
    createRegion(false, HConstants.FOREVER, KeepDeletedCells.TRUE);
    put(ROW, TARGET);
    region.flush(true);
    region.delete(new Delete(ROW).addColumns(FAMILY, QUALIFIER, TARGET + 1));
    region.flush(true);
    region.compact(true);
    assertTrue(region.getStore(FAMILY).getStorefiles().stream().anyMatch(HStoreFile::isHistorical));
    assertVersions(new Get(ROW));
    Get get = new Get(ROW).setEvaluationTimestamp(TARGET);
    assertVersions(get, TARGET);
    assertVersions(get.setEvaluationTimestamp(HConstants.LATEST_TIMESTAMP));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testCompactionIgnoresEvaluationTimestamp(boolean newVersionBehavior)
    throws IOException {
    createRegion(newVersionBehavior, 10);
    Scan scan = new Scan().setEvaluationTimestamp(BASE - 15000);
    List<ExtendedCell> cells = new ArrayList<>();
    try (StoreScanner scanner = new StoreScanner(scan, region.getStore(FAMILY).getScanInfo(), null,
      KeyValueScanFixture
        .scanFixture(new KeyValue[] { new KeyValue(ROW, FAMILY, QUALIFIER, BASE + 1, ROW),
          new KeyValue(ROW, FAMILY, QUALIFIER, BASE - 20000, ROW) }),
      ScanType.COMPACT_DROP_DELETES)) {
      scanner.next(cells);
    }
    assertEquals(1, cells.size());
    assertEquals(BASE + 1, cells.get(0).getTimestamp());
  }
}
