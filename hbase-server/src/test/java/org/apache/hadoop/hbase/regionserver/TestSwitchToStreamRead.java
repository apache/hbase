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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterBase;
import org.apache.hadoop.hbase.io.hfile.ReaderContext.ReaderType;
import org.apache.hadoop.hbase.regionserver.ScannerContext.LimitScope;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestSwitchToStreamRead {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  private static TableName TABLE_NAME = TableName.valueOf("stream");

  private static byte[] FAMILY = Bytes.toBytes("cf");

  private static byte[] QUAL = Bytes.toBytes("cq");

  private static String VALUE_PREFIX;

  private static HRegion REGION;

  @BeforeEach
  public void setUp() throws IOException {
    UTIL.getConfiguration().setLong(StoreScanner.STORESCANNER_PREAD_MAX_BYTES, 2048);
    StringBuilder sb = new StringBuilder(256);
    for (int i = 0; i < 255; i++) {
      sb.append((char) ThreadLocalRandom.current().nextInt('A', 'z' + 1));
    }
    VALUE_PREFIX = sb.append("-").toString();
    REGION = UTIL.createLocalHRegion(
      TableDescriptorBuilder.newBuilder(TABLE_NAME)
        .setColumnFamily(
          ColumnFamilyDescriptorBuilder.newBuilder(FAMILY).setBlocksize(1024).build())
        .build(),
      null, null);
    for (int i = 0; i < 900; i++) {
      REGION
        .put(new Put(Bytes.toBytes(i)).addColumn(FAMILY, QUAL, Bytes.toBytes(VALUE_PREFIX + i)));
    }
    REGION.flush(true);
    for (int i = 900; i < 1000; i++) {
      REGION
        .put(new Put(Bytes.toBytes(i)).addColumn(FAMILY, QUAL, Bytes.toBytes(VALUE_PREFIX + i)));
    }
  }

  @AfterEach
  public void tearDown() throws IOException {
    REGION.close(true);
    UTIL.cleanupTestDir();
  }

  @Test
  public void test() throws IOException {
    try (RegionScannerImpl scanner = REGION.getScanner(new Scan())) {
      StoreScanner storeScanner = (StoreScanner) scanner.storeHeap.getCurrentForTesting();
      for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
        if (kvs instanceof StoreFileScanner) {
          StoreFileScanner sfScanner = (StoreFileScanner) kvs;
          // starting from pread so we use shared reader here.
          assertTrue(sfScanner.getReader().getReaderContext().getReaderType() == ReaderType.PREAD);
        }
      }
      List<Cell> cells = new ArrayList<>();
      for (int i = 0; i < 500; i++) {
        assertTrue(scanner.next(cells));
        Result result = Result.create(cells);
        assertEquals(VALUE_PREFIX + i, Bytes.toString(result.getValue(FAMILY, QUAL)));
        cells.clear();
        scanner.shipped();
      }
      for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
        if (kvs instanceof StoreFileScanner) {
          StoreFileScanner sfScanner = (StoreFileScanner) kvs;
          // we should have convert to use stream read now.
          assertFalse(sfScanner.getReader().getReaderContext().getReaderType() == ReaderType.PREAD);
        }
      }
      for (int i = 500; i < 1000; i++) {
        assertEquals(i != 999, scanner.next(cells));
        Result result = Result.create(cells);
        assertEquals(VALUE_PREFIX + i, Bytes.toString(result.getValue(FAMILY, QUAL)));
        cells.clear();
        scanner.shipped();
      }
    }
    // make sure all scanners are closed.
    for (HStoreFile sf : REGION.getStore(FAMILY).getStorefiles()) {
      assertFalse(sf.isReferencedInReads());
    }
  }

  public static final class MatchLastRowKeyFilter extends FilterBase {

    @Override
    public boolean filterRowKey(Cell cell) throws IOException {
      return Bytes.toInt(cell.getRowArray(), cell.getRowOffset()) != 999;
    }
  }

  private void testFilter(Filter filter) throws IOException {
    try (RegionScannerImpl scanner = REGION.getScanner(new Scan().setFilter(filter))) {
      StoreScanner storeScanner = (StoreScanner) scanner.storeHeap.getCurrentForTesting();
      for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
        if (kvs instanceof StoreFileScanner) {
          StoreFileScanner sfScanner = (StoreFileScanner) kvs;
          // starting from pread so we use shared reader here.
          assertTrue(sfScanner.getReader().getReaderContext().getReaderType() == ReaderType.PREAD);
        }
      }
      List<Cell> cells = new ArrayList<>();
      // should return before finishing the scan as we want to switch from pread to stream
      assertTrue(scanner.next(cells,
        ScannerContext.newBuilder().setTimeLimit(LimitScope.BETWEEN_CELLS, -1).build()));
      assertTrue(cells.isEmpty());
      scanner.shipped();

      for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
        if (kvs instanceof StoreFileScanner) {
          StoreFileScanner sfScanner = (StoreFileScanner) kvs;
          // we should have convert to use stream read now.
          assertFalse(sfScanner.getReader().getReaderContext().getReaderType() == ReaderType.PREAD);
        }
      }
      assertFalse(scanner.next(cells,
        ScannerContext.newBuilder().setTimeLimit(LimitScope.BETWEEN_CELLS, -1).build()));
      Result result = Result.create(cells);
      assertEquals(VALUE_PREFIX + 999, Bytes.toString(result.getValue(FAMILY, QUAL)));
      cells.clear();
      scanner.shipped();
    }
    // make sure all scanners are closed.
    for (HStoreFile sf : REGION.getStore(FAMILY).getStorefiles()) {
      assertFalse(sf.isReferencedInReads());
    }
  }

  // We use a different logic to implement filterRowKey, where we will keep calling kvHeap.next
  // until the row key is changed. And there we can only use NoLimitScannerContext so we can not
  // make the upper layer return immediately. Simply do not use NoLimitScannerContext will lead to
  // an infinite loop. Need to dig more, the code are way too complicated...
  @Disabled
  @Test
  public void testFilterRowKey() throws IOException {
    testFilter(new MatchLastRowKeyFilter());
  }

  public static final class MatchLastRowCellNextColFilter extends FilterBase {

    @Override
    public ReturnCode filterCell(Cell c) throws IOException {
      if (Bytes.toInt(c.getRowArray(), c.getRowOffset()) == 999) {
        return ReturnCode.INCLUDE;
      } else {
        return ReturnCode.NEXT_COL;
      }
    }
  }

  @Test
  public void testFilterCellNextCol() throws IOException {
    testFilter(new MatchLastRowCellNextColFilter());
  }

  public static final class MatchLastRowCellNextRowFilter extends FilterBase {

    @Override
    public ReturnCode filterCell(Cell c) throws IOException {
      if (Bytes.toInt(c.getRowArray(), c.getRowOffset()) == 999) {
        return ReturnCode.INCLUDE;
      } else {
        return ReturnCode.NEXT_ROW;
      }
    }
  }

  @Test
  public void testFilterCellNextRow() throws IOException {
    testFilter(new MatchLastRowCellNextRowFilter());
  }

  public static final class MatchLastRowFilterRowFilter extends FilterBase {

    private boolean exclude;

    @Override
    public void filterRowCells(List<Cell> kvs) throws IOException {
      Cell c = kvs.get(0);
      exclude = Bytes.toInt(c.getRowArray(), c.getRowOffset()) != 999;
    }

    @Override
    public void reset() throws IOException {
      exclude = false;
    }

    @Override
    public boolean filterRow() throws IOException {
      return exclude;
    }

    @Override
    public boolean hasFilterRow() {
      return true;
    }
  }

  @Test
  public void testFilterRow() throws IOException {
    testFilter(new MatchLastRowFilterRowFilter());
  }

  public static final class MatchLastRowFilterRowCellsFilter extends FilterBase {

    @Override
    public void filterRowCells(List<Cell> kvs) throws IOException {
      kvs.removeIf(c -> Bytes.toInt(c.getRowArray(), c.getRowOffset()) != 999);
    }

    @Override
    public boolean hasFilterRow() {
      return true;
    }
  }

  @Test
  public void testFilterRowCells() throws IOException {
    Scan scan = new Scan().setFilter(new MatchLastRowFilterRowCellsFilter());
    List<Cell> cells = new ArrayList<>();
    try (RegionScannerImpl scanner = REGION.getScanner(scan)) {
      // should return before finishing the scan as we want to switch from pread to stream
      assertTrue(scanner.next(cells, ScannerContext.newBuilder()
        .setTimeLimit(LimitScope.BETWEEN_CELLS, Long.MAX_VALUE).build()));
      assertTrue(cells.isEmpty());
    }
    try (RegionScannerImpl scanner = REGION.getScanner(scan)) {
      // without a time limit, should not return an empty result for the filtered rows
      assertFalse(scanner.next(cells));
      assertEquals(VALUE_PREFIX + 999, Bytes.toString(Result.create(cells).getValue(FAMILY, QUAL)));
    }
  }

  /**
   * Verifies that when the store scanner switches from pread to stream read successfully, all store
   * files that were read (including those closed during the switch) are reported by
   * {@link StoreScanner#getFilesRead()} after close.
   */
  @Test
  public void testGetFilesReadOnTrySwitchToStreamRead() throws Exception {
    HStore store = REGION.getStore(FAMILY);
    FileSystem fs = REGION.getFilesystem();

    // Set a very small preadMaxBytes so that trySwitchToStreamRead is triggered during scan.
    long originalPreadMaxBytes =
      UTIL.getConfiguration().getLong(StoreScanner.STORESCANNER_PREAD_MAX_BYTES, 2048);
    try {
      UTIL.getConfiguration().setLong(StoreScanner.STORESCANNER_PREAD_MAX_BYTES, 10L);

      ScanInfo scanInfo =
        new ScanInfo(UTIL.getConfiguration(), FAMILY, 0, Integer.MAX_VALUE, Long.MAX_VALUE,
          org.apache.hadoop.hbase.KeepDeletedCells.FALSE, HConstants.DEFAULT_BLOCKSIZE, 0,
          org.apache.hadoop.hbase.CellComparator.getInstance(), false);
      Scan scan = new Scan().setReadType(Scan.ReadType.DEFAULT);
      long readPt =
        REGION.getReadPoint(org.apache.hadoop.hbase.client.IsolationLevel.READ_COMMITTED);

      StoreScanner storeScanner = new StoreScanner(store, scanInfo, scan, null, readPt);

      // Collect expected store file paths (qualified) for assertion after close.
      Set<Path> expectedFilePaths = new HashSet<>();
      for (HStoreFile sf : store.getStorefiles()) {
        expectedFilePaths.add(fs.makeQualified(sf.getPath()));
      }
      assertFalse(expectedFilePaths.isEmpty(), "Should have at least one store file");

      // Verify scanners start in PREAD mode before the switch.
      for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
        if (kvs instanceof StoreFileScanner) {
          StoreFileScanner sfScanner = (StoreFileScanner) kvs;
          assertSame(ReaderType.PREAD, sfScanner.getReader().getReaderContext().getReaderType(),
            "Scanner should start in PREAD mode");
        }
      }

      // Scan a few rows and call shipped() to trigger trySwitchToStreamRead.
      List<Cell> results = new ArrayList<>();
      ScannerContext scannerContext = ScannerContext.newBuilder().build();
      boolean switchVerified = false;
      while (storeScanner.next(results, scannerContext)) {
        results.clear();
        storeScanner.shipped();

        // Check mid-scan, whether the switch happened.
        if (!switchVerified) {
          boolean allSwitched = true;
          for (KeyValueScanner kvs : storeScanner.getAllScannersForTesting()) {
            if (kvs instanceof StoreFileScanner) {
              StoreFileScanner sfScanner = (StoreFileScanner) kvs;
              if (sfScanner.getReader().getReaderContext().getReaderType() == ReaderType.PREAD) {
                allSwitched = false;
                break;
              }
            }
          }
          if (allSwitched) {
            switchVerified = true;
          }
        }
      }
      assertTrue(switchVerified,
        "trySwitchToStreamRead should have been invoked and scanners switched to stream");

      // Not closing the scanners explicitly, because those must be closed during
      // trySwitchToStreamRead

      // After close: files that were read (including those closed during switch) must be tracked.
      Set<Path> filesRead = storeScanner.getFilesRead();
      assertEquals(expectedFilePaths.size(), filesRead.size(),
        "Should have exact file count after close");
      assertEquals(expectedFilePaths, filesRead, "Should contain all expected store file paths");
    } finally {
      UTIL.getConfiguration().setLong(StoreScanner.STORESCANNER_PREAD_MAX_BYTES,
        originalPreadMaxBytes);
    }
  }
}
