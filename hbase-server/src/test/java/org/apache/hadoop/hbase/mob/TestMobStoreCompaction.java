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
package org.apache.hadoop.hbase.mob;

import static org.apache.hadoop.hbase.HBaseTestingUtil.START_KEY;
import static org.apache.hadoop.hbase.HBaseTestingUtil.fam1;
import static org.apache.hadoop.hbase.regionserver.HStoreFile.BULKLOAD_TIME_KEY;
import static org.apache.hadoop.hbase.regionserver.HStoreFile.MOB_CELLS_COUNT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.HRegionFileSystem;
import org.apache.hadoop.hbase.regionserver.HStore;
import org.apache.hadoop.hbase.regionserver.HStoreFile;
import org.apache.hadoop.hbase.regionserver.InternalScanner;
import org.apache.hadoop.hbase.regionserver.RegionAsTable;
import org.apache.hadoop.hbase.regionserver.StoreContext;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionContext;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionLifeCycleTracker;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTracker;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTrackerFactory;
import org.apache.hadoop.hbase.regionserver.throttle.NoLimitThroughputController;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.provider.Arguments;

/**
 * Test mob store compaction
 */
@Tag(MediumTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: useFileBasedSFT={0}")
public class TestMobStoreCompaction {

  private final static HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private Configuration conf = null;
  private String testMethodName;

  private HRegion region = null;
  private TableDescriptor tableDescriptor = null;
  private ColumnFamilyDescriptor familyDescriptor = null;
  private long mobCellThreshold = 1000;

  private FileSystem fs;

  private static final byte[] COLUMN_FAMILY = fam1;
  private final byte[] STARTROW = Bytes.toBytes(START_KEY);
  private int compactionThreshold;

  private Boolean useFileBasedSFT;

  public TestMobStoreCompaction(Boolean useFileBasedSFT) {
    this.useFileBasedSFT = useFileBasedSFT;
  }

  public static Stream<Arguments> parameters() {
    return Stream.of(false, true).map(Arguments::of);
  }

  @BeforeEach
  public void setUp(TestInfo testInfo) {
    testMethodName = testInfo.getTestMethod().get().getName()
      + testInfo.getDisplayName().replaceAll("[:= ]", "_").replaceAll("_+", "_").trim();
  }

  private void init(Configuration conf, long mobThreshold) throws Exception {
    if (useFileBasedSFT) {
      conf.set(StoreFileTrackerFactory.TRACKER_IMPL,
        "org.apache.hadoop.hbase.regionserver.storefiletracker.FileBasedStoreFileTracker");
    }

    this.conf = conf;
    this.mobCellThreshold = mobThreshold;

    compactionThreshold = conf.getInt("hbase.hstore.compactionThreshold", 3);
    familyDescriptor = ColumnFamilyDescriptorBuilder.newBuilder(COLUMN_FAMILY).setMobEnabled(true)
      .setMobThreshold(mobThreshold).setMaxVersions(1).build();
    tableDescriptor =
      UTIL.createModifyableTableDescriptor(TestMobUtils.getTableName(testMethodName))
        .modifyColumnFamily(familyDescriptor).build();

    RegionInfo regionInfo = RegionInfoBuilder.newBuilder(tableDescriptor.getTableName()).build();
    region = HBaseTestingUtil.createRegionAndWAL(regionInfo, UTIL.getDataTestDir(), conf,
      tableDescriptor, new MobFileCache(conf));
    fs = FileSystem.get(conf);
  }

  @AfterEach
  public void tearDown() throws Exception {
    region.close();
    fs.delete(UTIL.getDataTestDir(), true);
  }

  /**
   * During compaction, cells smaller than the threshold won't be affected.
   */
  @TestTemplate
  public void testSmallerValue() throws Exception {
    init(UTIL.getConfiguration(), 500);
    byte[] dummyData = makeDummyData(300); // smaller than mob threshold
    Table loader = new RegionAsTable(region);
    // one hfile per row
    for (int i = 0; i < compactionThreshold; i++) {
      Put p = createPut(i, dummyData);
      loader.put(p);
      region.flush(true);
    }
    assertEquals(compactionThreshold, countStoreFiles(), "Before compaction: store files");
    assertEquals(0, countMobFiles(), "Before compaction: mob file count");
    assertEquals(compactionThreshold, UTIL.countRows(region), "Before compaction: rows");
    assertEquals(0, countMobRows(), "Before compaction: mob rows");

    region.compactStores();

    assertEquals(1, countStoreFiles(), "After compaction: store files");
    assertEquals(0, countMobFiles(), "After compaction: mob file count");
    assertEquals(0, countReferencedMobFiles(), "After compaction: referenced mob file count");
    assertEquals(compactionThreshold, UTIL.countRows(region), "After compaction: rows");
    assertEquals(0, countMobRows(), "After compaction: mob rows");
  }

  /**
   * During compaction, the mob threshold size is changed.
   */
  @TestTemplate
  public void testLargerValue() throws Exception {
    init(UTIL.getConfiguration(), 200);
    byte[] dummyData = makeDummyData(300); // larger than mob threshold
    Table loader = new RegionAsTable(region);
    for (int i = 0; i < compactionThreshold; i++) {
      Put p = createPut(i, dummyData);
      loader.put(p);
      region.flush(true);
    }
    assertEquals(compactionThreshold, countStoreFiles(), "Before compaction: store files");
    assertEquals(compactionThreshold, countMobFiles(), "Before compaction: mob file count");
    assertEquals(compactionThreshold, UTIL.countRows(region), "Before compaction: rows");
    assertEquals(compactionThreshold, countMobRows(), "Before compaction: mob rows");
    assertEquals(compactionThreshold, countMobCellsInMetadata(),
      "Before compaction: number of mob cells");
    // Change the threshold larger than the data size
    setMobThreshold(region, COLUMN_FAMILY, 500);
    region.initialize();

    List<HStore> stores = region.getStores();
    for (HStore store : stores) {
      // Force major compaction
      store.triggerMajorCompaction();
      Optional<CompactionContext> context = store.requestCompaction(HStore.PRIORITY_USER,
        CompactionLifeCycleTracker.DUMMY, User.getCurrent());
      if (!context.isPresent()) {
        continue;
      }
      region.compact(context.get(), store, NoLimitThroughputController.INSTANCE, User.getCurrent());
    }

    assertEquals(1, countStoreFiles(), "After compaction: store files");
    assertEquals(compactionThreshold, countMobFiles(), "After compaction: mob file count");
    assertEquals(0, countReferencedMobFiles(), "After compaction: referenced mob file count");
    assertEquals(compactionThreshold, UTIL.countRows(region), "After compaction: rows");
    assertEquals(0, countMobRows(), "After compaction: mob rows");
  }

  private static HRegion setMobThreshold(HRegion region, byte[] cfName, long modThreshold) {
    ColumnFamilyDescriptor cfd =
      ColumnFamilyDescriptorBuilder.newBuilder(region.getTableDescriptor().getColumnFamily(cfName))
        .setMobThreshold(modThreshold).build();
    TableDescriptor td = TableDescriptorBuilder.newBuilder(region.getTableDescriptor())
      .removeColumnFamily(cfName).setColumnFamily(cfd).build();
    region.setTableDescriptor(td);
    return region;
  }

  /**
   * This test will first generate store files, then bulk load them and trigger the compaction. When
   * compaction, the cell value will be larger than the threshold.
   */
  @TestTemplate
  public void testMobCompactionWithBulkload() throws Exception {
    // The following will produce store files of 600.
    init(UTIL.getConfiguration(), 300);
    byte[] dummyData = makeDummyData(600);

    Path hbaseRootDir = CommonFSUtils.getRootDir(conf);
    Path basedir = new Path(hbaseRootDir, tableDescriptor.getTableName().getNameAsString());
    List<Pair<byte[], String>> hfiles = new ArrayList<>(1);
    for (int i = 0; i < compactionThreshold; i++) {
      Path hpath = new Path(basedir, UUID.randomUUID().toString().replace("-", ""));
      hfiles.add(Pair.newPair(COLUMN_FAMILY, hpath.toString()));
      createHFile(hpath, i, dummyData);
    }

    // The following will bulk load the above generated store files and compact, with 600(fileSize)
    // > 300(threshold)
    Map<byte[], List<Path>> map = region.bulkLoadHFiles(hfiles, true, null);
    assertTrue(!map.isEmpty(), "Bulkload result:");
    assertEquals(compactionThreshold, countStoreFiles(), "Before compaction: store files");
    assertEquals(0, countMobFiles(), "Before compaction: mob file count");
    assertEquals(compactionThreshold, UTIL.countRows(region), "Before compaction: rows");
    assertEquals(0, countMobRows(), "Before compaction: mob rows");
    assertEquals(0, countReferencedMobFiles(), "Before compaction: referenced mob file count");

    region.compactStores();

    assertEquals(1, countStoreFiles(), "After compaction: store files");
    assertEquals(1, countMobFiles(), "After compaction: mob file count:");
    assertEquals(compactionThreshold, UTIL.countRows(region), "After compaction: rows");
    assertEquals(compactionThreshold, countMobRows(), "After compaction: mob rows");
    assertEquals(1, countReferencedMobFiles(), "After compaction: referenced mob file count");
    assertEquals(compactionThreshold, countMobCellsInMetadata(),
      "After compaction: number of mob cells");
  }

  @TestTemplate
  public void testSmallValuesWithMissingTimeRange() throws Exception {
    init(new Configuration(UTIL.getConfiguration()), 300);
    byte[] value = makeDummyData(200);
    Path basedir =
      new Path(CommonFSUtils.getRootDir(conf), tableDescriptor.getTableName().getNameAsString());
    List<Pair<byte[], String>> hfiles = new ArrayList<>();
    for (int i = 0; i < compactionThreshold; i++) {
      Path path = new Path(basedir, UUID.randomUUID().toString().replace("-", ""));
      hfiles.add(Pair.newPair(COLUMN_FAMILY, path.toString()));
      createHFile(path, i, value, i != 0);
    }

    region.bulkLoadHFiles(hfiles, true, null);
    region.compactStores();
    assertEquals(1, countStoreFiles());
    assertEquals(0, countMobFiles());
    assertEquals(0, countReferencedMobFiles());
    assertEquals(compactionThreshold, UTIL.countRows(region));
  }

  @TestTemplate
  public void testMobCompactionWithMissingTimeRange() throws Exception {
    verifyMobCompactionWithMissingTimeRange(false);
  }

  @TestTemplate
  public void testMobCompactionWithLatestKnownTimeRange() throws Exception {
    verifyMobCompactionWithMissingTimeRange(true);
  }

  private void verifyMobCompactionWithMissingTimeRange(boolean latestTimeRangePresent)
    throws Exception {
    init(new Configuration(UTIL.getConfiguration()), 300);
    byte[] dummyData = makeDummyData(600);
    long now = EnvironmentEdgeManager.currentTime();
    long futureTimestamp = now + 2 * 24 * 60 * 60 * 1000L;
    int rowsPerFile = 129;
    Path basedir =
      new Path(CommonFSUtils.getRootDir(conf), tableDescriptor.getTableName().getNameAsString());
    List<Pair<byte[], String>> hfiles = new ArrayList<>();
    for (int i = 0; i < compactionThreshold; i++) {
      Path path = new Path(basedir, UUID.randomUUID().toString().replace("-", ""));
      hfiles.add(Pair.newPair(COLUMN_FAMILY, path.toString()));
      createHFile(path, i, dummyData, i != (latestTimeRangePresent ? 0 : 1),
        i == 1 ? futureTimestamp : now, rowsPerFile);
    }

    region.bulkLoadHFiles(hfiles, true, null);
    assertEquals(compactionThreshold, countStoreFiles());
    region.compactStores();
    assertEquals(1, countStoreFiles());
    assertEquals(1, countMobFiles());
    assertEquals(1, countReferencedMobFiles());
    assertEquals(compactionThreshold * rowsPerFile, UTIL.countRows(region));
    byte[] row = Bytes.add(STARTROW, Bytes.toBytes(1));
    Scan scan = new Scan().withStartRow(row).withStopRow(row, true);
    scan.setAttribute(MobConstants.MOB_SCAN_RAW, Bytes.toBytes(true));
    List<ExtendedCell> cells = new ArrayList<>();
    try (InternalScanner scanner = region.getScanner(scan)) {
      scanner.next(cells);
    }
    assertEquals(1, cells.size());
    String mobFileName = MobUtils.getMobFileName(cells.get(0));
    assertEquals(MobUtils.formatDate(new Date(futureTimestamp)),
      MobFileName.getDateFromName(mobFileName));
    ColumnFamilyDescriptor ttlFamily = ColumnFamilyDescriptorBuilder.newBuilder(familyDescriptor)
      .setTimeToLive(24 * 60 * 60).build();
    MobUtils.cleanExpiredMobFiles(fs, conf, tableDescriptor, ttlFamily,
      futureTimestamp + 12 * 60 * 60 * 1000L);
    Path mobFile = new Path(MobUtils.getMobFamilyPath(conf, tableDescriptor.getTableName(),
      familyDescriptor.getNameAsString()), mobFileName);
    assertTrue(fs.exists(mobFile));
    assertArrayEquals(dummyData,
      region.get(new Get(row)).getValue(COLUMN_FAMILY, Bytes.toBytes("colX")));
  }

  @TestTemplate
  public void testMajorCompactionAfterDelete() throws Exception {
    init(UTIL.getConfiguration(), 100);
    byte[] dummyData = makeDummyData(200); // larger than mob threshold
    Table loader = new RegionAsTable(region);
    // create hfiles and mob hfiles but don't trigger compaction
    int numHfiles = compactionThreshold - 1;
    byte[] deleteRow = Bytes.add(STARTROW, Bytes.toBytes(0));
    for (int i = 0; i < numHfiles; i++) {
      Put p = createPut(i, dummyData);
      loader.put(p);
      region.flush(true);
    }
    assertEquals(numHfiles, countStoreFiles(), "Before compaction: store files");
    assertEquals(numHfiles, countMobFiles(), "Before compaction: mob file count");
    assertEquals(numHfiles, UTIL.countRows(region), "Before compaction: rows");
    assertEquals(numHfiles, countMobRows(), "Before compaction: mob rows");
    assertEquals(numHfiles, countMobCellsInMetadata(), "Before compaction: number of mob cells");
    // now let's delete some cells that contain mobs
    Delete delete = new Delete(deleteRow);
    delete.addFamily(COLUMN_FAMILY);
    region.delete(delete);
    region.flush(true);

    assertEquals(numHfiles + 1, countStoreFiles(), "Before compaction: store files");
    assertEquals(numHfiles, countMobFiles(), "Before compaction: mob files");
    // region.compactStores();
    region.compact(true);
    assertEquals(1, countStoreFiles(), "After compaction: store files");
  }

  @TestTemplate
  public void testCompactionUsesLatestTimestampForMobFile() throws Exception {
    init(new Configuration(UTIL.getConfiguration()), 100);
    long newestTimestamp = EnvironmentEdgeManager.currentTime();
    long olderTimestamp = newestTimestamp - 2 * 24 * 60 * 60 * 1000L;
    byte[] value = makeDummyData(200);
    byte[] newestRow = Bytes.add(STARTROW, Bytes.toBytes(0));
    byte[] qualifier = Bytes.toBytes("colX");

    region.put(new Put(newestRow).addColumn(COLUMN_FAMILY, qualifier, newestTimestamp, value));
    region.flush(true);
    region.put(new Put(Bytes.add(STARTROW, Bytes.toBytes(1))).addColumn(COLUMN_FAMILY, qualifier,
      olderTimestamp, value));
    region.flush(true);

    HStore store = region.getStore(COLUMN_FAMILY);
    store.triggerMajorCompaction();
    Optional<CompactionContext> context = store.requestCompaction(HStore.PRIORITY_USER,
      CompactionLifeCycleTracker.DUMMY, User.getCurrent());
    assertTrue(context.isPresent());
    assertTrue(region.compact(context.get(), store, NoLimitThroughputController.INSTANCE,
      User.getCurrent()));
    assertEquals(1, countStoreFiles());

    Scan scan = new Scan().withStartRow(newestRow).withStopRow(newestRow, true);
    scan.setAttribute(MobConstants.MOB_SCAN_RAW, Bytes.toBytes(true));
    List<ExtendedCell> cells = new ArrayList<>();
    try (InternalScanner scanner = region.getScanner(scan)) {
      scanner.next(cells);
    }
    assertEquals(1, cells.size());
    String mobFileName = MobUtils.getMobFileName(cells.get(0));
    assertEquals(MobUtils.formatDate(new Date(newestTimestamp)),
      MobFileName.getDateFromName(mobFileName));

    ColumnFamilyDescriptor ttlFamily = ColumnFamilyDescriptorBuilder.newBuilder(familyDescriptor)
      .setTimeToLive(24 * 60 * 60).build();
    MobUtils.cleanExpiredMobFiles(fs, conf, tableDescriptor, ttlFamily,
      newestTimestamp + 12 * 60 * 60 * 1000L);
    Path mobFile = new Path(MobUtils.getMobFamilyPath(conf, tableDescriptor.getTableName(),
      familyDescriptor.getNameAsString()), mobFileName);
    assertTrue(fs.exists(mobFile));
    assertArrayEquals(value, region.get(new Get(newestRow)).getValue(COLUMN_FAMILY, qualifier));
  }

  private int countStoreFiles() throws IOException {
    HStore store = region.getStore(COLUMN_FAMILY);
    return store.getStorefilesCount();
  }

  private int countMobFiles() throws IOException {
    Path mobDirPath = MobUtils.getMobFamilyPath(conf, tableDescriptor.getTableName(),
      familyDescriptor.getNameAsString());
    if (fs.exists(mobDirPath)) {
      FileStatus[] files = UTIL.getTestFileSystem().listStatus(mobDirPath);
      return files.length;
    }
    return 0;
  }

  private long countMobCellsInMetadata() throws IOException {
    long mobCellsCount = 0;
    Path mobDirPath = MobUtils.getMobFamilyPath(conf, tableDescriptor.getTableName(),
      familyDescriptor.getNameAsString());
    Configuration copyOfConf = new Configuration(conf);
    copyOfConf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0f);
    CacheConfig cacheConfig = new CacheConfig(copyOfConf);
    if (fs.exists(mobDirPath)) {
      // TODO: use sft.load() api here
      HRegionFileSystem regionFs = HRegionFileSystem.create(copyOfConf, fs,
        MobUtils.getMobTableDir(copyOfConf, tableDescriptor.getTableName()),
        region.getRegionInfo());
      StoreFileTracker sft = StoreFileTrackerFactory.create(copyOfConf, false,
        StoreContext.getBuilder().withColumnFamilyDescriptor(familyDescriptor)
          .withFamilyStoreDirectoryPath(mobDirPath).withCacheConfig(cacheConfig)
          .withRegionFileSystem(regionFs).build());
      FileStatus[] files = UTIL.getTestFileSystem().listStatus(mobDirPath);
      for (FileStatus file : files) {
        HStoreFile sf =
          new HStoreFile(fs, file.getPath(), conf, cacheConfig, BloomType.NONE, true, sft);
        sf.initReader();
        Map<byte[], byte[]> fileInfo = sf.getReader().loadFileInfo();
        byte[] count = fileInfo.get(MOB_CELLS_COUNT);
        assertTrue(count != null);
        mobCellsCount += Bytes.toLong(count);
      }
    }
    return mobCellsCount;
  }

  private Put createPut(int rowIdx, byte[] dummyData) throws IOException {
    Put p = new Put(Bytes.add(STARTROW, Bytes.toBytes(rowIdx)));
    p.setDurability(Durability.SKIP_WAL);
    p.addColumn(COLUMN_FAMILY, Bytes.toBytes("colX"), dummyData);
    return p;
  }

  /**
   * Create an HFile with the given number of bytes
   */
  private void createHFile(Path path, int rowIdx, byte[] dummyData) throws IOException {
    createHFile(path, rowIdx, dummyData, true);
  }

  private void createHFile(Path path, int rowIdx, byte[] dummyData, boolean includeTimeRange)
    throws IOException {
    createHFile(path, rowIdx, dummyData, includeTimeRange, EnvironmentEdgeManager.currentTime());
  }

  private void createHFile(Path path, int rowIdx, byte[] dummyData, boolean includeTimeRange,
    long timestamp) throws IOException {
    createHFile(path, rowIdx, dummyData, includeTimeRange, timestamp, 1);
  }

  private void createHFile(Path path, int rowIdx, byte[] dummyData, boolean includeTimeRange,
    long timestamp, int rows) throws IOException {
    HFileContext meta = new HFileContextBuilder().build();
    HFile.Writer writer = HFile.getWriterFactory(conf, new CacheConfig(conf)).withPath(fs, path)
      .withFileContext(meta).create();
    try {
      for (int i = 0; i < rows; i++) {
        KeyValue kv =
          new KeyValue(Bytes.add(STARTROW, Bytes.toBytes(rowIdx + i * compactionThreshold)),
            COLUMN_FAMILY, Bytes.toBytes("colX"), timestamp, dummyData);
        writer.append(kv);
      }
    } finally {
      writer.appendFileInfo(BULKLOAD_TIME_KEY, Bytes.toBytes(EnvironmentEdgeManager.currentTime()));
      if (includeTimeRange) {
        writer.appendTrackedTimestampsToMetadata();
      }
      writer.close();
    }
  }

  private int countMobRows() throws IOException {
    Scan scan = new Scan();
    // Do not retrieve the mob data when scanning
    scan.setAttribute(MobConstants.MOB_SCAN_RAW, Bytes.toBytes(Boolean.TRUE));
    InternalScanner scanner = region.getScanner(scan);

    int scannedCount = 0;
    List<ExtendedCell> results = new ArrayList<>();
    boolean hasMore = true;
    while (hasMore) {
      hasMore = scanner.next(results);
      for (ExtendedCell c : results) {
        if (MobUtils.isMobReferenceCell(c)) {
          scannedCount++;
        }
      }
      results.clear();
    }
    scanner.close();

    return scannedCount;
  }

  private byte[] makeDummyData(int size) {
    byte[] dummyData = new byte[size];
    Bytes.random(dummyData);
    return dummyData;
  }

  private int countReferencedMobFiles() throws IOException {
    Scan scan = new Scan();
    // Do not retrieve the mob data when scanning
    scan.setAttribute(MobConstants.MOB_SCAN_RAW, Bytes.toBytes(Boolean.TRUE));
    InternalScanner scanner = region.getScanner(scan);

    List<ExtendedCell> kvs = new ArrayList<>();
    boolean hasMore = true;
    String fileName;
    Set<String> files = new HashSet<>();
    do {
      kvs.clear();
      hasMore = scanner.next(kvs);
      for (Cell kv : kvs) {
        if (!MobUtils.isMobReferenceCell((ExtendedCell) kv)) {
          continue;
        }
        if (!MobUtils.hasValidMobRefCellValue(kv)) {
          continue;
        }
        int size = MobUtils.getMobValueLength(kv);
        if (size <= mobCellThreshold) {
          continue;
        }
        fileName = MobUtils.getMobFileName(kv);
        if (fileName.isEmpty()) {
          continue;
        }
        files.add(fileName);
        Path familyPath = MobUtils.getMobFamilyPath(conf, tableDescriptor.getTableName(),
          familyDescriptor.getNameAsString());
        assertTrue(fs.exists(new Path(familyPath, fileName)));
      }
    } while (hasMore);

    scanner.close();

    return files.size();
  }

}
