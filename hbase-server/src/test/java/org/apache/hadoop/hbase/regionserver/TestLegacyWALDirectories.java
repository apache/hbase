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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.monitoring.TaskMonitor;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.FSUtils;
import org.apache.hadoop.hbase.wal.WAL;
import org.apache.hadoop.hbase.wal.WALEdit;
import org.apache.hadoop.hbase.wal.WALEditInternalHelper;
import org.apache.hadoop.hbase.wal.WALFactory;
import org.apache.hadoop.hbase.wal.WALKeyImpl;
import org.apache.hadoop.hbase.wal.WALProvider;
import org.apache.hadoop.hbase.wal.WALSplitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestLegacyWALDirectories {
  private static final byte[] FAMILY = Bytes.toBytes("cf");
  private final HBaseTestingUtil util = new HBaseTestingUtil();
  private Configuration conf;
  private FileSystem fs;
  private HRegion region;
  private Path currentDir;
  private Path rootDir;
  private Path wrongDir;

  @BeforeEach
  public void setUp() throws IOException {
    conf = util.getConfiguration();
    CommonFSUtils.setRootDir(conf, util.getDataTestDir("root"));
    CommonFSUtils.setWALRootDir(conf, util.getDataTestDir("wal"));
    fs = FileSystem.getLocal(conf);
    RegionInfo info = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(info.getTable())
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(FAMILY)).build();
    region = HBaseTestingUtil.createRegionAndWAL(info, CommonFSUtils.getRootDir(conf), conf,
      descriptor, false);
    currentDir = CommonFSUtils.getWALRegionDir(conf, info.getTable(), info.getEncodedName());
    rootDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), info);
    wrongDir = CommonFSUtils.getWrongWALRegionDir(conf, info.getTable(), info.getEncodedName());
  }

  @AfterEach
  public void tearDown() throws IOException {
    HBaseTestingUtil.closeRegionAndWAL(region);
    util.cleanupTestDir();
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testRegionOpenCleanup(boolean skipLegacyDirs) throws IOException {
    if (skipLegacyDirs) {
      conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    }
    WALSplitUtil.writeRegionSequenceIdFile(fs, currentDir, 1000L);
    WALSplitUtil.writeRegionSequenceIdFile(fs, rootDir, 2000L);
    WALSplitUtil.writeRegionSequenceIdFile(fs, wrongDir, 3000L);

    long nextSeqId = region.initialize();

    assertEquals(skipLegacyDirs ? 1001L : 3001L, nextSeqId);
    assertEquals(skipLegacyDirs, fs.exists(wrongDir));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testRecoveredEditsReplay(boolean skipLegacyDirs) throws IOException {
    if (skipLegacyDirs) {
      conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    }
    region.initialize();
    WALFactory wals = new WALFactory(conf, "recovered-edits");
    try {
      Path currentEdits = writeRecoveredEdit(wals, currentDir, 1000L);
      Path rootEdits = writeRecoveredEdit(wals, rootDir, 2000L);
      Path wrongEdits = writeRecoveredEdit(wals, wrongDir, 3000L);

      Map<byte[], Long> maxSeqIdInStores = new TreeMap<>(Bytes.BYTES_COMPARATOR);
      maxSeqIdInStores.put(FAMILY, 0L);
      long seqId = region.replayRecoveredEditsIfAny(maxSeqIdInStores, null,
        TaskMonitor.get().createStatus("replay legacy WAL directories"));

      assertEquals(skipLegacyDirs ? 1000L : 3000L, seqId);
      region.getMVCC().advanceTo(seqId);
      assertFalse(region.get(new Get(Bytes.toBytes(1000L))).isEmpty());
      assertEquals(skipLegacyDirs, region.get(new Get(Bytes.toBytes(2000L))).isEmpty());
      assertEquals(skipLegacyDirs, region.get(new Get(Bytes.toBytes(3000L))).isEmpty());
      assertFalse(fs.exists(currentEdits));
      assertEquals(skipLegacyDirs, fs.exists(rootEdits));
      assertEquals(skipLegacyDirs, fs.exists(wrongEdits));
      assertTrue(fs.exists(rootDir));
    } finally {
      wals.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testSpecialRecoveredEditsReplay(boolean skipLegacyDirs) throws IOException {
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, !skipLegacyDirs);
    region.initialize();
    Path specialRegionDir = util.getDataTestDir("special");
    conf.set(HRegion.SPECIAL_RECOVERED_EDITS_DIR,
      WALSplitUtil.getRegionDirRecoveredEditsDir(specialRegionDir).toString());
    WALFactory wals = new WALFactory(conf, "special-recovered-edits");
    try {
      Path edits = writeRecoveredEdit(wals, specialRegionDir, 1000L);
      Map<byte[], Long> maxSeqIdInStores = new TreeMap<>(Bytes.BYTES_COMPARATOR);
      maxSeqIdInStores.put(FAMILY, 0L);
      long seqId = region.replayRecoveredEditsIfAny(maxSeqIdInStores, null,
        TaskMonitor.get().createStatus("replay special recovered edits directory"));

      assertEquals(1000L, seqId);
      region.getMVCC().advanceTo(seqId);
      assertFalse(region.get(new Get(Bytes.toBytes(1000L))).isEmpty());
      assertFalse(fs.exists(edits));
    } finally {
      wals.close();
    }
  }

  private Path writeRecoveredEdit(WALFactory wals, Path regionDir, long seqId) throws IOException {
    Path edits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(regionDir),
      String.format("%019d", seqId));
    fs.mkdirs(edits.getParent());
    WALEdit edit = new WALEdit();
    WALEditInternalHelper.addExtendedCell(edit,
      new KeyValue(Bytes.toBytes(seqId), FAMILY, Bytes.toBytes("q"), Bytes.toBytes("v")));
    try (WALProvider.Writer writer = wals.createRecoveredEditsWriter(fs, edits)) {
      writer.append(new WAL.Entry(new WALKeyImpl(region.getRegionInfo().getEncodedNameAsBytes(),
        region.getRegionInfo().getTable(), seqId, 1L, HConstants.DEFAULT_CLUSTER_ID), edit));
    }
    return edits;
  }
}
