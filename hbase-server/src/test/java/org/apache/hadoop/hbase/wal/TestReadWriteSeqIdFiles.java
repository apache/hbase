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
package org.apache.hadoop.hbase.wal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.util.NavigableSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;
import org.apache.hadoop.hbase.HBaseCommonTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.FSUtils;
import org.apache.hadoop.hbase.util.IOExceptionSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Tag(RegionServerTests.TAG)
@Tag(SmallTests.TAG)
public class TestReadWriteSeqIdFiles {

  private static final Logger LOG = LoggerFactory.getLogger(TestReadWriteSeqIdFiles.class);

  private static final HBaseCommonTestingUtil UTIL = new HBaseCommonTestingUtil();

  private static FileSystem walFS;

  private static Path REGION_DIR;

  @BeforeAll
  public static void setUp() throws IOException {
    walFS = FileSystem.getLocal(UTIL.getConfiguration());
    REGION_DIR = UTIL.getDataTestDir();
  }

  @AfterAll
  public static void tearDown() throws IOException {
    UTIL.cleanupTestDir();
  }

  @Test
  public void testGetMaxRegionSequenceIdChecksLegacyDirs() throws IOException {
    Configuration conf = new Configuration(UTIL.getConfiguration());
    CommonFSUtils.setRootDir(conf, UTIL.getDataTestDir("legacy-root"));
    CommonFSUtils.setWALRootDir(conf, UTIL.getDataTestDir("legacy-wal"));
    RegionInfo region = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    Path regionWALDir =
      CommonFSUtils.getWALRegionDir(conf, region.getTable(), region.getEncodedName());
    Path regionDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), region);
    Path wrongRegionWALDir =
      CommonFSUtils.getWrongWALRegionDir(conf, region.getTable(), region.getEncodedName());

    assertEquals(-1L, WALSplitUtil.getMaxRegionSequenceId(conf, region, () -> walFS, () -> walFS));
    WALSplitUtil.writeRegionSequenceIdFile(walFS, regionWALDir, 1000L);
    assertEquals(1000L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, () -> walFS, () -> walFS));
    WALSplitUtil.writeRegionSequenceIdFile(walFS, regionDir, 2000L);
    assertEquals(2000L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, () -> walFS, () -> walFS));
    WALSplitUtil.writeRegionSequenceIdFile(walFS, wrongRegionWALDir, 3000L);
    assertEquals(3000L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, () -> walFS, () -> walFS));
  }

  @Test
  public void testGetMaxRegionSequenceIdSkipsLegacyDirs() throws IOException {
    Configuration conf = new Configuration(UTIL.getConfiguration());
    CommonFSUtils.setRootDir(conf, UTIL.getDataTestDir("skip-legacy-root"));
    CommonFSUtils.setWALRootDir(conf, UTIL.getDataTestDir("skip-legacy-wal"));
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    RegionInfo region = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    Path regionWALDir =
      CommonFSUtils.getWALRegionDir(conf, region.getTable(), region.getEncodedName());
    Path regionDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), region);
    Path wrongRegionWALDir =
      CommonFSUtils.getWrongWALRegionDir(conf, region.getTable(), region.getEncodedName());
    WALSplitUtil.writeRegionSequenceIdFile(walFS, regionDir, 2000L);
    WALSplitUtil.writeRegionSequenceIdFile(walFS, wrongRegionWALDir, 3000L);

    FileSystem trackedWalFS = spy(walFS);
    IOExceptionSupplier<FileSystem> rootFsSupplier = () -> {
      throw new AssertionError("The root filesystem must not be requested");
    };
    assertEquals(-1L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, rootFsSupplier, () -> trackedWalFS));
    WALSplitUtil.writeRegionSequenceIdFile(walFS, regionWALDir, 1000L);
    assertEquals(1000L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, rootFsSupplier, () -> trackedWalFS));
    verify(trackedWalFS, never())
      .listStatus(eq(WALSplitUtil.getRegionDirRecoveredEditsDir(regionDir)), any(PathFilter.class));
    verify(trackedWalFS, never()).listStatus(
      eq(WALSplitUtil.getRegionDirRecoveredEditsDir(wrongRegionWALDir)), any(PathFilter.class));
  }

  @Test
  public void testHasRecoveredEditsSkipsLegacyDirs() throws IOException {
    Configuration conf = new Configuration(UTIL.getConfiguration());
    CommonFSUtils.setRootDir(conf, UTIL.getDataTestDir("edits-root"));
    CommonFSUtils.setWALRootDir(conf, UTIL.getDataTestDir("edits-wal"));
    RegionInfo region = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    Path regionDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), region);
    Path rootEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(regionDir), "1");
    Path wrongRegionWALDir =
      CommonFSUtils.getWrongWALRegionDir(conf, region.getTable(), region.getEncodedName());
    Path wrongEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(wrongRegionWALDir), "2");
    Path regionWALDir =
      CommonFSUtils.getWALRegionDir(conf, region.getTable(), region.getEncodedName());
    Path currentEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(regionWALDir), "3");

    assertFalse(WALSplitUtil.hasRecoveredEdits(conf, region));
    walFS.create(rootEdits).close();
    assertTrue(WALSplitUtil.hasRecoveredEdits(conf, region));
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    assertFalse(WALSplitUtil.hasRecoveredEdits(conf, region));
    walFS.delete(rootEdits, false);
    walFS.create(wrongEdits).close();
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, true);
    assertTrue(WALSplitUtil.hasRecoveredEdits(conf, region));
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    assertFalse(WALSplitUtil.hasRecoveredEdits(conf, region));
    walFS.create(currentEdits).close();
    assertTrue(WALSplitUtil.hasRecoveredEdits(conf, region));
  }

  @Test
  public void testSkipLegacyDirsWithSharedRoot() throws IOException {
    Configuration conf = new Configuration(UTIL.getConfiguration());
    CommonFSUtils.setRootDir(conf, UTIL.getDataTestDir("shared-root"));
    CommonFSUtils.setWALRootDir(conf, UTIL.getDataTestDir("shared-root"));
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    RegionInfo region = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    Path regionDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), region);
    WALSplitUtil.writeRegionSequenceIdFile(walFS, regionDir, 1000L);
    walFS.create(new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(regionDir), "1")).close();

    assertEquals(1000L,
      WALSplitUtil.getMaxRegionSequenceId(conf, region, () -> walFS, () -> walFS));
    assertTrue(WALSplitUtil.hasRecoveredEdits(conf, region));
  }

  @Test
  public void test() throws IOException {
    WALSplitUtil.writeRegionSequenceIdFile(walFS, REGION_DIR, 1000L);
    assertEquals(1000L, WALSplitUtil.getMaxRegionSequenceId(walFS, REGION_DIR));
    WALSplitUtil.writeRegionSequenceIdFile(walFS, REGION_DIR, 2000L);
    assertEquals(2000L, WALSplitUtil.getMaxRegionSequenceId(walFS, REGION_DIR));
    // can not write a sequence id which is smaller
    try {
      WALSplitUtil.writeRegionSequenceIdFile(walFS, REGION_DIR, 1500L);
    } catch (IOException e) {
      // expected
      LOG.info("Expected error", e);
    }

    Path editsdir = WALSplitUtil.getRegionDirRecoveredEditsDir(REGION_DIR);
    FileStatus[] files = CommonFSUtils.listStatus(walFS, editsdir, new PathFilter() {
      @Override
      public boolean accept(Path p) {
        return WALSplitUtil.isSequenceIdFile(p);
      }
    });
    // only one seqid file should exist
    assertEquals(1, files.length);

    // verify all seqId files aren't treated as recovered.edits files
    NavigableSet<Path> recoveredEdits = WALSplitUtil.getSplitEditFilesSorted(walFS, REGION_DIR);
    assertEquals(0, recoveredEdits.size());
  }
}
