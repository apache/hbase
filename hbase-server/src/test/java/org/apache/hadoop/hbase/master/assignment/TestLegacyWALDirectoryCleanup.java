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
package org.apache.hadoop.hbase.master.assignment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseCommonTestingUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.master.MasterFileSystem;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.master.ServerManager;
import org.apache.hadoop.hbase.master.procedure.MasterProcedureEnv;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.FSUtils;
import org.apache.hadoop.hbase.wal.WALSplitUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.hadoop.hbase.shaded.protobuf.generated.ClusterStatusProtos.RegionStoreSequenceIds;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProcedureProtos.GCRegionState;

@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestLegacyWALDirectoryCleanup {
  private final HBaseCommonTestingUtil util = new HBaseCommonTestingUtil();
  private Configuration conf;
  private FileSystem fs;
  private MasterProcedureEnv env;
  private MasterServices master;
  private RegionInfo region;
  private Path currentDir;
  private Path rootDir;
  private Path wrongDir;

  @BeforeEach
  public void setUp() throws IOException {
    conf = util.getConfiguration();
    CommonFSUtils.setRootDir(conf, util.getDataTestDir("root"));
    CommonFSUtils.setWALRootDir(conf, util.getDataTestDir("wal"));
    fs = FileSystem.getLocal(conf);
    region = RegionInfoBuilder.newBuilder(TableName.valueOf("test")).build();
    currentDir = CommonFSUtils.getWALRegionDir(conf, region.getTable(), region.getEncodedName());
    rootDir = FSUtils.getRegionDirFromRootDir(CommonFSUtils.getRootDir(conf), region);
    wrongDir = CommonFSUtils.getWrongWALRegionDir(conf, region.getTable(), region.getEncodedName());
    env = mock(MasterProcedureEnv.class);
    master = mock(MasterServices.class);
    when(env.getMasterConfiguration()).thenReturn(conf);
    when(env.getMasterServices()).thenReturn(master);
    when(master.getConfiguration()).thenReturn(conf);
  }

  @AfterEach
  public void tearDown() {
    util.cleanupTestDir();
  }

  @ParameterizedTest
  @CsvSource({ "false,root", "false,wrong", "true,root", "true,wrong" })
  public void testStaleEditsCleanup(boolean skipLegacyDirs, String legacyLocation)
    throws IOException {
    if (skipLegacyDirs) {
      conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    }
    ServerManager serverManager = mock(ServerManager.class);
    when(master.getServerManager()).thenReturn(serverManager);
    when(serverManager.getLastFlushedSequenceId(any(byte[].class)))
      .thenReturn(RegionStoreSequenceIds.newBuilder().setLastFlushedSequenceId(100L).build());
    Path currentEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(currentDir), "1");
    Path legacyDir = "root".equals(legacyLocation) ? rootDir : wrongDir;
    Path legacyEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(legacyDir), "200");
    fs.create(currentEdits).close();
    fs.create(legacyEdits).close();

    if (skipLegacyDirs) {
      AssignmentManagerUtil.checkClosedRegion(env, region);
    } else {
      assertThrows(IOException.class, () -> AssignmentManagerUtil.checkClosedRegion(env, region));
    }
    assertFalse(fs.exists(currentEdits));
    assertTrue(fs.exists(legacyEdits));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testFreshCurrentEditsPreventSplitOrMerge(boolean skipLegacyDirs) throws IOException {
    conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, !skipLegacyDirs);
    ServerManager serverManager = mock(ServerManager.class);
    when(master.getServerManager()).thenReturn(serverManager);
    when(serverManager.getLastFlushedSequenceId(any(byte[].class)))
      .thenReturn(RegionStoreSequenceIds.newBuilder().setLastFlushedSequenceId(100L).build());
    Path currentEdits = new Path(WALSplitUtil.getRegionDirRecoveredEditsDir(currentDir), "200");
    fs.create(currentEdits).close();

    assertThrows(IOException.class, () -> AssignmentManagerUtil.checkClosedRegion(env, region));
    assertTrue(fs.exists(currentEdits));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testGarbageCollection(boolean skipLegacyDirs) throws Exception {
    if (skipLegacyDirs) {
      conf.setBoolean(CommonFSUtils.CHECK_LEGACY_WAL_DIRS, false);
    }
    fs.mkdirs(currentDir);
    fs.mkdirs(wrongDir);
    FileSystem trackedFs = spy(fs);
    MasterFileSystem masterFs = mock(MasterFileSystem.class);
    when(master.getMasterFileSystem()).thenReturn(masterFs);
    when(masterFs.getFileSystem()).thenReturn(trackedFs);
    when(masterFs.getWALFileSystem()).thenReturn(trackedFs);

    new GCRegionProcedure(null, region).executeFromState(env, GCRegionState.GC_REGION_ARCHIVE);

    assertFalse(fs.exists(currentDir));
    assertEquals(skipLegacyDirs, fs.exists(wrongDir));
    verify(trackedFs).exists(rootDir);
    if (skipLegacyDirs) {
      verify(trackedFs, never()).exists(wrongDir);
    } else {
      verify(trackedFs).delete(wrongDir, true);
    }
  }
}
