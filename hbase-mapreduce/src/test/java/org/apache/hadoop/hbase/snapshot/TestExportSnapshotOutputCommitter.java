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
package org.apache.hadoop.hbase.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseCommonTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.snapshot.SnapshotTestingUtils.SnapshotMock;
import org.apache.hadoop.hbase.testclassification.MapReduceTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.JobID;
import org.apache.hadoop.mapreduce.JobStatus;
import org.apache.hadoop.mapreduce.MRConfig;
import org.apache.hadoop.mapreduce.task.JobContextImpl;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;

@Tag(MapReduceTests.TAG)
@Tag(SmallTests.TAG)
public class TestExportSnapshotOutputCommitter {
  private final HBaseCommonTestingUtility util = new HBaseCommonTestingUtility();
  private Configuration conf;
  private FileSystem fs;
  private Path source;
  private Path destination;
  private Path temporarySnapshot;
  private Path completedSnapshot;
  private JobContext context;
  private ExportSnapshot.SnapshotOutputCommitter committer;

  @BeforeEach
  public void setUp() throws Exception {
    conf = util.getConfiguration();
    fs = FileSystem.getLocal(conf);
    Path root = util.getDataTestDir().makeQualified(fs.getUri(), fs.getWorkingDirectory());
    source = new Path(root, "source");
    destination = new Path(root, "destination");
    conf.set("snapshot.export.input.root", source.toString());
    conf.set("snapshot.export.output.root", destination.toString());
    conf.set("snapshot.export.format.snapshot.name", "source-snapshot");
    conf.set("snapshot.export.target.name", "target-snapshot");
    temporarySnapshot =
      SnapshotDescriptionUtils.getWorkingSnapshotDir("target-snapshot", destination, conf);
    completedSnapshot =
      SnapshotDescriptionUtils.getCompletedSnapshotDir("target-snapshot", destination);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer = new ExportSnapshot.SnapshotOutputCommitter();
  }

  @AfterEach
  public void tearDown() {
    util.cleanupTestDir();
  }

  private void snapshot(int version, boolean empty) throws Exception {
    SnapshotMock mock = new SnapshotMock(conf, fs, source);
    SnapshotMock.SnapshotBuilder builder = version == 1
      ? mock.createSnapshotV1("source-snapshot", "table", 2)
      : mock.createSnapshotV2("source-snapshot", "table", 2, 86400);
    if (!empty) {
      builder.addRegion();
      builder.addRegion();
    }
    builder.commit();
  }

  private void copyData() throws IOException {
    fs.mkdirs(new Path(destination, HConstants.HFILE_ARCHIVE_DIRECTORY));
    assertTrue(FileUtil.copy(fs, new Path(source, HConstants.BASE_NAMESPACE_DIR), fs,
      new Path(new Path(destination, HConstants.HFILE_ARCHIVE_DIRECTORY),
        HConstants.BASE_NAMESPACE_DIR),
      false, conf));
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 2 })
  public void testPrepareCopyAndCommit(int version) throws Exception {
    snapshot(version, false);
    conf.setBoolean("snapshot.export.reset.ttl", true);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer.setupJob(context);
    assertTrue(fs.exists(temporarySnapshot));
    assertFalse(fs.exists(completedSnapshot));
    copyData();
    committer.commitJob(context);
    assertFalse(fs.exists(temporarySnapshot));
    assertTrue(fs.exists(completedSnapshot));
    SnapshotDescription description =
      SnapshotDescriptionUtils.readSnapshotInfo(fs, completedSnapshot);
    assertEquals("target-snapshot", description.getName());
    assertEquals(HConstants.DEFAULT_SNAPSHOT_TTL, description.getTtl());
    Configuration targetConf = new Configuration(conf);
    targetConf.set(HConstants.HBASE_DIR, destination.toString());
    SnapshotReferenceUtil.verifySnapshot(targetConf, fs, completedSnapshot, description);
    // A late abort must not remove an export that has already completed.
    committer.abortJob(context, JobStatus.State.KILLED);
    assertTrue(fs.exists(completedSnapshot));
  }

  @Test
  public void testEmptySnapshot() throws Exception {
    snapshot(2, true);
    committer.setupJob(context);
    committer.commitJob(context);
    assertTrue(fs.exists(completedSnapshot));
  }

  @Test
  public void testVerificationFailureCleansUp() throws Exception {
    snapshot(2, false);
    committer.setupJob(context);
    assertThrows(IOException.class, () -> committer.commitJob(context));
    committer.abortJob(context, JobStatus.State.FAILED);
    assertFalse(fs.exists(temporarySnapshot));
    assertFalse(fs.exists(completedSnapshot));
    assertTrue(
      fs.exists(SnapshotDescriptionUtils.getCompletedSnapshotDir("source-snapshot", source)));
  }

  @Test
  public void testSkipTargetVerification() throws Exception {
    snapshot(2, false);
    conf.setBoolean("snapshot.export.verify.target", false);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer.setupJob(context);
    committer.commitJob(context);
    assertTrue(fs.exists(completedSnapshot));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testFailedSetupPreservesExistingSnapshot(boolean temporary) throws Exception {
    snapshot(2, true);
    Path existing = temporary ? temporarySnapshot : completedSnapshot;
    Path marker = new Path(existing, "existing-data");
    fs.create(marker).close();
    assertThrows(IOException.class, () -> committer.setupJob(context));
    committer.abortJob(context, JobStatus.State.FAILED);
    assertTrue(fs.exists(marker));
  }

  @Test
  public void testOverwrite() throws Exception {
    snapshot(2, true);
    Path marker = new Path(completedSnapshot, "existing-data");
    fs.create(marker).close();
    conf.setBoolean("snapshot.export.overwrite", true);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer.setupJob(context);
    committer.commitJob(context);
    assertFalse(fs.exists(marker));
    assertTrue(fs.exists(completedSnapshot));
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testRetryAfterPreparation(boolean overwrite) throws Exception {
    snapshot(2, true);
    committer.setupJob(context);
    Path marker = new Path(temporarySnapshot, "previous-attempt");
    fs.create(marker).close();
    conf.setBoolean("snapshot.export.overwrite", overwrite);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer = new ExportSnapshot.SnapshotOutputCommitter();
    if (overwrite) {
      committer.setupJob(context);
      assertFalse(fs.exists(marker));
      committer.commitJob(context);
      assertTrue(fs.exists(completedSnapshot));
    } else {
      assertThrows(IOException.class, () -> committer.setupJob(context));
      committer.abortJob(context, JobStatus.State.FAILED);
      assertTrue(fs.exists(marker));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  public void testAbortPreparedSnapshot(boolean skipTmp) throws Exception {
    snapshot(2, true);
    conf.setBoolean(ExportSnapshot.CONF_SKIP_TMP, skipTmp);
    context = new JobContextImpl(conf, new JobID("123", 1));
    committer.setupJob(context);
    assertTrue(fs.exists(skipTmp ? completedSnapshot : temporarySnapshot));
    committer.abortJob(context, JobStatus.State.KILLED);
    assertFalse(fs.exists(temporarySnapshot));
    assertFalse(fs.exists(completedSnapshot));
  }

  @Test
  public void testAsyncRequiresYarnBeforeChangingDestination() throws Exception {
    conf.set(MRConfig.FRAMEWORK_NAME, MRConfig.LOCAL_FRAMEWORK_NAME);
    assertEquals(1, ToolRunner.run(conf, new ExportSnapshot(), arguments()));
    assertFalse(fs.exists(destination));
  }

  private String[] arguments() {
    return new String[] { "--snapshot", "source-snapshot", "--target", "target-snapshot",
      "--copy-from", source.toString(), "--copy-to", destination.toString(), "--async" };
  }
}
