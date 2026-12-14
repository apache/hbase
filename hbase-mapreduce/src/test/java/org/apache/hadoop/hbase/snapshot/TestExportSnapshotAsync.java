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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.snapshot.SnapshotTestingUtils.SnapshotMock;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.MapReduceTests;
import org.apache.hadoop.hbase.util.JVM;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.mapreduce.MRConfig;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.apache.hadoop.yarn.api.records.ApplicationReport;
import org.apache.hadoop.yarn.api.records.FinalApplicationStatus;
import org.apache.hadoop.yarn.api.records.YarnApplicationState;
import org.apache.hadoop.yarn.client.api.YarnClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.io.ByteStreams;

import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;

@Tag(MapReduceTests.TAG)
@Tag(LargeTests.TAG)
public class TestExportSnapshotAsync {
  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();
  private static final String MARKER = "test.exportsnapshot.commit.marker";
  private static final String RELEASE = "test.exportsnapshot.commit.release";
  private static final String FAIL = "test.exportsnapshot.commit.fail";
  private static YarnClient yarn;
  private FileSystem fs;
  private Configuration conf;
  private Path source;
  private Path destination;
  private Path marker;
  private Path release;
  private Path snapshot;

  @BeforeAll
  public static void startCluster() throws Exception {
    UTIL.getConfiguration().setBoolean("yarn.nodemanager.vmem-check-enabled", false);
    UTIL.startMiniDFSCluster(1);
    UTIL.startMiniMapReduceCluster();
    yarn = YarnClient.createYarnClient();
    yarn.init(UTIL.getConfiguration());
    yarn.start();
  }

  @AfterAll
  public static void stopCluster() throws Exception {
    if (yarn != null) {
      yarn.close();
    }
    UTIL.shutdownMiniMapReduceCluster();
    UTIL.shutdownMiniDFSCluster();
  }

  @BeforeEach
  public void prepareSnapshot() throws Exception {
    conf = new Configuration(UTIL.getConfiguration());
    fs = UTIL.getDFSCluster().getFileSystem();
    Path root = UTIL.getDataTestDirOnTestFS(UUID.randomUUID().toString());
    source = new Path(root, "source");
    destination = new Path(root, "destination");
    marker = new Path(root, "commit-started");
    release = new Path(root, "commit-release");
    snapshot = SnapshotDescriptionUtils.getCompletedSnapshotDir("exported", destination);
    conf.set(HConstants.HBASE_DIR, source.toString());
    conf.set(ExportSnapshot.CONF_DEST_PREFIX + "fs.hdfs.impl", CommitFileSystem.class.getName());
    conf.setBoolean(ExportSnapshot.CONF_DEST_PREFIX + "fs.hdfs.impl.disable.cache", true);
    conf.set(ExportSnapshot.CONF_DEST_PREFIX + MARKER, marker.toString());
    conf.set(ExportSnapshot.CONF_DEST_PREFIX + RELEASE, release.toString());
  }

  private void createSnapshot(boolean empty) throws Exception {
    SnapshotMock.SnapshotBuilder builder =
      new SnapshotMock(conf, fs, source).createSnapshotV2("source-snapshot", "table", 2, 86400);
    if (!empty) {
      builder.addRegion();
      builder.addRegion();
    }
    builder.commit();
  }

  @Test
  public void testExportCompletesAfterSubmittingProcessExits() throws Exception {
    createSnapshot(false);
    ApplicationId id = submitInSeparateProcess();
    awaitCommit(id);
    assertEquals(YarnApplicationState.RUNNING,
      yarn.getApplicationReport(id).getYarnApplicationState());
    assertFalse(fs.exists(snapshot));
    fs.create(release).close();
    assertEquals(FinalApplicationStatus.SUCCEEDED, awaitCompletion(id).getFinalApplicationStatus());
    assertTrue(fs.exists(snapshot));
    Configuration targetConf = new Configuration(conf);
    targetConf.set(HConstants.HBASE_DIR, destination.toString());
    SnapshotDescription description = SnapshotDescriptionUtils.readSnapshotInfo(fs, snapshot);
    assertEquals("exported", description.getName());
    assertEquals(HConstants.DEFAULT_SNAPSHOT_TTL, description.getTtl());
    SnapshotReferenceUtil.verifySnapshot(targetConf, fs, snapshot, description);
    Path archive = new Path(destination, HConstants.HFILE_ARCHIVE_DIRECTORY);
    RemoteIterator<LocatedFileStatus> files = fs.listFiles(archive, true);
    int count = 0;
    while (files.hasNext()) {
      Path copied = files.next().getPath();
      String relative = copied.toUri().getPath().substring(archive.toUri().getPath().length() + 1);
      try (FSDataInputStream original = fs.open(new Path(source, relative));
        FSDataInputStream exported = fs.open(copied)) {
        assertArrayEquals(ByteStreams.toByteArray(original), ByteStreams.toByteArray(exported),
          relative);
      }
      count++;
    }
    assertTrue(count > 0);
  }

  @Test
  public void testEmptySnapshotFinalizationFailureFailsApplication() throws Exception {
    createSnapshot(true);
    conf.setBoolean(ExportSnapshot.CONF_DEST_PREFIX + FAIL, true);
    ApplicationId id = submitInSeparateProcess();
    awaitCommit(id);
    fs.create(release).close();
    assertEquals(FinalApplicationStatus.FAILED, awaitCompletion(id).getFinalApplicationStatus());
    assertFalse(fs.exists(snapshot));
    assertFalse(
      fs.exists(SnapshotDescriptionUtils.getWorkingSnapshotDir("exported", destination, conf)));
  }

  private ApplicationId submitInSeparateProcess() throws Exception {
    File configDir = new File(UTIL.getDataTestDir().toString(), UUID.randomUUID().toString());
    assertTrue(configDir.mkdirs());
    Configuration hbaseConf = new Configuration(conf);
    hbaseConf.unset(MRConfig.FRAMEWORK_NAME);
    try (OutputStream out = Files.newOutputStream(new File(configDir, "hbase-site.xml").toPath())) {
      hbaseConf.writeXml(out);
    }
    Configuration mapredConf = new Configuration(false);
    mapredConf.set(MRConfig.FRAMEWORK_NAME, MRConfig.YARN_FRAMEWORK_NAME);
    try (
      OutputStream out = Files.newOutputStream(new File(configDir, "mapred-site.xml").toPath())) {
      mapredConf.writeXml(out);
    }
    File log = new File(configDir, "submit.log");
    String classpath = configDir + File.pathSeparator
      + System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    List<String> command = new ArrayList<>();
    command.add(new File(System.getProperty("java.home"), "bin/java").toString());
    if (JVM.getJVMSpecVersion() >= 17) {
      command.add("--add-opens=java.base/java.lang=ALL-UNNAMED");
    }
    command.addAll(Arrays.asList("-cp", classpath, ExportSnapshot.class.getName(), "--snapshot",
      "source-snapshot", "--target", "exported", "--reset-ttl", "--copy-from", source.toString(),
      "--copy-to", destination.toString(), "--async"));
    Process process =
      new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log).start();
    try {
      assertTrue(process.waitFor(90, TimeUnit.SECONDS), "Submitting process did not exit: " + log);
      assertEquals(0, process.exitValue(), () -> "Submitting process failed: " + readLog(log));
      String output = readLog(log);
      Matcher matcher =
        java.util.regex.Pattern.compile("application_[0-9]+_[0-9]+").matcher(output);
      assertTrue(matcher.find(), output);
      return ApplicationId.fromString(matcher.group());
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  private static String readLog(File log) {
    try {
      return new String(Files.readAllBytes(log.toPath()), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private void awaitCommit(ApplicationId id) throws Exception {
    UTIL.waitFor(120000, () -> {
      assertFalse(terminal(yarn.getApplicationReport(id)),
        () -> "Application ended before commit: " + id);
      return fs.exists(marker);
    });
  }

  private ApplicationReport awaitCompletion(ApplicationId id) throws Exception {
    UTIL.waitFor(120000, () -> terminal(yarn.getApplicationReport(id)));
    return yarn.getApplicationReport(id);
  }

  private static boolean terminal(ApplicationReport report) {
    return report.getYarnApplicationState() == YarnApplicationState.FINISHED
      || report.getYarnApplicationState() == YarnApplicationState.FAILED
      || report.getYarnApplicationState() == YarnApplicationState.KILLED;
  }

  public static class CommitFileSystem extends DistributedFileSystem {
    @Override
    public boolean rename(Path from, Path to) throws IOException {
      if (from.getName().equals("exported") && to.getName().equals("exported")) {
        create(new Path(getConf().get(MARKER))).close();
        while (!exists(new Path(getConf().get(RELEASE)))) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Finalization interrupted");
          }
        }
        if (getConf().getBoolean(FAIL, false)) {
          throw new IOException("Injected finalization failure");
        }
      }
      return super.rename(from, to);
    }
  }
}
