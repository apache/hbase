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

import java.net.URI;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hbase.HBaseCommonTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.snapshot.SnapshotTestingUtils.SnapshotMock;
import org.apache.hadoop.hbase.testclassification.MapReduceTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobID;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.task.JobContextImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Tag(MapReduceTests.TAG)
@Tag(SmallTests.TAG)
public class TestExportSnapshotInputFormat {
  private final HBaseCommonTestingUtility util = new HBaseCommonTestingUtility();

  @AfterEach
  public void tearDown() {
    util.cleanupTestDir();
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 2 })
  public void testSourceFilesystemOverrides(int version) throws Exception {
    Configuration conf = util.getConfiguration();
    conf.setClass("fs.file.impl", RawLocalFileSystem.class, FileSystem.class);
    conf.setBoolean("fs.file.impl.disable.cache", true);
    FileSystem fs = FileSystem.get(URI.create("file:///"), conf);
    Path source = util.getDataTestDir().makeQualified(fs.getUri(), fs.getWorkingDirectory());
    conf.set(HConstants.HBASE_DIR, source.toString());
    SnapshotMock mock = new SnapshotMock(conf, fs, source);
    SnapshotMock.SnapshotBuilder builder = version == 1
      ? mock.createSnapshotV1("snapshot", "table", 2)
      : mock.createSnapshotV2("snapshot", "table", 2);
    Path[] files = builder.addRegion();
    Path snapshotDir = builder.commit();
    long expectedSize = 0;
    for (Path file : files) {
      expectedSize += fs.getFileStatus(file).getLen();
    }

    conf.set(HConstants.HBASE_DIR,
      new Path("exportsnapshot-test", null, source.toUri().getPath()).toString());
    conf.set("snapshot.export.format.snapshot.dir",
      new Path("exportsnapshot-test", null, snapshotDir.toUri().getPath()).toString());
    conf.setClass(ExportSnapshot.CONF_SOURCE_PREFIX + "fs.exportsnapshot-test.impl",
      SourceFileSystem.class, FileSystem.class);
    // Force every filesystem lookup to use the source overrides.
    conf.setBoolean(ExportSnapshot.CONF_SOURCE_PREFIX + "fs.exportsnapshot-test.impl.disable.cache",
      true);
    conf.setInt("snapshot.export.format.splits", 1);

    ExportSnapshot.ExportSnapshotInputFormat inputFormat =
      new ExportSnapshot.ExportSnapshotInputFormat();
    List<InputSplit> splits = inputFormat.getSplits(new JobContextImpl(conf, new JobID("123", 1)));
    assertEquals(1, splits.size());
    assertEquals(expectedSize, splits.get(0).getLength());
    int count = 0;
    try (RecordReader<?, ?> reader = inputFormat.createRecordReader(splits.get(0), null)) {
      while (reader.nextKeyValue()) {
        count++;
      }
    }
    assertEquals(files.length, count);
  }

  public static class SourceFileSystem extends RawLocalFileSystem {
    @Override
    public URI getUri() {
      return URI.create("exportsnapshot-test:///");
    }
  }
}
