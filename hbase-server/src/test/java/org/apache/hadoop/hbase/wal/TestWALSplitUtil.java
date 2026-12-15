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

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(SmallTests.TAG)
public class TestWALSplitUtil {

  @Test
  public void testIsRecoveredHFilesDirName() {
    assertTrue(WALSplitUtil.isRecoveredHFilesDirName(HConstants.RECOVERED_HFILES_DIR));
    assertTrue(WALSplitUtil.isRecoveredHFilesDirName(WALSplitUtil.RECOVERED_HFILES_TMP_DIR));
    assertFalse(WALSplitUtil.isRecoveredHFilesDirName("recovered.hfiles.tmp/wal-1"));
    assertFalse(WALSplitUtil.isRecoveredHFilesDirName("recovered.edits"));
    assertFalse(WALSplitUtil.isRecoveredHFilesDirName("recovered.hfiles.bak"));
    assertFalse(WALSplitUtil.isRecoveredHFilesDirName(""));
  }

  @Test
  public void testGetRecoveredHFilesTmpDir() {
    Path regionDir = new Path("/hbase/t/region1");
    // No worker name: session dir is just the WAL file name.
    assertEquals(new Path("/hbase/t/region1/cf/recovered.hfiles.tmp/wal-1"),
      WALSplitUtil.getRecoveredHFilesTmpDir(regionDir, "cf", "wal-1", ""));
    // With worker name: appended to isolate concurrent workers splitting the same WAL.
    assertEquals(new Path("/hbase/t/region1/cf/recovered.hfiles.tmp/wal-1-worker"),
      WALSplitUtil.getRecoveredHFilesTmpDir(regionDir, "cf", "wal-1", "worker"));
  }

  @Test
  public void testGetCompletedRecoveredHFilePath() {
    Path regionDir = new Path("/hbase/t/region1");
    assertEquals(new Path("/hbase/t/region1/cf/recovered.hfiles/file1"),
      WALSplitUtil.getCompletedRecoveredHFilePath(regionDir, "cf", "file1"));
  }
}
