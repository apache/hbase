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
package org.apache.hadoop.hbase.security.access;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies {@link SnapshotScannerHDFSAclController#umaskAllowsOtherAccess(Configuration)} across
 * default, octal, and symbolic umask values.
 */
@Tag(SecurityTests.TAG)
@Tag(SmallTests.TAG)
public class TestSnapshotScannerHDFSAclControllerUmask {

  private static boolean allowsOther(String umask) {
    Configuration conf = new Configuration(false);
    if (umask != null) {
      conf.set(FsPermission.UMASK_LABEL, umask);
    }
    return SnapshotScannerHDFSAclController.umaskAllowsOtherAccess(conf);
  }

  @Test
  public void testDefaultUmaskLeavesOtherPermissions() {
    // Hadoop defaults to umask 022, retaining read and execute permissions for "other".
    assertTrue(allowsOther(null));
  }

  @Test
  public void testUmaskLeavingOtherPermissions() {
    assertTrue(allowsOther("022"));
    assertTrue(allowsOther("000"));
    assertTrue(allowsOther("026"));
    assertTrue(allowsOther("076"));
    assertTrue(allowsOther("u=rwx,g=rx,o=x"));
  }

  @Test
  public void testUmaskRemovingOtherPermissions() {
    assertFalse(allowsOther("027"));
    assertFalse(allowsOther("007"));
    assertFalse(allowsOther("077"));
    assertFalse(allowsOther("u=rwx,g=rx,o="));
  }
}
