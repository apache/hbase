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
package org.apache.hadoop.hbase;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.hbase.http.log.LogLevel;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.master.hbck.HbckChore;
import org.apache.hadoop.hbase.master.hbck.HbckReport;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that the HBCK page refreshes its reports on a default cluster: simple authentication,
 * {@code hbase.master.ui.readonly=false} and {@code hbase.security.authorization=false}. This is
 * the configuration that regressed when the page started to require the Web UI gate.
 */
@Tag(MiscTests.TAG)
@Tag(MediumTests.TAG)
public class TestInfoServersHbck {

  private static final HBaseTestingUtility UTIL = new HBaseTestingUtility();

  @BeforeAll
  public static void beforeClass() throws Exception {
    UTIL.getConfiguration().setInt(HConstants.MASTER_INFO_PORT, 0);
    UTIL.getConfiguration().setInt(HConstants.REGIONSERVER_INFO_PORT, 0);
    // Explicitly use the writable, authorization-disabled configuration this test targets.
    UTIL.getConfiguration().setBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, false);
    UTIL.getConfiguration().setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, false);
    UTIL.startMiniCluster(1);
    if (!UTIL.getHBaseCluster().waitForActiveAndReadyMaster(30000)) {
      throw new RuntimeException("Active master not ready");
    }
  }

  @AfterAll
  public static void afterClass() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Test
  public void testHbckPageRefreshesWhenWritable() throws Exception {
    HMaster master = UTIL.getHBaseCluster().getMaster();
    HbckChore hbckChore = master.getHbckChore();
    HbckReport before = hbckChore.getLastReport();
    URL hbckUrl =
      new URL("http://localhost:" + master.getInfoServer().getPort() + "/hbck.jsp");
    String content = getUrlContent(hbckUrl);
    HbckReport after = hbckChore.getLastReport();
    assertNotNull(after, "expected the page to generate an HBCK report");
    assertNotSame(before, after, "expected the page to run the HBCK chore again");
    assertFalse(
      content.contains("This master UI is read-only or you are not authorized to modify it"),
      "expected the writable UI to refresh the reports, content=" + content);
    assertFalse(content.contains("No Report created."),
      "expected the HBCK report to be generated, content=" + content);
    assertFalse(content.contains("alert-danger"),
      "expected no error alert, content=" + content);
    assertFalse(content.contains("Insufficient permissions"),
      "expected no ACL errors, content=" + content);
  }

  private String getUrlContent(URL url) throws IOException {
    URLConnection connection = url.openConnection();
    connection.setConnectTimeout(20000);
    connection.setReadTimeout(20000);
    connection.connect();
    try (InputStream in = connection.getInputStream()) {
      return IOUtils.toString(in, HConstants.UTF8_ENCODING);
    }
  }
}
