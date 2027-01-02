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
package org.apache.hadoop.hbase.security.visibility;

import static org.apache.hadoop.hbase.security.visibility.VisibilityConstants.LABELS_TABLE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos.RegionActionResult;
import org.apache.hadoop.hbase.shaded.protobuf.generated.VisibilityLabelsProtos.VisibilityLabelsResponse;

/**
 * Verifies that VisibilityController security audit logging accurately records target user names
 * for label authorization requests.
 */
@Tag(SecurityTests.TAG)
@Tag(MediumTests.TAG)
public class TestVisibilityLabelsAuditLog {

  private static final String AUDIT_LOGGER_NAME =
    "SecurityLogger." + VisibilityController.class.getName();
  private static final String LABEL = "audited";

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static Configuration conf;
  private static org.apache.logging.log4j.core.Logger auditLogger;
  private static org.apache.logging.log4j.Level savedLevel;
  private static org.apache.logging.log4j.core.Appender appender;
  private static final List<String> auditMessages = new CopyOnWriteArrayList<>();

  @BeforeAll
  public static void setupBeforeClass() throws Throwable {
    conf = TEST_UTIL.getConfiguration();
    VisibilityTestUtil.enableVisiblityLabels(conf);
    conf.set("hbase.superuser", "admin," + User.getCurrent().getName());
    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.waitTableEnabled(LABELS_TABLE_NAME.getName(), 50000);

    appender = mock(org.apache.logging.log4j.core.Appender.class);
    when(appender.getName()).thenReturn("auditCaptureAppender");
    when(appender.isStarted()).thenReturn(true);
    doAnswer(invocation -> {
      org.apache.logging.log4j.core.LogEvent event =
        invocation.getArgument(0, org.apache.logging.log4j.core.LogEvent.class);
      auditMessages.add(event.getMessage().getFormattedMessage());
      return null;
    }).when(appender).append(any(org.apache.logging.log4j.core.LogEvent.class));
    auditLogger = (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
      .getLogger(AUDIT_LOGGER_NAME);
    savedLevel = auditLogger.getLevel();
    auditLogger.addAppender(appender);
    auditLogger.setLevel(org.apache.logging.log4j.Level.TRACE);

    try (Connection conn = ConnectionFactory.createConnection(conf)) {
      VisibilityClient.addLabels(conn, new String[] { LABEL });
    }
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    if (auditLogger != null) {
      auditLogger.removeAppender(appender);
      auditLogger.setLevel(savedLevel);
    }
    TEST_UTIL.shutdownMiniCluster();
  }

  @Test
  public void testSetAuthsAuditLogsUserName() throws Throwable {
    assertSetAuthsAudited("u");
    assertSetAuthsAudited("auditeduser");
  }

  private void assertSetAuthsAudited(String user) throws Throwable {
    auditMessages.clear();
    VisibilityLabelsResponse response;
    try (Connection conn = ConnectionFactory.createConnection(conf)) {
      response = VisibilityClient.setAuths(conn, new String[] { LABEL }, user);
    }
    assertEquals(1, response.getResultCount());
    RegionActionResult result = response.getResult(0);
    assertTrue(result.getException().getValue().isEmpty(),
      "setAuths for user '" + user + "' failed: " + result.getException().getName());
    assertTrue(
      auditMessages.stream()
        .anyMatch(m -> m.contains("request: setAuths;") && m.contains("; user: " + user + ";")),
      "No audit entry naming user '" + user + "' in " + auditMessages);
  }
}
