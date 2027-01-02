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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.access.Permission.Action;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies control character escaping and single line formatting for security audit log entries
 * produced by {@link AccessChecker#logResult(AuthResult)}.
 */
@Tag(SecurityTests.TAG)
@Tag(SmallTests.TAG)
public class TestAccessCheckerAuditLog {

  private static final String AUDIT_LOGGER_NAME = "SecurityLogger." + AccessChecker.class.getName();

  @Test
  public void testEscapeControlChars() {
    assertNull(AccessChecker.escapeControlChars(null));
    String printable = "snapshot my_snap-1.0 \u00e9\\n";
    assertSame(printable, AccessChecker.escapeControlChars(printable));
    assertEquals("a\\nb\\rc\\td\\u0000e\\u001bf\\u007fg",
      AccessChecker.escapeControlChars("a\nb\rc\td\u0000e\u001bf\u007fg"));
    assertEquals("\\n", AccessChecker.escapeControlChars("\n"));
  }

  @Test
  public void testLogResultWithLineBreak() throws Exception {
    org.apache.logging.log4j.core.Logger auditLogger =
      (org.apache.logging.log4j.core.Logger) org.apache.logging.log4j.LogManager
        .getLogger(AUDIT_LOGGER_NAME);
    org.apache.logging.log4j.Level oldLevel = auditLogger.getLevel();
    List<String> messages = new CopyOnWriteArrayList<>();
    org.apache.logging.log4j.core.Appender appender =
      mock(org.apache.logging.log4j.core.Appender.class);
    when(appender.getName()).thenReturn("mockAppender");
    when(appender.isStarted()).thenReturn(true);
    doAnswer(invocation -> {
      org.apache.logging.log4j.core.LogEvent event =
        invocation.getArgument(0, org.apache.logging.log4j.core.LogEvent.class);
      messages.add(event.getMessage().getFormattedMessage());
      return null;
    }).when(appender).append(any(org.apache.logging.log4j.core.LogEvent.class));
    auditLogger.addAppender(appender);
    auditLogger.setLevel(org.apache.logging.log4j.Level.TRACE);
    try {
      User user =
        User.createUserForTesting(HBaseConfiguration.create(), "audituser", new String[0]);
      AuthResult result = AuthResult.deny("requestLock\nsecond line", "Lock for\r\nresource", user,
        Action.ADMIN, "ns\nname");
      AccessChecker.logResult(result);
      assertEquals(1, messages.size());
      String message = messages.get(0);
      assertFalse(message.contains("\n"), message);
      assertFalse(message.contains("\r"), message);
      assertTrue(message.contains("request: requestLock\\nsecond line;"), message);
      assertTrue(message.contains("reason: Lock for\\r\\nresource;"), message);
      assertTrue(message.contains("scope=ns\\nname"), message);
    } finally {
      auditLogger.removeAppender(appender);
      auditLogger.setLevel(oldLevel);
    }
  }
}
