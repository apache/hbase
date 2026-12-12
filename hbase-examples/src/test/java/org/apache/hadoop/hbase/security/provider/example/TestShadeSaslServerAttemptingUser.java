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
package org.apache.hadoop.hbase.security.provider.example;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Collections;
import javax.security.sasl.SaslException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.security.provider.AttemptingUserProvidingSaslServer;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies that each SHADE {@code SaslServer} isolates its attempting user when a single
 * {@link ShadeSaslServerAuthenticationProvider} serves multiple handshakes.
 */
@Tag(SmallTests.TAG)
@Tag(SecurityTests.TAG)
public class TestShadeSaslServerAttemptingUser {

  @TempDir
  File tempDir;

  private static byte[] plainResponse(String user, String password) {
    return ("\0" + user + "\0" + password).getBytes(StandardCharsets.UTF_8);
  }

  private static String attemptingUser(AttemptingUserProvidingSaslServer server) {
    return server.getAttemptingUser().map(ugi -> ugi.getUserName()).orElse(null);
  }

  @Test
  public void testEachServerReportsOwnUser() throws IOException {
    File passwordFile = new File(tempDir, "passwords");
    Files.write(passwordFile.toPath(), Collections.singletonList("bob=bobpw"),
      StandardCharsets.UTF_8);
    Configuration conf = new Configuration(false);
    conf.set(ShadeSaslServerAuthenticationProvider.PASSWORD_FILE_KEY,
      passwordFile.toURI().toString());
    ShadeSaslServerAuthenticationProvider provider = new ShadeSaslServerAuthenticationProvider();
    provider.init(conf);

    AttemptingUserProvidingSaslServer serverA = provider.createServer(null, null);
    AttemptingUserProvidingSaslServer serverB = provider.createServer(null, null);
    AttemptingUserProvidingSaslServer serverC = provider.createServer(null, null);

    assertThrows(SaslException.class,
      () -> serverA.getServer().evaluateResponse(plainResponse("alice", "wrong")));
    serverB.getServer().evaluateResponse(plainResponse("bob", "bobpw"));

    assertEquals("alice", attemptingUser(serverA),
      "A failed handshake must report its own user, not the user of a later handshake");
    assertEquals("bob", attemptingUser(serverB));
    assertFalse(serverC.getAttemptingUser().isPresent(),
      "A new handshake must not report the user of another handshake");
  }
}
