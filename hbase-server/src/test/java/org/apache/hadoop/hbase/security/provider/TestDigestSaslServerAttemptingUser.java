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
package org.apache.hadoop.hbase.security.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import javax.security.sasl.Sasl;
import javax.security.sasl.SaslClient;
import javax.security.sasl.SaslException;
import org.apache.hadoop.hbase.security.SaslUtil;
import org.apache.hadoop.hbase.security.token.AuthenticationTokenIdentifier;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that each DIGEST {@code SaslServer} isolates its attempting user when a single
 * {@link DigestSaslServerAuthenticationProvider} serves multiple handshakes.
 */
@Tag(SmallTests.TAG)
@Tag(SecurityTests.TAG)
public class TestDigestSaslServerAttemptingUser {

  private static final byte[] PASSWORD = "secret".getBytes(StandardCharsets.UTF_8);
  private static final Text KIND = new Text("HBASE_AUTH_TOKEN");

  /** SecretManager stub returning a fixed password for any decodable token identifier. */
  private static final class FixedPasswordSecretManager
    extends SecretManager<AuthenticationTokenIdentifier> {
    @Override
    protected byte[] createPassword(AuthenticationTokenIdentifier identifier) {
      return PASSWORD;
    }

    @Override
    public byte[] retrievePassword(AuthenticationTokenIdentifier identifier) {
      return PASSWORD;
    }

    @Override
    public AuthenticationTokenIdentifier createIdentifier() {
      return new AuthenticationTokenIdentifier();
    }
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  private static final SecretManager<TokenIdentifier> SECRET_MANAGER =
    (SecretManager) new FixedPasswordSecretManager();

  private static final Map<String, String> SASL_PROPS =
    SaslUtil.initSaslProperties("authentication");

  private static Token<TokenIdentifier> token(String user) {
    return new Token<>(new AuthenticationTokenIdentifier(user).getBytes(), PASSWORD, KIND,
      new Text("service"));
  }

  private static SaslClient client(Token<TokenIdentifier> token) throws SaslException {
    return Sasl.createSaslClient(new String[] { "DIGEST-MD5" }, null, null,
      SaslUtil.SASL_DEFAULT_REALM, SASL_PROPS,
      new DigestSaslClientAuthenticationProvider.DigestSaslClientCallbackHandler(token));
  }

  /**
   * Drives the initial DIGEST-MD5 challenge-response exchange through server password lookup, where
   * the callback handler records the attempting user.
   */
  private static byte[] sendClientResponse(AttemptingUserProvidingSaslServer server,
    SaslClient client) throws SaslException {
    byte[] challenge = server.getServer().evaluateResponse(new byte[0]);
    byte[] response = client.evaluateChallenge(challenge);
    return server.getServer().evaluateResponse(response);
  }

  private static String attemptingUser(AttemptingUserProvidingSaslServer server) {
    return server.getAttemptingUser().map(ugi -> ugi.getUserName()).orElse(null);
  }

  @Test
  public void testConcurrentHandshakesReportOwnUser() throws IOException {
    DigestSaslServerAuthenticationProvider provider = new DigestSaslServerAuthenticationProvider();
    AttemptingUserProvidingSaslServer serverA = provider.createServer(SECRET_MANAGER, SASL_PROPS);
    AttemptingUserProvidingSaslServer serverB = provider.createServer(SECRET_MANAGER, SASL_PROPS);
    SaslClient clientA = client(token("alice"));
    SaslClient clientB = client(token("bob"));

    byte[] rspA = sendClientResponse(serverA, clientA);
    byte[] rspB = sendClientResponse(serverB, clientB);
    assertEquals("alice", attemptingUser(serverA));
    assertEquals("bob", attemptingUser(serverB));

    clientA.evaluateChallenge(rspA);
    clientB.evaluateChallenge(rspB);
    assertTrue(serverA.getServer().isComplete());
    assertTrue(serverB.getServer().isComplete());
    assertEquals("alice", attemptingUser(serverA));
    assertEquals("bob", attemptingUser(serverB));
  }

  @Test
  public void testMalformedIdentifierReportsNoUser() throws IOException {
    DigestSaslServerAuthenticationProvider provider = new DigestSaslServerAuthenticationProvider();
    AttemptingUserProvidingSaslServer good = provider.createServer(SECRET_MANAGER, SASL_PROPS);
    sendClientResponse(good, client(token("alice")));
    assertEquals("alice", attemptingUser(good));

    // Truncated identifier to fail token decoding
    Token<TokenIdentifier> malformed =
      new Token<>(new byte[] { 0x7f }, PASSWORD, KIND, new Text("service"));
    AttemptingUserProvidingSaslServer bad = provider.createServer(SECRET_MANAGER, SASL_PROPS);
    assertFalse(bad.getAttemptingUser().isPresent());
    assertThrows(SaslException.class, () -> sendClientResponse(bad, client(malformed)));
    assertFalse(bad.getAttemptingUser().isPresent(),
      "A failed handshake must not report the user of another handshake");
  }
}
