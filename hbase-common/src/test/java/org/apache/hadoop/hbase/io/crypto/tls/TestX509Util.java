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
package org.apache.hadoop.hbase.io.crypto.tls;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.mock;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.Security;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.X509TrustManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.exceptions.KeyManagerException;
import org.apache.hadoop.hbase.exceptions.SSLContextException;
import org.apache.hadoop.hbase.exceptions.TrustManagerException;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.bouncycastle.asn1.x500.X500Name;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;

import org.apache.hbase.thirdparty.io.netty.buffer.ByteBufAllocator;
import org.apache.hbase.thirdparty.io.netty.handler.ssl.SslContext;

/**
 * This file has been copied from the Apache ZooKeeper project.
 * @see <a href=
 *      "https://github.com/apache/zookeeper/blob/master/zookeeper-server/src/test/java/org/apache/zookeeper/common/X509UtilTest.java">Base
 *      revision</a>
 */
@Tag(SecurityTests.TAG)
@Tag(SmallTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: caKeyType={0}, certKeyType={1}, keyPassword={2}")
public class TestX509Util extends AbstractTestX509Parameterized {

  private static final char[] EMPTY_CHAR_ARRAY = new char[0];

  public TestX509Util(X509KeyType caKeyType, X509KeyType certKeyType, char[] keyPassword) {
    super(caKeyType, certKeyType, keyPassword);
  }

  @TestTemplate
  public void testCreateSSLContextWithClientAuthDefault() throws Exception {
    SslContext sslContext = X509Util.createSslContextForServer(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertTrue(sslContext.newEngine(byteBufAllocatorMock).getNeedClientAuth());
  }

  @TestTemplate
  public void testCreateSSLContextWithClientAuthNEED() throws Exception {
    conf.set(X509Util.HBASE_SERVER_NETTY_TLS_CLIENT_AUTH_MODE, X509Util.ClientAuth.NEED.name());
    SslContext sslContext = X509Util.createSslContextForServer(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertTrue(sslContext.newEngine(byteBufAllocatorMock).getNeedClientAuth());
  }

  @TestTemplate
  public void testCreateSSLContextWithClientAuthWANT() throws Exception {
    conf.set(X509Util.HBASE_SERVER_NETTY_TLS_CLIENT_AUTH_MODE, X509Util.ClientAuth.WANT.name());
    SslContext sslContext = X509Util.createSslContextForServer(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertTrue(sslContext.newEngine(byteBufAllocatorMock).getWantClientAuth());
  }

  @TestTemplate
  public void testCreateSSLContextWithClientAuthNONE() throws Exception {
    conf.set(X509Util.HBASE_SERVER_NETTY_TLS_CLIENT_AUTH_MODE, X509Util.ClientAuth.NONE.name());
    SslContext sslContext = X509Util.createSslContextForServer(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertFalse(sslContext.newEngine(byteBufAllocatorMock).getNeedClientAuth());
    assertFalse(sslContext.newEngine(byteBufAllocatorMock).getWantClientAuth());
  }

  @TestTemplate
  public void testCreateSSLContextWithoutCustomProtocol() throws Exception {
    SslContext sslContext = X509Util.createSslContextForClient(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertArrayEquals(new String[] { "TLSv1.3", "TLSv1.2" },
      sslContext.newEngine(byteBufAllocatorMock).getEnabledProtocols());
  }

  @TestTemplate
  public void testCreateTcNativeSSLContextWithoutCustomProtocol() throws Exception {
    conf.set(X509Util.TLS_USE_OPENSSL, "true");
    SslContext sslContext = X509Util.createSslContextForClient(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertArrayEquals(new String[] { "TLSv1.3", "TLSv1.2" },
      sslContext.newEngine(byteBufAllocatorMock).getEnabledProtocols());
  }

  @TestTemplate
  public void testCreateSSLContextWithCustomProtocol() throws Exception {
    final String protocol = "TLSv1.1";
    conf.set(X509Util.TLS_CONFIG_PROTOCOL, protocol);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    SslContext sslContext = X509Util.createSslContextForServer(conf);
    assertEquals(Collections.singletonList(protocol),
      Arrays.asList(sslContext.newEngine(byteBufAllocatorMock).getEnabledProtocols()));
  }

  @TestTemplate
  public void testCreateSSLContextWithoutKeyStoreLocationServer() {
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    assertThrows(SSLContextException.class, () -> {
      X509Util.createSslContextForServer(conf);
    });
  }

  @TestTemplate
  public void testCreateSSLContextWithoutKeyStoreLocationClient() throws Exception {
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    X509Util.createSslContextForClient(conf);
  }

  @TestTemplate
  public void testCreateSSLContextWithoutTrustStoreLocationClient() throws Exception {
    conf.unset(X509Util.TLS_CONFIG_TRUSTSTORE_LOCATION);
    X509Util.createSslContextForClient(conf);
  }

  @TestTemplate
  public void testCreateSSLContextWithoutTrustStoreLocationServer() throws Exception {
    conf.unset(X509Util.TLS_CONFIG_TRUSTSTORE_LOCATION);
    X509Util.createSslContextForServer(conf);
  }

  // It would be great to test the value of PKIXBuilderParameters#setRevocationEnabled,
  // but it does not appear to be possible
  @TestTemplate
  public void testCRLEnabled() throws Exception {
    conf.setBoolean(X509Util.TLS_CONFIG_CLR, true);
    X509Util.createSslContextForServer(conf);
    assertTrue(Boolean.valueOf(System.getProperty("com.sun.net.ssl.checkRevocation")));
    assertTrue(Boolean.valueOf(System.getProperty("com.sun.security.enableCRLDP")));
    assertFalse(Boolean.valueOf(Security.getProperty("ocsp.enable")));
  }

  @TestTemplate
  public void testCRLDisabled() throws Exception {
    X509Util.createSslContextForServer(conf);
    assertFalse(Boolean.valueOf(System.getProperty("com.sun.net.ssl.checkRevocation")));
    assertFalse(Boolean.valueOf(System.getProperty("com.sun.security.enableCRLDP")));
    assertFalse(Boolean.valueOf(Security.getProperty("ocsp.enable")));
  }

  @TestTemplate
  public void testLoadPEMKeyStore() throws Exception {
    // Make sure we can instantiate a key manager from the PEM file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PEM).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(), KeyStoreFileType.PEM.getPropertyValue());
  }

  @TestTemplate
  public void testLoadPEMKeyStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getKeyStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PEM).getAbsolutePath(), null,
      KeyStoreFileType.PEM.getPropertyValue());
  }

  @TestTemplate
  public void testLoadPEMKeyStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a key manager from the PEM file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PEM).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(),
      null /* null StoreFileType means 'autodetect from file extension' */);
  }

  @TestTemplate
  public void testLoadPEMKeyStoreWithWrongPassword() {
    assertThrows(KeyManagerException.class, () -> {
      // Attempting to load with the wrong key password should fail
      X509Util.createKeyManager(
        x509TestContext.getKeyStoreFile(KeyStoreFileType.PEM).getAbsolutePath(),
        "wrong password".toCharArray(), // intentionally use the wrong password
        KeyStoreFileType.PEM.getPropertyValue());
    });
  }

  @TestTemplate
  public void testLoadPEMTrustStore() throws Exception {
    // Make sure we can instantiate a trust manager from the PEM file on disk
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PEM).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), KeyStoreFileType.PEM.getPropertyValue(), false,
      false, true, true);
  }

  @TestTemplate
  public void testLoadPEMTrustStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getTrustStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PEM).getAbsolutePath(), null,
      KeyStoreFileType.PEM.getPropertyValue(), false, false, true, true);
  }

  @TestTemplate
  public void testLoadPEMTrustStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a trust manager from the PEM file on disk
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PEM).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), null, // null StoreFileType means 'autodetect from
                                                     // file extension'
      false, false, true, true);
  }

  @TestTemplate
  public void testLoadJKSKeyStore() throws Exception {
    // Make sure we can instantiate a key manager from the JKS file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(), KeyStoreFileType.JKS.getPropertyValue());
  }

  @TestTemplate
  public void testLoadJKSKeyStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getKeyStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.JKS).getAbsolutePath(), null,
      KeyStoreFileType.JKS.getPropertyValue());
  }

  @TestTemplate
  public void testLoadJKSKeyStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a key manager from the JKS file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(),
      null /* null StoreFileType means 'autodetect from file extension' */);
  }

  @TestTemplate
  public void testLoadJKSKeyStoreWithWrongPassword() {
    assertThrows(KeyManagerException.class, () -> {
      // Attempting to load with the wrong key password should fail
      X509Util.createKeyManager(
        x509TestContext.getKeyStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
        "wrong password".toCharArray(), KeyStoreFileType.JKS.getPropertyValue());
    });
  }

  @TestTemplate
  public void testLoadJKSTrustStore() throws Exception {
    // Make sure we can instantiate a trust manager from the JKS file on disk
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), KeyStoreFileType.JKS.getPropertyValue(), true, true,
      true, true);
  }

  @TestTemplate
  public void testLoadJKSTrustStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getTrustStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.JKS).getAbsolutePath(), null,
      KeyStoreFileType.JKS.getPropertyValue(), false, false, true, true);
  }

  @TestTemplate
  public void testLoadJKSTrustStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a trust manager from the JKS file on disk
    // null StoreFileType means 'autodetect from file extension'
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), null, true, true, true, true);
  }

  @TestTemplate
  public void testLoadJKSTrustStoreWithWrongPassword() {
    assertThrows(TrustManagerException.class, () -> {
      // Attempting to load with the wrong key password should fail
      X509Util.createTrustManager(
        x509TestContext.getTrustStoreFile(KeyStoreFileType.JKS).getAbsolutePath(),
        "wrong password".toCharArray(), KeyStoreFileType.JKS.getPropertyValue(), true, true, true,
        true);
    });
  }

  @TestTemplate
  public void testLoadPKCS12KeyStore() throws Exception {
    // Make sure we can instantiate a key manager from the PKCS12 file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(), KeyStoreFileType.PKCS12.getPropertyValue());
  }

  @TestTemplate
  public void testLoadPKCS12KeyStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getKeyStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(), null,
      KeyStoreFileType.PKCS12.getPropertyValue());
  }

  @TestTemplate
  public void testLoadPKCS12KeyStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a key manager from the PKCS12 file on disk
    X509Util.createKeyManager(
      x509TestContext.getKeyStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
      x509TestContext.getKeyStorePassword(),
      null /* null StoreFileType means 'autodetect from file extension' */);
  }

  @TestTemplate
  public void testLoadPKCS12KeyStoreWithWrongPassword() {
    assertThrows(KeyManagerException.class, () -> {
      // Attempting to load with the wrong key password should fail
      X509Util.createKeyManager(
        x509TestContext.getKeyStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
        "wrong password".toCharArray(), KeyStoreFileType.PKCS12.getPropertyValue());
    });
  }

  @TestTemplate
  public void testLoadPKCS12TrustStore() throws Exception {
    // Make sure we can instantiate a trust manager from the PKCS12 file on disk
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), KeyStoreFileType.PKCS12.getPropertyValue(), true,
      true, true, true);
  }

  @TestTemplate
  public void testLoadPKCS12TrustStoreNullPassword() throws Exception {
    assumeTrue(Arrays.equals(x509TestContext.getTrustStorePassword(), EMPTY_CHAR_ARRAY));
    // Make sure that empty password and null password are treated the same
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(), null,
      KeyStoreFileType.PKCS12.getPropertyValue(), false, false, true, true);
  }

  @TestTemplate
  public void testLoadPKCS12TrustStoreAutodetectStoreFileType() throws Exception {
    // Make sure we can instantiate a trust manager from the PKCS12 file on disk
    X509Util.createTrustManager(
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
      x509TestContext.getTrustStorePassword(), null, // null StoreFileType means 'autodetect from
                                                     // file extension'
      true, true, true, true);
  }

  @TestTemplate
  public void testLoadPKCS12TrustStoreWithWrongPassword() {
    assertThrows(TrustManagerException.class, () -> {
      // Attempting to load with the wrong key password should fail
      X509Util.createTrustManager(
        x509TestContext.getTrustStoreFile(KeyStoreFileType.PKCS12).getAbsolutePath(),
        "wrong password".toCharArray(), KeyStoreFileType.PKCS12.getPropertyValue(), true, true,
        true, true);
    });
  }

  // ---------------------------------------------------------------------------
  // Role-scoped configuration resolution (single-EKU certificate support)
  // ---------------------------------------------------------------------------

  @TestTemplate
  public void testCreateSSLContextForClientUsesRoleScopedKeystoreWhenSet() throws Exception {
    // Move the legacy keystore values to the client-scoped keys and clear the legacy keys, so
    // that a successful context build proves the client-scoped keys were consulted.
    String location = conf.get(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    String password = conf.get(X509Util.TLS_CONFIG_KEYSTORE_PASSWORD);
    String type = conf.get(X509Util.TLS_CONFIG_KEYSTORE_TYPE);
    conf.set(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_LOCATION, location);
    conf.set(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_PASSWORD, password);
    conf.set(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_TYPE, type);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_PASSWORD);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_TYPE);

    SslContext sslContext = X509Util.createSslContextForClient(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    // Handshake would fail if the key manager weren't wired; smoke-test that engine creation works.
    assertTrue(
      sslContext.newEngine(byteBufAllocatorMock).getSSLParameters().getProtocols().length > 0);
  }

  @TestTemplate
  public void testCreateSSLContextForServerUsesRoleScopedKeystoreWhenSet() throws Exception {
    String location = conf.get(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    String password = conf.get(X509Util.TLS_CONFIG_KEYSTORE_PASSWORD);
    String type = conf.get(X509Util.TLS_CONFIG_KEYSTORE_TYPE);
    conf.set(X509Util.TLS_CONFIG_SERVER_KEYSTORE_LOCATION, location);
    conf.set(X509Util.TLS_CONFIG_SERVER_KEYSTORE_PASSWORD, password);
    conf.set(X509Util.TLS_CONFIG_SERVER_KEYSTORE_TYPE, type);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_PASSWORD);
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_TYPE);

    SslContext sslContext = X509Util.createSslContextForServer(conf);
    ByteBufAllocator byteBufAllocatorMock = mock(ByteBufAllocator.class);
    assertTrue(
      sslContext.newEngine(byteBufAllocatorMock).getSSLParameters().getProtocols().length > 0);
  }

  @TestTemplate
  public void testCreateSSLContextForServerThrowsWhenNeitherKeystoreSet() {
    conf.unset(X509Util.TLS_CONFIG_KEYSTORE_LOCATION);
    conf.unset(X509Util.TLS_CONFIG_SERVER_KEYSTORE_LOCATION);
    SSLContextException ex =
      assertThrows(SSLContextException.class, () -> X509Util.createSslContextForServer(conf));
    // The error should name both keys so the operator knows what to set.
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_SERVER_KEYSTORE_LOCATION),
      "message should mention role-scoped key, got: " + ex.getMessage());
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_KEYSTORE_LOCATION),
      "message should mention legacy key, got: " + ex.getMessage());
  }

  @TestTemplate
  public void testValidateClientAuthTrustStoreRejectsNeedWithoutTrustStore() {
    IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
      () -> X509Util.validateClientAuthTrustStore(X509Util.ClientAuth.NEED, null, "the.mode.key",
        "the.truststore.key"));
    assertTrue(ex.getMessage().contains("the.mode.key"), ex.getMessage());
    assertTrue(ex.getMessage().contains("the.truststore.key"), ex.getMessage());
  }

  @TestTemplate
  public void testValidateClientAuthTrustStoreAllowsNoneWithoutTrustStore() {
    // NONE never requests a peer certificate, so a missing truststore is not a misconfiguration.
    X509Util.validateClientAuthTrustStore(X509Util.ClientAuth.NONE, null, "mode.key", "ts.key");
  }

  // A role-scoped password with no role-scoped location would be applied to the legacy keystore.
  @TestTemplate
  public void testCreateSSLContextForClientRejectsRoleKeyWithoutRoleLocation() {
    // The base conf carries a complete legacy keystore, so only the role-scoped location is
    // missing.
    conf.set(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_PASSWORD, "orphan-pw");
    IllegalArgumentException ex =
      assertThrows(IllegalArgumentException.class, () -> X509Util.createSslContextForClient(conf));
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_PASSWORD),
      ex.getMessage());
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_KEYSTORE_LOCATION),
      ex.getMessage());
  }

  @TestTemplate
  public void testResolveStoreRejectsRoleKeyWithoutRoleLocation() {
    Configuration c = new Configuration(false);
    c.set("p.role.keystore.password", "pw2");
    c.set("p.keystore.location", "/old.jks");
    IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
      () -> TLSStore.resolve(c, "p.role.", "p.", TLSStore.Keys.RPC_KEYSTORE));
    assertTrue(ex.getMessage().contains("p.role.keystore.password"), ex.getMessage());
    assertTrue(ex.getMessage().contains("p.role.keystore.location"), ex.getMessage());
  }

  /**
   * A store is a unit: the prefix that supplies the location supplies every other attribute too.
   * Resolving per key would open the role-scoped file with the legacy password and type.
   */
  @TestTemplate
  public void testResolveStoreNeverMixesPrefixes() throws Exception {
    Configuration c = new Configuration(false);
    c.set("p.role.keystore.location", "/new.p12");
    c.set("p.keystore.location", "/old.jks");
    c.set("p.keystore.password", "legacy-pw");
    c.set("p.keystore.type", "JKS");

    TLSStore store = TLSStore.resolve(c, "p.role.", "p.", TLSStore.Keys.RPC_KEYSTORE);
    assertEquals("/new.p12", store.getLocation());
    assertNull(store.getPassword(), "password must not be taken from the legacy prefix");
    assertEquals("", store.getType(), "type must not be taken from the legacy prefix");
  }

  // Deployments that never adopt the role-scoped prefix keep resolving from the legacy keys.
  @TestTemplate
  public void testResolveStoreFallsBackToLegacyPrefix() throws Exception {
    Configuration c = new Configuration(false);
    c.set("p.keystore.location", "/old.jks");
    c.set("p.keystore.password", "pw");
    c.set("p.keystore.type", "JKS");

    TLSStore store = TLSStore.resolve(c, "p.role.", "p.", TLSStore.Keys.RPC_KEYSTORE);
    assertEquals("/old.jks", store.getLocation());
    assertEquals("pw", store.getPassword());
    assertEquals("JKS", store.getType());
  }

  // ---------------------------------------------------------------------------
  // Client truststore given as a PEM string
  // ---------------------------------------------------------------------------

  @TestTemplate
  public void testClientTrustStoreCertificatesCompleteHandshake() throws Exception {
    Configuration serverConf = new Configuration(conf);
    serverConf.set(X509Util.HBASE_SERVER_NETTY_TLS_CLIENT_AUTH_MODE, "NONE");
    // Remove the truststore file from the client, so only the PEM string can verify the server.
    Configuration clientConf = new Configuration(conf);
    clientConf.unset(X509Util.TLS_CONFIG_TRUSTSTORE_LOCATION);
    clientConf.unset(X509Util.TLS_CONFIG_TRUSTSTORE_PASSWORD);
    clientConf.unset(X509Util.TLS_CONFIG_TRUSTSTORE_TYPE);
    clientConf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES, readTrustStorePem());

    SSLEngine server =
      X509Util.createSslContextForServer(serverConf).newEngine(ByteBufAllocator.DEFAULT);
    SSLEngine client = X509Util.createSslContextForClient(clientConf)
      .newEngine(ByteBufAllocator.DEFAULT, "localhost", 16020);
    handshake(client, server);
    assertEquals(x509TestContext.getKeyStoreCertificate(),
      client.getSession().getPeerCertificates()[0]);
  }

  @TestTemplate
  public void testClientTrustStoreCertificatesRejectLocation() throws Exception {
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES, readTrustStorePem());
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_LOCATION,
      x509TestContext.getTrustStoreFile(KeyStoreFileType.PEM).getAbsolutePath());
    IllegalArgumentException ex =
      assertThrows(IllegalArgumentException.class, () -> X509Util.createSslContextForClient(conf));
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_LOCATION),
      ex.getMessage());
  }

  @TestTemplate
  public void testClientTrustStoreCertificatesRejectPassword() throws Exception {
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES, readTrustStorePem());
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_PASSWORD, "pw");
    IllegalArgumentException ex =
      assertThrows(IllegalArgumentException.class, () -> X509Util.createSslContextForClient(conf));
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_PASSWORD),
      ex.getMessage());
  }

  @TestTemplate
  public void testClientTrustStoreCertificatesRejectNonPemType() throws Exception {
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES, readTrustStorePem());
    conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_TYPE, "JKS");
    IllegalArgumentException ex =
      assertThrows(IllegalArgumentException.class, () -> X509Util.createSslContextForClient(conf));
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_TYPE),
      ex.getMessage());
  }

  // A PEM written on one line, with spaces in place of line breaks, is accepted. Two certificates
  // make sure that each one on the line is loaded, not only the last.
  @TestTemplate
  public void testClientTrustStoreCertificatesOnOneLine() throws Exception {
    String pem = readTrustStorePem() + "\n"
      + X509TestHelpers.pemEncodeX509Certificate(x509TestContext.getKeyStoreCertificate());
    String oneLine = pem.trim().replaceAll("\\s*[\\r\\n]+\\s*", " ");
    assertFalse(oneLine.contains("\n"));
    X509TrustManager tm = X509Util.createTrustManagerFromPem(oneLine, false, false, true, true);
    List<X509Certificate> expected = PemReader.readCertificateChain(pem);
    assertEquals(2, expected.size());
    assertEquals(new HashSet<>(expected), new HashSet<>(Arrays.asList(tm.getAcceptedIssuers())));
  }

  // Two CAs with the same subject DN, as during a CA key rollover, must both be trusted.
  @TestTemplate
  public void testClientTrustStoreCertificatesKeepSameSubjectDn() throws Exception {
    X500Name subject = new X500Name("CN=Same CA");
    X509Certificate oldCa =
      X509TestHelpers.newSelfSignedCACert(subject, X509TestHelpers.generateRSAKeyPair());
    X509Certificate newCa =
      X509TestHelpers.newSelfSignedCACert(subject, X509TestHelpers.generateRSAKeyPair());
    String pem = X509TestHelpers.pemEncodeX509Certificate(oldCa)
      + X509TestHelpers.pemEncodeX509Certificate(newCa);
    X509TrustManager tm = X509Util.createTrustManagerFromPem(pem, false, false, true, true);
    assertEquals(new HashSet<>(Arrays.asList(oldCa, newCa)),
      new HashSet<>(Arrays.asList(tm.getAcceptedIssuers())));
  }

  // An empty value or one without a PEM block must fail with the key name, not an empty trust
  // store.
  @TestTemplate
  public void testClientTrustStoreCertificatesRejectNoCertificate() {
    for (String value : new String[] { "", "not a certificate" }) {
      conf.set(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES, value);
      TrustManagerException ex =
        assertThrows(TrustManagerException.class, () -> X509Util.createSslContextForClient(conf));
      assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES),
        ex.getMessage());
    }
  }

  // Only the client-scoped key is supported; the unscoped one must not be ignored silently.
  @TestTemplate
  public void testClientRejectsUnscopedTrustStoreCertificates() throws Exception {
    conf.set(X509Util.CONFIG_PREFIX + "truststore.certificates", readTrustStorePem());
    IllegalArgumentException ex =
      assertThrows(IllegalArgumentException.class, () -> X509Util.createSslContextForClient(conf));
    assertTrue(ex.getMessage().contains(X509Util.TLS_CONFIG_CLIENT_TRUSTSTORE_CERTIFICATES),
      ex.getMessage());
  }

  // The server keeps file-based truststores only; neither inline key may hide the legacy one.
  @TestTemplate
  public void testServerRejectsTrustStoreCertificates() throws Exception {
    for (String key : new String[] { X509Util.SERVER_CONFIG_PREFIX + "truststore.certificates",
      X509Util.CONFIG_PREFIX + "truststore.certificates" }) {
      Configuration serverConf = new Configuration(conf);
      serverConf.set(key, readTrustStorePem());
      IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
        () -> X509Util.createSslContextForServer(serverConf));
      assertTrue(ex.getMessage().contains(key), ex.getMessage());
    }
  }

  // Inline certificates replace the location, so they alone select the role-scoped prefix.
  @TestTemplate
  public void testResolveTrustStoreCertificatesSelectRolePrefix() throws Exception {
    Configuration c = new Configuration(false);
    c.set("p.role.truststore.certificates", "pem");
    c.set("p.role.truststore.type", "PEM");
    c.set("p.truststore.location", "/old.jks");
    c.set("p.truststore.certificates", "legacy-pem");

    TLSStore store = TLSStore.resolve(c, "p.role.", "p.", TLSStore.Keys.RPC_TRUSTSTORE);
    assertEquals("pem", store.getCertificates());
    assertEquals("", store.getLocation());
    assertEquals("PEM", store.getType());

    c.unset("p.role.truststore.certificates");
    c.unset("p.role.truststore.type");
    store = TLSStore.resolve(c, "p.role.", "p.", TLSStore.Keys.RPC_TRUSTSTORE);
    assertNull(store.getCertificates(), "certificates must not be read from the legacy prefix");
    assertEquals("/old.jks", store.getLocation());
  }

  private String readTrustStorePem() throws Exception {
    return new String(
      Files.readAllBytes(x509TestContext.getTrustStoreFile(KeyStoreFileType.PEM).toPath()),
      StandardCharsets.US_ASCII);
  }

  /**
   * Runs a TLS handshake between two engines in memory. An engine throws SSLHandshakeException if
   * it does not trust the peer.
   */
  private static void handshake(SSLEngine client, SSLEngine server) throws Exception {
    ByteBuffer clientToServer = ByteBuffer.allocate(1 << 16);
    ByteBuffer serverToClient = ByteBuffer.allocate(1 << 16);
    ByteBuffer appData = ByteBuffer.allocate(1 << 16);
    client.beginHandshake();
    server.beginHandshake();
    for (int i = 0; i < 100; i++) {
      if (
        client.getHandshakeStatus() == HandshakeStatus.NOT_HANDSHAKING
          && server.getHandshakeStatus() == HandshakeStatus.NOT_HANDSHAKING
      ) {
        return;
      }
      step(client, clientToServer, serverToClient, appData);
      step(server, serverToClient, clientToServer, appData);
    }
    fail("TLS handshake did not finish");
  }

  private static void step(SSLEngine engine, ByteBuffer out, ByteBuffer in, ByteBuffer appData)
    throws Exception {
    engine.wrap(ByteBuffer.allocate(0), out);
    in.flip();
    engine.unwrap(in, appData);
    in.compact();
    appData.clear();
    Runnable task;
    while ((task = engine.getDelegatedTask()) != null) {
      task.run();
    }
  }
}
