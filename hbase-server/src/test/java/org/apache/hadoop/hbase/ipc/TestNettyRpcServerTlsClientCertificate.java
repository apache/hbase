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
package org.apache.hadoop.hbase.ipc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.Security;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseCommonTestingUtil;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.coprocessor.CoprocessorHost;
import org.apache.hadoop.hbase.coprocessor.ObserverContext;
import org.apache.hadoop.hbase.coprocessor.RpcCoprocessor;
import org.apache.hadoop.hbase.coprocessor.RpcCoprocessorEnvironment;
import org.apache.hadoop.hbase.coprocessor.RpcObserver;
import org.apache.hadoop.hbase.io.crypto.tls.KeyStoreFileType;
import org.apache.hadoop.hbase.io.crypto.tls.X509KeyType;
import org.apache.hadoop.hbase.io.crypto.tls.X509TestContext;
import org.apache.hadoop.hbase.io.crypto.tls.X509TestContextProvider;
import org.apache.hadoop.hbase.io.crypto.tls.X509Util;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RPCTests;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.provider.Arguments;

import org.apache.hbase.thirdparty.com.google.common.collect.Lists;
import org.apache.hbase.thirdparty.com.google.common.io.Closeables;
import org.apache.hbase.thirdparty.com.google.protobuf.BlockingService;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcController;
import org.apache.hbase.thirdparty.io.netty.channel.Channel;
import org.apache.hbase.thirdparty.io.netty.handler.ssl.SslHandler;

import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestProtos.EchoRequestProto;
import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestProtos.EchoResponseProto;
import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestRpcServiceProtos.TestProtobufRpcProto;
import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestRpcServiceProtos.TestProtobufRpcProto.BlockingInterface;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos;

/**
 * Verifies consistent SslHandler initialization in NettyRpcServer for both TLS-only and dual-mode
 * configurations, confirming that the client certificate chain is exposed to RPC observers and
 * call contexts and that the configured TLS wrap data size is applied.
 */
@Tag(RPCTests.TAG)
@Tag(MediumTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: supportPlaintext={0}")
public class TestNettyRpcServerTlsClientCertificate {

  private static final int WRAP_SIZE = 12345;

  private static HBaseCommonTestingUtil UTIL;

  private static X509TestContextProvider PROVIDER;

  private static final AtomicReference<X509Certificate[]> OBSERVED_CHAIN = new AtomicReference<>();

  private final boolean supportPlaintext;

  private X509TestContext x509TestContext;

  private NettyRpcServer rpcServer;

  private RpcClient rpcClient;

  public static Stream<Arguments> parameters() {
    return Stream.of(Arguments.of(false), Arguments.of(true));
  }

  public TestNettyRpcServerTlsClientCertificate(boolean supportPlaintext) {
    this.supportPlaintext = supportPlaintext;
  }

  /** Captures the client certificate chain delivered during connection authorization. */
  public static class CertificateRecordingObserver implements RpcCoprocessor, RpcObserver {

    @Override
    public Optional<RpcObserver> getRpcObserver() {
      return Optional.of(this);
    }

    @Override
    public void preAuthorizeConnection(ObserverContext<RpcCoprocessorEnvironment> ctx,
      RPCProtos.ConnectionHeader connectionHeader, InetAddress remoteAddr) {
    }

    @Override
    public void postAuthorizeConnection(ObserverContext<RpcCoprocessorEnvironment> ctx,
      String userName, X509Certificate[] clientCertificateChain) {
      OBSERVED_CHAIN.set(clientCertificateChain);
    }
  }

  /** Echoes the client certificate subject principal from the active RPC call context. */
  private static final class CertificateEchoService extends TestProtobufRpcServiceImpl {

    @Override
    public EchoResponseProto echo(RpcController controller, EchoRequestProto request) {
      String subject = RpcServer.getCurrentCall().flatMap(RpcCallContext::getClientCertificateChain)
        .filter(chain -> chain.length > 0)
        .map(chain -> chain[0].getSubjectX500Principal().getName()).orElse("");
      return EchoResponseProto.newBuilder().setMessage(subject).build();
    }
  }

  @BeforeAll
  public static void setUpBeforeClass() throws IOException {
    UTIL = new HBaseCommonTestingUtil();
    Security.addProvider(new BouncyCastleProvider());
    File dir = new File(
      UTIL.getDataTestDir(TestNettyRpcServerTlsClientCertificate.class.getSimpleName()).toString())
      .getCanonicalFile();
    FileUtils.forceMkdir(dir);
    Configuration conf = UTIL.getConfiguration();
    conf.setBoolean(X509Util.HBASE_SERVER_NETTY_TLS_ENABLED, true);
    conf.setBoolean(X509Util.HBASE_CLIENT_NETTY_TLS_ENABLED, true);
    PROVIDER = new X509TestContextProvider(conf, dir);
  }

  @AfterAll
  public static void tearDownAfterClass() {
    Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME);
    UTIL.cleanupTestDir();
  }

  @BeforeEach
  public void setUp() throws Exception {
    OBSERVED_CHAIN.set(null);
    x509TestContext = PROVIDER.get(X509KeyType.RSA, X509KeyType.RSA, "".toCharArray());
    x509TestContext.setConfigurations(KeyStoreFileType.JKS, KeyStoreFileType.JKS);

    Configuration serverConf = new Configuration(UTIL.getConfiguration());
    serverConf.setBoolean(X509Util.HBASE_SERVER_NETTY_TLS_SUPPORTPLAINTEXT, supportPlaintext);
    serverConf.set(X509Util.HBASE_SERVER_NETTY_TLS_CLIENT_AUTH_MODE,
      X509Util.ClientAuth.NEED.name());
    serverConf.setInt(X509Util.HBASE_SERVER_NETTY_TLS_WRAP_SIZE, WRAP_SIZE);
    serverConf.set(CoprocessorHost.RPC_COPROCESSOR_CONF_KEY,
      CertificateRecordingObserver.class.getName());
    Configuration clientConf = new Configuration(UTIL.getConfiguration());

    BlockingService service =
      TestProtobufRpcProto.newReflectiveBlockingService(new CertificateEchoService());
    rpcServer = new NettyRpcServer(null, "testRpcServer",
      Lists.newArrayList(new RpcServer.BlockingServiceAndInterface(service, null)),
      new InetSocketAddress("localhost", 0), serverConf, new FifoRpcScheduler(serverConf, 1), true);
    rpcServer.start();
    rpcClient = new NettyRpcClient(clientConf);
  }

  @AfterEach
  public void tearDown() throws IOException {
    if (rpcServer != null) {
      rpcServer.stop();
    }
    Closeables.close(rpcClient, true);
    x509TestContext.clearConfigurations();
  }

  @TestTemplate
  public void testClientCertificateChainAndWrapSize() throws Exception {
    BlockingInterface stub =
      TestProtobufRpcServiceImpl.newBlockingStub(rpcClient, rpcServer.getListenerAddress());
    EchoResponseProto response =
      stub.echo(null, EchoRequestProto.newBuilder().setMessage("hello").build());

    X509Certificate clientCert = x509TestContext.getKeyStoreCertificate();
    assertEquals(clientCert.getSubjectX500Principal().getName(), response.getMessage(),
      "RPC call must see the client certificate");

    X509Certificate[] observedChain = OBSERVED_CHAIN.get();
    assertNotNull(observedChain, "RPC observer must see the client certificate chain");
    assertEquals(clientCert, observedChain[0]);

    List<SslHandler> sslHandlers = Lists.newArrayList();
    for (Channel channel : rpcServer.allChannels) {
      SslHandler sslHandler = channel.pipeline().get(SslHandler.class);
      if (sslHandler != null) {
        sslHandlers.add(sslHandler);
      }
    }
    assertEquals(1, sslHandlers.size());
    Field wrapDataSize = SslHandler.class.getDeclaredField("wrapDataSize");
    wrapDataSize.setAccessible(true);
    assertEquals(WRAP_SIZE, wrapDataSize.getInt(sslHandlers.get(0)));
  }
}
