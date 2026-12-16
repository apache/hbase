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

import static org.apache.hadoop.hbase.ipc.TestProtobufRpcServiceImpl.SERVICE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.MetricsConnection;
import org.apache.hadoop.hbase.ipc.RpcServer.BlockingServiceAndInterface;
import org.apache.hadoop.hbase.security.AuthMethod;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RPCTests;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.collect.Lists;

import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestProtos.EmptyRequestProto;
import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestProtos.EmptyResponseProto;
import org.apache.hadoop.hbase.shaded.ipc.protobuf.generated.TestRpcServiceProtos.TestProtobufRpcProto;
import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ConnectionHeader;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.RequestHeader;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ResponseHeader;

/**
 * Tests connection limits enforced by {@link NettyRpcServer}, including stalled and partial
 * handshakes.
 */
@Tag(RPCTests.TAG)
@Tag(MediumTests.TAG)
public class TestRpcServerConnectionSetupLimits {

  private static final int READ_TIMEOUT_MS = 15000;

  private RpcServer server;

  private Socket socket;

  @AfterEach
  public void tearDown() throws IOException {
    if (socket != null) {
      socket.close();
    }
    if (server != null) {
      server.stop();
    }
  }

  private void startServer(Configuration conf) throws IOException {
    conf.set(RpcServerFactory.CUSTOM_RPC_SERVER_IMPL_CONF_KEY, NettyRpcServer.class.getName());
    server = RpcServerFactory.createRpcServer(null, "testRpcServer",
      Lists.newArrayList(new BlockingServiceAndInterface(SERVICE, null)),
      new InetSocketAddress("localhost", 0), conf, new FifoRpcScheduler(conf, 1));
    server.start();
    socket = new Socket("localhost", server.getListenerAddress().getPort());
    socket.setSoTimeout(READ_TIMEOUT_MS);
  }

  private static byte[] preamble(AuthMethod authMethod) {
    int rpcHeaderLen = HConstants.RPC_HEADER.length;
    byte[] preamble = new byte[rpcHeaderLen + 2];
    System.arraycopy(HConstants.RPC_HEADER, 0, preamble, 0, rpcHeaderLen);
    preamble[rpcHeaderLen] = HConstants.RPC_CURRENT_VERSION;
    preamble[rpcHeaderLen + 1] = authMethod.code;
    return preamble;
  }

  /**
   * Drains the socket until EOF or reset, failing if the server does not close it before the read
   * timeout expires.
   */
  private void assertClosedByServer() throws IOException {
    InputStream in = socket.getInputStream();
    byte[] buf = new byte[4096];
    try {
      while (in.read(buf) >= 0) {
        // Drain any error payload sent before the close.
      }
    } catch (SocketTimeoutException e) {
      fail("Server did not close the connection in " + READ_TIMEOUT_MS + " ms");
    } catch (SocketException e) {
      // Connection reset also satisfies the expected server side close.
    }
  }

  /**
   * Reads a single length prefixed response frame and parses its header, returning null if the
   * server closes the connection first.
   */
  private ResponseHeader readResponseHeader(DataInputStream in) throws IOException {
    int size;
    try {
      size = in.readInt();
    } catch (EOFException | SocketException e) {
      return null;
    }
    byte[] frame = new byte[size];
    in.readFully(frame);
    return ResponseHeader.parseDelimitedFrom(new ByteArrayInputStream(frame));
  }

  @Test
  public void testSilentConnectionClosedAfterSetupTimeout() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(NettyRpcServer.CONNECTION_SETUP_TIMEOUT_KEY, 1000);
    startServer(conf);
    assertClosedByServer();
  }

  @Test
  public void testIncompleteSetupClosedAfterSetupTimeout() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(NettyRpcServer.CONNECTION_SETUP_TIMEOUT_KEY, 1000);
    startServer(conf);
    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
    out.write(preamble(AuthMethod.SIMPLE));
    // Advertise a 100-byte connection header and stall partway through it.
    out.writeInt(100);
    out.write(new byte[10]);
    out.flush();
    assertClosedByServer();
  }

  @Test
  public void testCompletedSetupNotAffectedBySetupTimeout() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(NettyRpcServer.CONNECTION_SETUP_TIMEOUT_KEY, 1000);
    startServer(conf);
    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
    out.write(preamble(AuthMethod.SIMPLE));
    ConnectionHeader header =
      ConnectionHeader.newBuilder().setServiceName(TestProtobufRpcProto.getDescriptor().getName())
        .setVersionInfo(ProtobufUtil.getVersionInfo()).build();
    out.writeInt(header.getSerializedSize());
    header.writeTo(out);
    out.flush();

    // Allow the setup deadline to elapse and verify the established connection remains usable.
    Thread.sleep(3000);

    int callId = 10;
    Call call = new Call(callId, TestProtobufRpcProto.getDescriptor().findMethodByName("ping"),
      EmptyRequestProto.getDefaultInstance(), null, EmptyResponseProto.getDefaultInstance(), 1000,
      HConstants.NORMAL_QOS, null, null, MetricsConnection.newCallStats());
    RequestHeader requestHeader = IPCUtil.buildRequestHeader(call, null);
    out.writeInt(IPCUtil.getTotalSizeWhenWrittenDelimited(requestHeader, call.param));
    requestHeader.writeDelimitedTo(out);
    call.param.writeDelimitedTo(out);
    out.flush();

    DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
    ResponseHeader responseHeader = readResponseHeader(in);
    assertFalse(responseHeader == null, "Server closed a connection that completed the setup");
    assertEquals(callId, responseHeader.getCallId());
    assertFalse(responseHeader.hasException());
  }
}
