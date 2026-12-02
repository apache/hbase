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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.InetAddress;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hbase.ExtendedCellScanner;
import org.apache.hadoop.hbase.codec.KeyValueCodec;
import org.apache.hadoop.hbase.ipc.RpcServer.CallCleanup;
import org.apache.hadoop.hbase.testclassification.RPCTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.io.compress.DefaultCodec;
import org.apache.hadoop.io.compress.GzipCodec;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.BlockingService;
import org.apache.hbase.thirdparty.com.google.protobuf.Descriptors.MethodDescriptor;
import org.apache.hbase.thirdparty.com.google.protobuf.Message;

import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ConnectionHeader;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.RequestHeader;

/**
 * Tests cell block codec and compressor resolution in {@link ServerRpcConnection}, ensuring client
 * named classes are type checked before initialization and failures map to fatal codec exceptions.
 */
@Tag(RPCTests.TAG)
@Tag(SmallTests.TAG)
public class TestServerRpcConnectionCellBlockCodecs {

  /** Tracks static initializer and constructor invocations across the test fixtures below. */
  static final AtomicInteger INITIALIZED = new AtomicInteger();
  static final AtomicInteger CONSTRUCTED = new AtomicInteger();

  /** Unrelated class used to verify codec type checks precede class initialization. */
  public static class NotACodec {
    static {
      INITIALIZED.incrementAndGet();
    }

    public NotACodec() {
      CONSTRUCTED.incrementAndGet();
    }
  }

  /** Unrelated class used to verify compressor type checks precede class initialization. */
  public static class NotACompressor {
    static {
      INITIALIZED.incrementAndGet();
    }

    public NotACompressor() {
      CONSTRUCTED.incrementAndGet();
    }
  }

  /** Non-codec class with a failing static initializer. Type check must reject it first. */
  public static class FailingInitializer {
    static {
      fail();
    }
  }

  /** Codec fixture whose static initializer throws to exercise LinkageError handling. */
  public static class FailingInitializerCodec extends KeyValueCodec {
    static {
      fail();
    }
  }

  /** Compressor fixture whose static initializer throws to exercise LinkageError handling. */
  public static class FailingInitializerCompressor extends DefaultCodec {
    static {
      fail();
    }
  }

  /** Custom codec simulating an operator deployed implementation on the server classpath. */
  public static class CustomCodec extends KeyValueCodec {
  }

  /** Custom compressor simulating an operator deployed implementation on the server classpath. */
  public static class CustomCompressor extends DefaultCodec {
  }

  static void fail() {
    throw new IllegalStateException("static initializer fails");
  }

  private static final class TestConnection extends ServerRpcConnection {

    TestConnection(String codecClass, String compressorClass) {
      super(null);
      ConnectionHeader.Builder builder = ConnectionHeader.newBuilder().setServiceName("test");
      if (codecClass != null) {
        builder.setCellBlockCodecClass(codecClass);
      }
      if (compressorClass != null) {
        builder.setCellBlockCompressorClass(compressorClass);
      }
      this.connectionHeader = builder.build();
    }

    @Override
    protected void doRespond(RpcResponse resp) throws IOException {
    }

    @Override
    public boolean isConnectionOpen() {
      return true;
    }

    @Override
    public ServerCall<?> createCall(int id, BlockingService service, MethodDescriptor md,
      RequestHeader header, Message param, ExtendedCellScanner cellScanner, long size,
      InetAddress remoteAddress, int timeout, CallCleanup reqCleanup) {
      return null;
    }

    @Override
    public void close() {
    }
  }

  @Test
  public void testNoCodec() throws Exception {
    TestConnection conn = new TestConnection(null, null);
    conn.setupCellBlockCodecs();
    assertNull(conn.codec);
    assertNull(conn.compressionCodec);

    conn = new TestConnection("", GzipCodec.class.getName());
    conn.setupCellBlockCodecs();
    assertNull(conn.codec);
    assertNull(conn.compressionCodec);
  }

  @Test
  public void testStandardCodecAndCompressor() throws Exception {
    TestConnection conn =
      new TestConnection(KeyValueCodec.class.getName(), GzipCodec.class.getName());
    conn.setupCellBlockCodecs();
    assertInstanceOf(KeyValueCodec.class, conn.codec);
    assertInstanceOf(GzipCodec.class, conn.compressionCodec);
  }

  @Test
  public void testCustomCodecAndCompressor() throws Exception {
    TestConnection conn =
      new TestConnection(CustomCodec.class.getName(), CustomCompressor.class.getName());
    conn.setupCellBlockCodecs();
    assertInstanceOf(CustomCodec.class, conn.codec);
    assertInstanceOf(CustomCompressor.class, conn.compressionCodec);
  }

  @Test
  public void testUnknownClass() {
    TestConnection conn = new TestConnection("org.example.NoSuchCodec", null);
    assertThrows(UnsupportedCellCodecException.class, conn::setupCellBlockCodecs);

    TestConnection conn2 =
      new TestConnection(KeyValueCodec.class.getName(), "org.example.NoSuchCompressor");
    assertThrows(UnsupportedCompressionCodecException.class, conn2::setupCellBlockCodecs);
  }

  @Test
  public void testWrongTypeIsNotInitializedOrConstructed() {
    int initialized = INITIALIZED.get();
    int constructed = CONSTRUCTED.get();

    TestConnection conn = new TestConnection(NotACodec.class.getName(), null);
    assertThrows(UnsupportedCellCodecException.class, conn::setupCellBlockCodecs);
    assertNull(conn.codec);

    TestConnection conn2 =
      new TestConnection(KeyValueCodec.class.getName(), NotACompressor.class.getName());
    assertThrows(UnsupportedCompressionCodecException.class, conn2::setupCellBlockCodecs);
    assertNull(conn2.compressionCodec);

    // Reject swapped roles (a compressor named as a cell codec, or a cell codec as a compressor).
    TestConnection conn3 = new TestConnection(GzipCodec.class.getName(), null);
    assertThrows(UnsupportedCellCodecException.class, conn3::setupCellBlockCodecs);
    TestConnection conn4 =
      new TestConnection(KeyValueCodec.class.getName(), KeyValueCodec.class.getName());
    assertThrows(UnsupportedCompressionCodecException.class, conn4::setupCellBlockCodecs);

    assertEquals(initialized, INITIALIZED.get(), "static initializer ran");
    assertEquals(constructed, CONSTRUCTED.get(), "constructor ran");
  }

  @Test
  public void testFailingInitializerOfOtherType() {
    TestConnection conn = new TestConnection(FailingInitializer.class.getName(), null);
    UnsupportedCellCodecException e =
      assertThrows(UnsupportedCellCodecException.class, conn::setupCellBlockCodecs);
    assertInstanceOf(ClassCastException.class, e.getCause());
  }

  @Test
  public void testFailingInitializerOfCodecType() {
    TestConnection conn = new TestConnection(FailingInitializerCodec.class.getName(), null);
    UnsupportedCellCodecException e =
      assertThrows(UnsupportedCellCodecException.class, conn::setupCellBlockCodecs);
    assertInstanceOf(LinkageError.class, e.getCause());
    assertNull(conn.codec);

    TestConnection conn2 = new TestConnection(KeyValueCodec.class.getName(),
      FailingInitializerCompressor.class.getName());
    UnsupportedCompressionCodecException e2 =
      assertThrows(UnsupportedCompressionCodecException.class, conn2::setupCellBlockCodecs);
    assertInstanceOf(LinkageError.class, e2.getCause());
    assertNull(conn2.compressionCodec);
  }
}
