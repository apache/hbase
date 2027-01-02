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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.exceptions.RequestTooBigException;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RPCTests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.base.Strings;
import org.apache.hbase.thirdparty.com.google.common.collect.Lists;
import org.apache.hbase.thirdparty.io.netty.buffer.ByteBuf;
import org.apache.hbase.thirdparty.io.netty.buffer.ByteBufInputStream;
import org.apache.hbase.thirdparty.io.netty.buffer.Unpooled;
import org.apache.hbase.thirdparty.io.netty.channel.embedded.EmbeddedChannel;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ConnectionHeader;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.RequestHeader;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ResponseHeader;

/**
 * Verifies {@link NettyRpcFrameDecoder} handling of fragmented oversized request headers and
 * rejection of header sizes exceeding the frame length or configured request size limit.
 */
@Tag(RPCTests.TAG)
@Tag(MediumTests.TAG)
public class TestNettyRpcFrameDecoder {

  private static final int MAX_REQUEST_SIZE = 1024;

  private static final int CALL_ID = 42;

  private static NettyRpcServer SERVER;

  @BeforeAll
  public static void setUp() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setInt(RpcServer.MAX_REQUEST_SIZE, MAX_REQUEST_SIZE);
    SERVER = new NettyRpcServer(null, TestNettyRpcFrameDecoder.class.getSimpleName(),
      Lists.newArrayList(new RpcServer.BlockingServiceAndInterface(SERVICE, null)),
      new InetSocketAddress("localhost", 0), conf, new FifoRpcScheduler(conf, 1), true);
  }

  @AfterAll
  public static void tearDown() {
    if (SERVER != null) {
      SERVER.stop();
    }
  }

  /**
   * Embedded channel providing a remote socket address as required by
   * {@link NettyServerRpcConnection}.
   */
  private static final class InetEmbeddedChannel extends EmbeddedChannel {

    private static final InetSocketAddress REMOTE = new InetSocketAddress("127.0.0.1", 12345);

    @Override
    protected SocketAddress remoteAddress0() {
      return REMOTE;
    }
  }

  private static EmbeddedChannel newChannel() {
    EmbeddedChannel ch = new InetEmbeddedChannel();
    ch.pipeline().addLast(NettyRpcServerResponseEncoder.NAME,
      new NettyRpcServerResponseEncoder(SERVER.metrics));
    NettyServerRpcConnection conn = new NettyServerRpcConnection(SERVER, ch);
    conn.connectionHeader =
      ConnectionHeader.newBuilder().setVersionInfo(ProtobufUtil.getVersionInfo()).build();
    conn.connectionHeaderRead = true;
    conn.service = SERVICE;
    conn.setupHandler();
    return ch;
  }

  /**
   * Builds the prefix of an oversized frame (length prefix, two-byte header length varint, request
   * header exceeding 127 bytes, and trailing body bytes).
   */
  private static byte[] oversizedFramePrefix() throws IOException {
    RequestHeader header = RequestHeader.newBuilder().setCallId(CALL_ID)
      .setMethodName(Strings.repeat("m", 200)).setRequestParam(true).build();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    out.writeInt(MAX_REQUEST_SIZE * 4);
    header.writeDelimitedTo(out);
    out.write(new byte[16]);
    out.flush();
    return bytes.toByteArray();
  }

  /**
   * Feeds {@code data} into the channel split at the given offsets, stopping once the server closes
   * the channel.
   */
  private static void writeChunks(EmbeddedChannel ch, byte[] data, int... splits) {
    int start = 0;
    for (int i = 0; i <= splits.length && ch.isOpen(); i++) {
      int end = i < splits.length ? splits[i] : data.length;
      ch.writeInbound(Unpooled.wrappedBuffer(Arrays.copyOfRange(data, start, end)));
      start = end;
    }
    ch.runPendingTasks();
  }

  private static void assertTooBigResponse(EmbeddedChannel ch, String splitDesc)
    throws IOException {
    ByteBuf buf = ch.readOutbound();
    assertNotNull(buf, "no response for splits " + splitDesc);
    try {
      buf.readInt();
      ResponseHeader header = ResponseHeader.parseDelimitedFrom(new ByteBufInputStream(buf));
      assertEquals(CALL_ID, header.getCallId(), "wrong call id for splits " + splitDesc);
      assertTrue(header.hasException(), "no exception for splits " + splitDesc);
      assertEquals(RequestTooBigException.class.getName(),
        header.getException().getExceptionClassName(), "wrong exception for splits " + splitDesc);
    } finally {
      buf.release();
    }
    assertNull(ch.readOutbound(), "unexpected extra response for splits " + splitDesc);
    assertFalse(ch.isOpen(), "channel is still open for splits " + splitDesc);
  }

  @Test
  public void testTooBigRequestInOneRead() throws IOException {
    byte[] data = oversizedFramePrefix();
    EmbeddedChannel ch = newChannel();
    writeChunks(ch, data);
    assertTooBigResponse(ch, "[]");
  }

  /**
   * Exercises every two chunk split point across the frame length prefix, multibyte header length
   * varint, and request header payload.
   */
  @Test
  public void testTooBigRequestSplitInTwoReads() throws IOException {
    byte[] data = oversizedFramePrefix();
    int headerEnd = data.length - 16;
    for (int split = 1; split <= headerEnd; split++) {
      EmbeddedChannel ch = newChannel();
      writeChunks(ch, data, split);
      assertTooBigResponse(ch, "[" + split + "]");
    }
  }

  @Test
  public void testTooBigRequestOneByteAtATime() throws IOException {
    byte[] data = oversizedFramePrefix();
    List<Integer> splits = new ArrayList<>();
    for (int i = 1; i < data.length; i++) {
      splits.add(i);
    }
    EmbeddedChannel ch = newChannel();
    writeChunks(ch, data, splits.stream().mapToInt(Integer::intValue).toArray());
    assertTooBigResponse(ch, "one byte at a time");
  }

  /**
   * Encodes an oversized frame length prefix and header length varint without header payload bytes.
   */
  private static byte[] framePrefix(long frameLength, int headerSize) {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    for (int shift = 24; shift >= 0; shift -= 8) {
      bytes.write((int) (frameLength >>> shift));
    }
    int value = headerSize;
    while ((value & ~0x7f) != 0) {
      bytes.write((value & 0x7f) | 0x80);
      value >>>= 7;
    }
    bytes.write(value);
    return bytes.toByteArray();
  }

  /**
   * Verifies that an invalid header length closes the channel immediately on the first inbound
   * chunk with no response and releases the buffered bytes rather than waiting for more data.
   */
  private static void assertHeaderSizeRejected(long frameLength, int headerSize) {
    EmbeddedChannel ch = newChannel();
    byte[] prefix = framePrefix(frameLength, headerSize);
    ByteBuf first = Unpooled.wrappedBuffer(prefix, new byte[128]);
    ch.writeInbound(first);
    ch.runPendingTasks();
    int chunks = 0;
    for (; chunks < 4 && ch.isOpen(); chunks++) {
      ch.writeInbound(Unpooled.wrappedBuffer(new byte[128]));
      ch.runPendingTasks();
    }
    assertEquals(0, chunks, "channel accepted more data for headerSize " + headerSize);
    assertFalse(ch.isOpen(), "channel is still open for headerSize " + headerSize);
    assertNull(ch.readOutbound(), "unexpected response for headerSize " + headerSize);
    assertEquals(0, first.refCnt(), "decoder still holds data for headerSize " + headerSize);
  }

  @Test
  public void testTooBigRequestHeaderSizeOverMaxRequestSize() {
    assertHeaderSizeRejected(Integer.MAX_VALUE, Integer.MAX_VALUE - 16);
    assertHeaderSizeRejected(Integer.MAX_VALUE, MAX_REQUEST_SIZE + 1);
  }

  @Test
  public void testTooBigRequestHeaderSizeOverFrameLength() {
    // Header size is within MAX_REQUEST_SIZE, but the varint plus header exceed the frame length.
    assertHeaderSizeRejected(MAX_REQUEST_SIZE + 1, MAX_REQUEST_SIZE);
  }
}
