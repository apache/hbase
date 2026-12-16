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
package org.apache.hadoop.hbase.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.ipc.RemoteException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.io.netty.buffer.Unpooled;
import org.apache.hbase.thirdparty.io.netty.channel.embedded.EmbeddedChannel;
import org.apache.hbase.thirdparty.io.netty.handler.codec.DecoderException;

/**
 * Verifies {@link SaslChallengeDecoder} error reply decoding against the {@code WritableUtils}
 * string encoding used by the server.
 */
@Tag(SecurityTests.TAG)
@Tag(SmallTests.TAG)
public class TestSaslChallengeDecoder {

  private static final String CLASS_NAME = "org.example.SaslFailureException";

  private EmbeddedChannel channel;

  @BeforeEach
  public void setUp() {
    channel = new EmbeddedChannel(new SaslChallengeDecoder());
  }

  @AfterEach
  public void tearDown() {
    channel.finishAndReleaseAll();
  }

  /**
   * Serializes a SASL error reply using the server's {@code WritableUtils.writeString} framing.
   */
  private static byte[] errorReply(String className, String message) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      out.writeInt(SaslStatus.ERROR.state);
      WritableUtils.writeString(out, className);
      WritableUtils.writeString(out, message);
    }
    return bytes.toByteArray();
  }

  private static byte[] errorReplyWithLengths(int classLen, int msgLen) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream out = new DataOutputStream(bytes)) {
      out.writeInt(SaslStatus.ERROR.state);
      out.writeInt(classLen);
      out.write(new byte[Math.max(classLen, 0)]);
      out.writeInt(msgLen);
    }
    return bytes.toByteArray();
  }

  private Throwable decodeFailure(byte[] reply) {
    DecoderException e = assertThrows(DecoderException.class,
      () -> channel.writeInbound(Unpooled.wrappedBuffer(reply)));
    return e.getCause();
  }

  private RemoteException decodeRemoteException(byte[] reply) {
    return assertInstanceOf(RemoteException.class, decodeFailure(reply));
  }

  /**
   * Verifies that an invalid reply remains unconsumed in the inbound buffer and triggers a decode
   * failure again when the channel closes.
   */
  private void assertInvalidReplyFailsAgainOnClose() {
    assertThrows(DecoderException.class, channel::finish);
  }

  @Test
  public void testErrorWithMessage() throws IOException {
    RemoteException e = decodeRemoteException(errorReply(CLASS_NAME, "access denied"));
    assertEquals(CLASS_NAME, e.getClassName());
    assertEquals("access denied", e.getMessage());
  }

  @Test
  public void testErrorWithNullMessage() throws IOException {
    RemoteException e = decodeRemoteException(errorReply(CLASS_NAME, null));
    assertEquals(CLASS_NAME, e.getClassName());
    assertNull(e.getMessage());
  }

  @Test
  public void testErrorWithEmptyMessage() throws IOException {
    RemoteException e = decodeRemoteException(errorReply(CLASS_NAME, ""));
    assertEquals(CLASS_NAME, e.getClassName());
    assertEquals("", e.getMessage());
  }

  @Test
  public void testErrorWithNullClassName() throws IOException {
    RemoteException e = decodeRemoteException(errorReply(null, "access denied"));
    assertNull(e.getClassName());
    assertEquals("access denied", e.getMessage());
  }

  @Test
  public void testErrorWithMultiByteCharacters() throws IOException {
    String message = "échec d'authentification ☃";
    RemoteException e = decodeRemoteException(errorReply(CLASS_NAME, message));
    assertEquals(CLASS_NAME, e.getClassName());
    assertEquals(message, e.getMessage());
  }

  @Test
  public void testErrorWithNullMessageDeliveredInFragments() throws IOException {
    byte[] reply = errorReply(CLASS_NAME, null);
    for (int i = 0; i < reply.length - 1; i++) {
      assertFalse(channel.writeInbound(Unpooled.wrappedBuffer(reply, i, 1)));
    }
    RemoteException e = decodeRemoteException(new byte[] { reply[reply.length - 1] });
    assertEquals(CLASS_NAME, e.getClassName());
    assertNull(e.getMessage());
  }

  @Test
  public void testInvalidClassNameLength() throws IOException {
    Throwable cause = decodeFailure(errorReplyWithLengths(-2, 0));
    assertInstanceOf(IOException.class, cause);
    assertFalse(cause instanceof RemoteException);
    assertTrue(cause.getMessage().contains("class name length -2"), cause.getMessage());
    assertInvalidReplyFailsAgainOnClose();
  }

  @Test
  public void testInvalidMessageLength() throws IOException {
    Throwable cause = decodeFailure(errorReplyWithLengths(4, -2));
    assertInstanceOf(IOException.class, cause);
    assertFalse(cause instanceof RemoteException);
    assertTrue(cause.getMessage().contains("message length -2"), cause.getMessage());
    assertInvalidReplyFailsAgainOnClose();
  }
}
