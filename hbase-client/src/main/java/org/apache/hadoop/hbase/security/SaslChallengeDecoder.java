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

import java.io.IOException;
import java.util.List;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.io.netty.buffer.ByteBuf;
import org.apache.hbase.thirdparty.io.netty.channel.ChannelHandlerContext;
import org.apache.hbase.thirdparty.io.netty.handler.codec.ByteToMessageDecoder;

/**
 * Decode the sasl challenge sent by RpcServer.
 */
@InterfaceAudience.Private
public class SaslChallengeDecoder extends ByteToMessageDecoder {

  private static final int MAX_CHALLENGE_SIZE = 1024 * 1024; // 1M

  private ByteBuf tryDecodeChallenge(ByteBuf in, int offset, int readableBytes) throws IOException {
    if (readableBytes < 4) {
      return null;
    }
    int len = in.getInt(offset);
    if (len <= 0) {
      // fall back to simple
      in.readerIndex(offset + 4);
      return in.retainedSlice(offset, 4);
    }
    if (len > MAX_CHALLENGE_SIZE) {
      throw new IOException(
        "Sasl challenge too large(" + len + "), max allowed is " + MAX_CHALLENGE_SIZE);
    }
    int totalLen = 4 + len;
    if (readableBytes < totalLen) {
      return null;
    }
    in.readerIndex(offset + totalLen);
    return in.retainedSlice(offset, totalLen);
  }

  /**
   * Validates the length prefix of a SASL error string field against the {@code WritableUtils}
   * wire format, where {@code -1} represents {@code null} and {@code 0} represents an empty
   * string.
   */
  private static int checkErrorFieldLength(int len, String field) throws IOException {
    if (len < -1) {
      throw new IOException("Invalid exception " + field + " length " + len);
    }
    if (len > MAX_CHALLENGE_SIZE) {
      throw new IOException("Exception " + field + " length too large(" + len + "), max allowed is "
        + MAX_CHALLENGE_SIZE);
    }
    return len;
  }

  /**
   * Decodes a SASL error string field, returning {@code null} for negative lengths to match
   * {@code WritableUtils.readString}.
   */
  private static String decodeErrorField(ByteBuf in, int offset, int len) {
    return len < 0 ? null : in.toString(offset, len, HConstants.UTF8_CHARSET);
  }

  // will throw a RemoteException out if data is enough, so do not need to return anything.
  private void tryDecodeError(ByteBuf in, int offset, int readableBytes) throws IOException {
    if (readableBytes < 4) {
      return;
    }
    int classLen = checkErrorFieldLength(in.getInt(offset), "class name");
    int classBytes = Math.max(classLen, 0);
    int msgOffset = offset + 4 + classBytes;
    if (readableBytes < 4 + classBytes + 4) {
      return;
    }
    int msgLen = checkErrorFieldLength(in.getInt(msgOffset), "message");
    int msgBytes = Math.max(msgLen, 0);
    int totalLen = 8 + classBytes + msgBytes;
    if (readableBytes < totalLen) {
      return;
    }
    String className = decodeErrorField(in, offset + 4, classLen);
    String msg = decodeErrorField(in, msgOffset + 4, msgLen);
    in.readerIndex(offset + totalLen);
    throw new RemoteException(className, msg);
  }

  @Override
  protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
    int readableBytes = in.readableBytes();
    if (readableBytes < 4) {
      return;
    }
    int offset = in.readerIndex();
    int status = in.getInt(offset);
    if (status == SaslStatus.SUCCESS.state) {
      ByteBuf challenge = tryDecodeChallenge(in, offset + 4, readableBytes - 4);
      if (challenge != null) {
        out.add(challenge);
      }
    } else {
      tryDecodeError(in, offset + 4, readableBytes - 4);
    }
  }
}
