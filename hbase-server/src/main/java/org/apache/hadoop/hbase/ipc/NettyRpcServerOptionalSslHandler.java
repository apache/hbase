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

import java.util.function.Consumer;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.io.netty.channel.ChannelHandlerContext;
import org.apache.hbase.thirdparty.io.netty.handler.ssl.OptionalSslHandler;
import org.apache.hbase.thirdparty.io.netty.handler.ssl.SslContext;
import org.apache.hbase.thirdparty.io.netty.handler.ssl.SslHandler;

/**
 * OptionalSslHandler specialization for dual-mode RPC server connections. Upon detecting TLS
 * traffic on a channel, creates the SslHandler with the remote host and port if available for
 * hostname verification, and runs the server's initializer callback so TLS configuration and
 * handshake listeners match TLS-only connections.
 */
@InterfaceAudience.Private
class NettyRpcServerOptionalSslHandler extends OptionalSslHandler {

  private final String host;
  private final int port;
  private final Consumer<SslHandler> sslHandlerInitializer;

  /**
   * @param sslContext            server TLS context
   * @param host                  remote peer host for hostname verification, or null if unavailable
   * @param port                  remote peer port, ignored when host is null
   * @param sslHandlerInitializer callback that configures each newly created SslHandler
   */
  NettyRpcServerOptionalSslHandler(SslContext sslContext, String host, int port,
    Consumer<SslHandler> sslHandlerInitializer) {
    super(sslContext);
    this.host = host;
    this.port = port;
    this.sslHandlerInitializer = sslHandlerInitializer;
  }

  @Override
  protected SslHandler newSslHandler(ChannelHandlerContext context, SslContext sslContext) {
    SslHandler sslHandler = host != null
      ? sslContext.newHandler(context.alloc(), host, port)
      : sslContext.newHandler(context.alloc());
    sslHandlerInitializer.accept(sslHandler);
    return sslHandler;
  }
}
