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

import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.exceptions.ClientExceptionsUtil;
import org.apache.hadoop.hbase.exceptions.TimeoutIOException;
import org.apache.hadoop.hbase.net.Address;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.apache.hadoop.ipc.RemoteException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;
import org.apache.hbase.thirdparty.io.netty.channel.DefaultEventLoop;
import org.apache.hbase.thirdparty.io.netty.channel.EventLoop;

import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ConnectionHeaderResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.CryptoCipherMeta;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ExceptionResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RPCProtos.ResponseHeader;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestIPCUtil {

  private static Throwable create(Class<? extends Throwable> clazz) throws InstantiationException,
    IllegalAccessException, InvocationTargetException, NoSuchMethodException {
    try {
      Constructor<? extends Throwable> c = clazz.getDeclaredConstructor();
      c.setAccessible(true);
      return c.newInstance();
    } catch (NoSuchMethodException e) {
      // fall through
    }

    try {
      Constructor<? extends Throwable> c = clazz.getDeclaredConstructor(String.class);
      c.setAccessible(true);
      return c.newInstance("error");
    } catch (NoSuchMethodException e) {
      // fall through
    }

    try {
      Constructor<? extends Throwable> c = clazz.getDeclaredConstructor(Throwable.class);
      c.setAccessible(true);
      return c.newInstance(new Exception("error"));
    } catch (NoSuchMethodException e) {
      // fall through
    }

    try {
      Constructor<? extends Throwable> c =
        clazz.getDeclaredConstructor(String.class, Throwable.class);
      c.setAccessible(true);
      return c.newInstance("error", new Exception("error"));
    } catch (NoSuchMethodException e) {
      // fall through
    }

    Constructor<? extends Throwable> c =
      clazz.getDeclaredConstructor(Throwable.class, Throwable.class);
    c.setAccessible(true);
    return c.newInstance(new Exception("error"), "error");
  }

  /**
   * See HBASE-21862, it is important to keep original exception type for connection exceptions.
   */
  @Test
  public void testWrapConnectionException() throws Exception {
    List<Throwable> exceptions = new ArrayList<>();
    for (Class<? extends Throwable> clazz : ClientExceptionsUtil.getConnectionExceptionTypes()) {
      exceptions.add(create(clazz));
    }
    Address addr = Address.fromParts("127.0.0.1", 12345);
    for (Throwable exception : exceptions) {
      if (exception instanceof TimeoutException) {
        assertThat(IPCUtil.wrapException(addr, null, exception),
          instanceOf(TimeoutIOException.class));
      } else {
        IOException ioe =
          IPCUtil.wrapException(addr, RegionInfoBuilder.FIRST_META_REGIONINFO, exception);
        // Assert that the exception contains the Region name if supplied. HBASE-25735.
        // Not all exceptions get the region stuffed into it.
        if (ioe.getMessage() != null) {
          assertTrue(ioe.getMessage()
            .contains(RegionInfoBuilder.FIRST_META_REGIONINFO.getRegionNameAsString()));
        }
        assertThat(ioe, instanceOf(exception.getClass()));
      }
    }
  }

  @Test
  public void testExecute() throws Exception {
    EventLoop eventLoop = new DefaultEventLoop();
    MutableInt executed = new MutableInt(0);
    MutableInt numStackTraceElements = new MutableInt(0);
    CompletableFuture<Void> future = new CompletableFuture<>();
    try {
      IPCUtil.execute(eventLoop, new Runnable() {

        @Override
        public void run() {
          int numElements = new Exception().getStackTrace().length;
          int depth = executed.getAndIncrement();
          if (depth <= IPCUtil.MAX_DEPTH) {
            if (numElements <= numStackTraceElements.intValue()) {
              future.completeExceptionally(
                new AssertionError("should call run directly but stack trace decreased from "
                  + numStackTraceElements.intValue() + " to " + numElements));
              return;
            }
            numStackTraceElements.setValue(numElements);
            IPCUtil.execute(eventLoop, this);
          } else {
            if (numElements >= numStackTraceElements.intValue()) {
              future.completeExceptionally(
                new AssertionError("should call eventLoop.execute to prevent stack overflow but"
                  + " stack trace increased from " + numStackTraceElements.intValue() + " to "
                  + numElements));
            } else {
              future.complete(null);
            }
          }
        }
      });
      FutureUtils.get(future);
    } finally {
      eventLoop.shutdownGracefully().get();
    }
  }

  @Test
  public void testIsFatalConnectionException() {
    // intentionally not reference the class object directly, so here we will not load the class, to
    // make sure that in isFatalConnectionException, we can use initialized = false when calling
    // Class.forName
    ExceptionResponse resp = ExceptionResponse.newBuilder()
      .setExceptionClassName("org.apache.hadoop.hbase.ipc.DummyFatalConnectionException").build();
    assertTrue(IPCUtil.isFatalConnectionException(resp));

    resp = ExceptionResponse.newBuilder()
      .setExceptionClassName("org.apache.hadoop.hbase.ipc.DummyException").build();
    assertFalse(IPCUtil.isFatalConnectionException(resp));

    // class not found
    resp = ExceptionResponse.newBuilder()
      .setExceptionClassName("org.apache.hadoop.hbase.ipc.WhatEver").build();
    assertFalse(IPCUtil.isFatalConnectionException(resp));
  }

  @Test
  public void testParseConnectionHeaderResponse() throws IOException {
    ConnectionHeaderResponse resp = ConnectionHeaderResponse.newBuilder()
      .setCryptoCipherMeta(CryptoCipherMeta.newBuilder().setTransformation("AES/CTR/NoPadding")
        .setInKey(ByteString.copyFrom(new byte[16])).setOutKey(ByteString.copyFrom(new byte[16]))
        .setInIv(ByteString.copyFrom(new byte[16])).setOutIv(ByteString.copyFrom(new byte[16])))
      .build();
    assertEquals(resp, IPCUtil.parseConnectionHeaderResponse(resp.toByteArray()));
    // a reply whose first byte equals the length of the remainder is still not an error response
    resp = ConnectionHeaderResponse.newBuilder()
      .setCryptoCipherMeta(CryptoCipherMeta.newBuilder().setTransformation("1234567")).build();
    assertEquals(resp.toByteArray()[0], resp.getSerializedSize() - 1);
    assertEquals(resp, IPCUtil.parseConnectionHeaderResponse(resp.toByteArray()));
    resp = ConnectionHeaderResponse.getDefaultInstance();
    assertEquals(resp, IPCUtil.parseConnectionHeaderResponse(resp.toByteArray()));
  }

  @Test
  public void testParseConnectionHeaderResponseWithError() throws IOException {
    ResponseHeader header = ResponseHeader.newBuilder().setCallId(-1)
      .setException(ExceptionResponse.newBuilder()
        .setExceptionClassName(UnknownServiceException.class.getName())
        .setStackTrace("no such service").setDoNotRetry(true))
      .build();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    header.writeDelimitedTo(out);
    RemoteException error = assertThrows(RemoteException.class,
      () -> IPCUtil.parseConnectionHeaderResponse(out.toByteArray()));
    assertEquals(UnknownServiceException.class.getName(), error.getClassName());
    assertThat(error.unwrapRemoteException(), instanceOf(UnknownServiceException.class));
  }
}
