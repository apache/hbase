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
package org.apache.hadoop.hbase.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.SocketAddress;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.exceptions.MasterRegistryFetchException;
import org.apache.hadoop.hbase.ipc.FailedServerException;
import org.apache.hadoop.hbase.ipc.FailedServers;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.ipc.RpcClient;
import org.apache.hadoop.hbase.ipc.RpcClientFactory;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.hbase.thirdparty.com.google.protobuf.BlockingRpcChannel;
import org.apache.hbase.thirdparty.com.google.protobuf.Descriptors.MethodDescriptor;
import org.apache.hbase.thirdparty.com.google.protobuf.Message;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcChannel;
import org.apache.hbase.thirdparty.com.google.protobuf.RpcController;

import org.apache.hadoop.hbase.shaded.protobuf.generated.RegistryProtos.ConnectionRegistryService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RegistryProtos.GetConnectionRegistryResponse;

/**
 * Verifies that {@link AbstractRpcBasedConnectionRegistry} fails requests cleanly on connection
 * errors without throwing from the RPC callback when periodic endpoint refresh is disabled.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestRpcBasedRegistryRefreshDisabled {

  private static final String HEDGED_REQS_FANOUT_CONFIG_NAME = "hbase.test.hedged.reqs.fanout";
  private static final String INITIAL_DELAY_SECS_CONFIG_NAME =
    "hbase.test.refresh.initial.delay.secs";
  private static final String REFRESH_INTERVAL_SECS_CONFIG_NAME =
    "hbase.test.refresh.interval.secs";
  private static final String MIN_REFRESH_INTERVAL_SECS_CONFIG_NAME =
    "hbase.test.min.refresh.interval.secs";

  private static final int NUM_BOOTSTRAP_NODES = 3;

  private static final ExecutorService EXECUTOR =
    Executors.newCachedThreadPool(new ThreadFactoryBuilder().setDaemon(true).build());

  private static final Set<ServerName> BOOTSTRAP_NODES = IntStream.range(0, NUM_BOOTSTRAP_NODES)
    .mapToObj(i -> ServerName.valueOf("localhost", 10000 + 100 * i, ServerName.NON_STARTCODE))
    .collect(Collectors.toSet());

  private static final AtomicInteger CALLED = new AtomicInteger(0);

  private static final AtomicReference<Throwable> CALLBACK_ERROR = new AtomicReference<>();

  // Controls whether the mock channel invokes the failure callback inline on the caller thread
  // or asynchronously on the executor.
  private static volatile boolean FAIL_IN_CALLER_THREAD;

  public static final class RpcClientImpl implements RpcClient {

    private final FailedServers failedServers;

    public RpcClientImpl(Configuration configuration, String clusterId, SocketAddress localAddress,
      MetricsConnection metrics, Map<String, byte[]> attributes) {
      failedServers = new FailedServers(configuration);
    }

    @Override
    public BlockingRpcChannel createBlockingRpcChannel(ServerName sn, User user, int rpcTimeout) {
      throw new UnsupportedOperationException();
    }

    @Override
    public RpcChannel createRpcChannel(ServerName sn, User user, int rpcTimeout) {
      return new RpcChannelImpl();
    }

    @Override
    public void cancelConnections(ServerName sn) {
    }

    @Override
    public void close() {
    }

    @Override
    public boolean hasCellBlockSupport() {
      return false;
    }

    @Override
    public FailedServers getFailedServers() {
      return failedServers;
    }
  }

  /**
   * Mock RPC channel that succeeds during registry setup and injects connection failures for
   * {@code GetClusterId} requests.
   */
  public static final class RpcChannelImpl implements RpcChannel {

    @Override
    public void callMethod(MethodDescriptor method, RpcController controller, Message request,
      Message responsePrototype, RpcCallback<Message> done) {
      if (method.getService().equals(ConnectionRegistryService.getDescriptor())) {
        done.run(GetConnectionRegistryResponse.newBuilder().setClusterId("id").build());
        return;
      }
      if (!method.getName().equals("GetClusterId")) {
        return;
      }
      Runnable fail = () -> {
        CALLED.incrementAndGet();
        ((HBaseRpcController) controller).setFailed(new FailedServerException("inject error"));
        try {
          done.run(null);
        } catch (Throwable t) {
          CALLBACK_ERROR.compareAndSet(null, t);
          throw t;
        }
      };
      if (FAIL_IN_CALLER_THREAD) {
        fail.run();
      } else {
        EXECUTOR.execute(fail);
      }
    }
  }

  private AbstractRpcBasedConnectionRegistry createRegistry() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setClass(RpcClientFactory.CUSTOM_RPC_CLIENT_IMPL_CONF_KEY, RpcClientImpl.class,
      RpcClient.class);
    conf.setInt(HEDGED_REQS_FANOUT_CONFIG_NAME, 1);
    // Disable periodic endpoint refreshes.
    conf.setLong(REFRESH_INTERVAL_SECS_CONFIG_NAME, 0);
    return new AbstractRpcBasedConnectionRegistry(conf, User.getCurrent(),
      HEDGED_REQS_FANOUT_CONFIG_NAME, INITIAL_DELAY_SECS_CONFIG_NAME,
      REFRESH_INTERVAL_SECS_CONFIG_NAME, MIN_REFRESH_INTERVAL_SECS_CONFIG_NAME) {

      @Override
      protected Set<ServerName> getBootstrapNodes(Configuration conf) throws IOException {
        return BOOTSTRAP_NODES;
      }

      @Override
      protected CompletableFuture<Set<ServerName>> fetchEndpoints() {
        return CompletableFuture.completedFuture(BOOTSTRAP_NODES);
      }

      @Override
      public String getConnectionString() {
        return "unimplemented";
      }
    };
  }

  @AfterAll
  public static void tearDownAfterClass() {
    EXECUTOR.shutdownNow();
  }

  @BeforeEach
  public void setUp() {
    CALLED.set(0);
    CALLBACK_ERROR.set(null);
  }

  private void assertConnectionFailureCompletesFuture() throws Exception {
    try (AbstractRpcBasedConnectionRegistry registry = createRegistry()) {
      CompletableFuture<String> future = registry.getClusterId();
      ExecutionException e =
        assertThrows(ExecutionException.class, () -> future.get(10, TimeUnit.SECONDS));
      assertInstanceOf(MasterRegistryFetchException.class, e.getCause());
      assertEquals(NUM_BOOTSTRAP_NODES, CALLED.get());
      assertNull(CALLBACK_ERROR.get());
    }
  }

  @Test
  public void testFailInCallerThread() throws Exception {
    FAIL_IN_CALLER_THREAD = true;
    assertConnectionFailureCompletesFuture();
  }

  @Test
  public void testFailInOtherThread() throws Exception {
    FAIL_IN_CALLER_THREAD = false;
    assertConnectionFailureCompletesFuture();
  }
}
