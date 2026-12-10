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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.ToLongFunction;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.ipc.HBaseRpcController;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;

import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;

import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.CreateNamespaceRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.CreateNamespaceResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.DeleteNamespaceRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.DeleteNamespaceResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.GetProcedureResultRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.GetProcedureResultResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.MasterService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.ModifyNamespaceRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProtos.ModifyNamespaceResponse;

/**
 * Verifies that namespace DDL RPCs carry a non-zero nonce and reuse the same nonce group and nonce
 * across retries so the master can deduplicate retried procedure submissions.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncAdminNamespaceNonce {

  private static final NamespaceDescriptor NS = NamespaceDescriptor.create("ns").build();

  private MasterService.Interface masterStub;

  private AsyncConnection conn;

  @BeforeEach
  public void setUp() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.setLong(HConstants.HBASE_CLIENT_PAUSE, 1);
    masterStub = mock(MasterService.Interface.class);
    doAnswer(invocation -> {
      RpcCallback<GetProcedureResultResponse> done = invocation.getArgument(2);
      done.run(GetProcedureResultResponse.newBuilder()
        .setState(GetProcedureResultResponse.State.FINISHED).build());
      return null;
    }).when(masterStub).getProcedureResult(any(HBaseRpcController.class),
      any(GetProcedureResultRequest.class), any());
    User user = UserProvider.instantiate(conf).getCurrent();
    conn =
      new AsyncConnectionImpl(conf, new DoNothingConnectionRegistry(conf, user), "test", user) {

        @Override
        CompletableFuture<MasterService.Interface> getMasterStub() {
          return CompletableFuture.completedFuture(masterStub);
        }
      };
  }

  @AfterEach
  public void tearDown() throws IOException {
    conn.close();
  }

  /**
   * Returns a Mockito answer that records incoming requests, injects a failure on the first attempt
   * to force a client retry, and succeeds with the supplied response on subsequent attempts.
   */
  private static <T> Answer<Void> failFirstThenRespond(List<T> requests, Object response) {
    return invocation -> {
      HBaseRpcController controller = invocation.getArgument(0);
      requests.add(invocation.getArgument(1));
      RpcCallback<Object> done = invocation.getArgument(2);
      if (requests.size() == 1) {
        controller.setFailed(new IOException("Injected failure"));
        done.run(null);
      } else {
        done.run(response);
      }
      return null;
    };
  }

  private static <T> void assertSameNonzeroNonce(List<T> requests, ToLongFunction<T> nonceGroup,
    ToLongFunction<T> nonce) {
    assertEquals(2, requests.size());
    T first = requests.get(0);
    T second = requests.get(1);
    assertNotEquals(HConstants.NO_NONCE, nonce.applyAsLong(first));
    assertEquals(nonceGroup.applyAsLong(first), nonceGroup.applyAsLong(second));
    assertEquals(nonce.applyAsLong(first), nonce.applyAsLong(second));
  }

  @Test
  public void testCreateNamespaceSendsStableNonce() {
    List<CreateNamespaceRequest> requests = new CopyOnWriteArrayList<>();
    doAnswer(
      failFirstThenRespond(requests, CreateNamespaceResponse.newBuilder().setProcId(1L).build()))
      .when(masterStub)
      .createNamespace(any(HBaseRpcController.class), any(CreateNamespaceRequest.class), any());
    conn.getAdmin().createNamespace(NS).join();
    assertSameNonzeroNonce(requests, CreateNamespaceRequest::getNonceGroup,
      CreateNamespaceRequest::getNonce);
  }

  @Test
  public void testModifyNamespaceSendsStableNonce() {
    List<ModifyNamespaceRequest> requests = new CopyOnWriteArrayList<>();
    doAnswer(
      failFirstThenRespond(requests, ModifyNamespaceResponse.newBuilder().setProcId(1L).build()))
      .when(masterStub)
      .modifyNamespace(any(HBaseRpcController.class), any(ModifyNamespaceRequest.class), any());
    conn.getAdmin().modifyNamespace(NS).join();
    assertSameNonzeroNonce(requests, ModifyNamespaceRequest::getNonceGroup,
      ModifyNamespaceRequest::getNonce);
  }

  @Test
  public void testDeleteNamespaceSendsStableNonce() {
    List<DeleteNamespaceRequest> requests = new CopyOnWriteArrayList<>();
    doAnswer(
      failFirstThenRespond(requests, DeleteNamespaceResponse.newBuilder().setProcId(1L).build()))
      .when(masterStub)
      .deleteNamespace(any(HBaseRpcController.class), any(DeleteNamespaceRequest.class), any());
    conn.getAdmin().deleteNamespace(NS.getName()).join();
    assertSameNonzeroNonce(requests, DeleteNamespaceRequest::getNonceGroup,
      DeleteNamespaceRequest::getNonce);
  }
}
