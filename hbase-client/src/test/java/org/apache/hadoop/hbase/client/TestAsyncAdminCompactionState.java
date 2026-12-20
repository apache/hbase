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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.ClientMetaTableAccessor;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import org.apache.hbase.thirdparty.com.google.protobuf.RpcCallback;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.AdminService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.GetRegionInfoResponse;

/** Tests compaction state queries against RegionServers with and without MOB state support. */
@Tag(SmallTests.TAG)
@Tag(ClientTests.TAG)
public class TestAsyncAdminCompactionState {
  private static final TableName TABLE = TableName.valueOf("test");
  private static final ServerName MASTER = ServerName.valueOf("master", 16000, 1);
  private static final ServerName RS1 = ServerName.valueOf("rs1", 16020, 1);
  private static final ServerName RS2 = ServerName.valueOf("rs2", 16020, 1);
  private final ConnectionRegistry registry = mock(ConnectionRegistry.class);
  private final Map<ServerName, AdminService.Interface> stubs =
    Map.of(MASTER, mock(AdminService.Interface.class), RS1, mock(AdminService.Interface.class), RS2,
      mock(AdminService.Interface.class));
  private AsyncConnection connection;

  @BeforeEach
  public void setUp() throws IOException {
    when(registry.getActiveMaster()).thenReturn(CompletableFuture.completedFuture(MASTER));
    connection = new AsyncConnectionImpl(HBaseConfiguration.create(), registry, "test", null,
      User.getCurrent()) {
      @Override
      AdminService.Interface getAdminStub(ServerName serverName) {
        return stubs.get(serverName);
      }
    };
  }

  @AfterEach
  public void tearDown() throws IOException {
    connection.close();
  }

  private void respondWith(ServerName server, RegionInfo region,
    GetRegionInfoResponse.Builder builder) {
    GetRegionInfoResponse response =
      builder.setRegionInfo(ProtobufUtil.toRegionInfo(region)).build();
    doAnswer(invocation -> {
      RpcCallback<GetRegionInfoResponse> done = invocation.getArgument(2);
      done.run(response);
      return null;
    }).when(stubs.get(server)).getRegionInfo(any(), any(), any());
  }

  private CompactionState getMobState(GetRegionInfoResponse.Builder response) throws Exception {
    byte[] split = Bytes.toBytes("m");
    RegionInfo first = RegionInfoBuilder.newBuilder(TABLE).setEndKey(split).build();
    RegionInfo second = RegionInfoBuilder.newBuilder(TABLE).setStartKey(split).build();
    List<HRegionLocation> locations =
      List.of(new HRegionLocation(first, RS1), new HRegionLocation(second, RS2));
    respondWith(RS1, first, response);
    respondWith(RS2, second, response);
    try (MockedStatic<ClientMetaTableAccessor> meta = mockStatic(ClientMetaTableAccessor.class)) {
      meta.when(() -> ClientMetaTableAccessor.getTableHRegionLocations(any(), eq(TABLE)))
        .thenReturn(CompletableFuture.completedFuture(locations));
      return connection.getAdmin().getCompactionState(TABLE, CompactType.MOB).get(10,
        TimeUnit.SECONDS);
    }
  }

  @Test
  public void testOldRegionServersShareMasterQuery() throws Exception {
    respondWith(MASTER, RegionInfo.createMobRegionInfo(TABLE), GetRegionInfoResponse.newBuilder()
      .setCompactionState(GetRegionInfoResponse.CompactionState.MAJOR_AND_MINOR));
    assertEquals(CompactionState.MAJOR_AND_MINOR, getMobState(GetRegionInfoResponse.newBuilder()));
    verify(stubs.get(RS1)).getRegionInfo(any(), any(), any());
    verify(stubs.get(RS2)).getRegionInfo(any(), any(), any());
    verify(registry).getActiveMaster();
    verify(stubs.get(MASTER)).getRegionInfo(any(), any(), any());
  }

  @Test
  public void testExplicitNoneDoesNotQueryMaster() throws Exception {
    assertEquals(CompactionState.NONE,
      getMobState(GetRegionInfoResponse.newBuilder()
        .setCompactionState(GetRegionInfoResponse.CompactionState.MAJOR)
        .setMobCompactionState(GetRegionInfoResponse.CompactionState.NONE)));
    verify(registry, never()).getActiveMaster();
    verifyNoInteractions(stubs.get(MASTER));
  }

  @Test
  public void testNullCompactTypeFailsImmediately() {
    AsyncAdmin admin = connection.getAdmin();
    try (MockedStatic<ClientMetaTableAccessor> meta = mockStatic(ClientMetaTableAccessor.class)) {
      meta.when(() -> ClientMetaTableAccessor.getTableHRegionLocations(any(), eq(TABLE)))
        .thenReturn(CompletableFuture.completedFuture(List.of()));
      assertThrows(NullPointerException.class, () -> admin.getCompactionState(TABLE, null));
      meta.verifyNoInteractions();
    }
  }
}
