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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Verifies that the meta table name is a property of each connection, taken from that connection's
 * registry, and not of the JVM. Two connections created in the same JVM against registries that
 * advertise different meta table names must each report their own name, even though the client
 * configuration carries no {@code hbase.meta.table.suffix} (HBASE-29691).
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestPerConnectionMetaTableName {

  private static final URI CLUSTER_A = URI.create("hbase+rpc://cluster-a:16000");
  private static final URI CLUSTER_B = URI.create("hbase+rpc://cluster-b:16000");
  private static final TableName META_A = TableName.valueOf("hbase:meta");
  private static final TableName META_B = TableName.valueOf("hbase:meta_replica1");

  private MockedStatic<ConnectionRegistryFactory> mockedFactory;
  private Configuration conf;

  @BeforeEach
  public void setUp() {
    conf = HBaseConfiguration.create();
    conf.unset(HConstants.HBASE_META_TABLE_SUFFIX);
    ConnectionRegistry registryA = mockRegistry("cluster-a", META_A);
    ConnectionRegistry registryB = mockRegistry("cluster-b", META_B);
    mockedFactory = mockStatic(ConnectionRegistryFactory.class);
    mockedFactory.when(() -> ConnectionRegistryFactory.create(any(), any(), any()))
      .thenAnswer(inv -> {
        URI uri = inv.getArgument(0);
        return CLUSTER_B.equals(uri) ? registryB : registryA;
      });
  }

  @AfterEach
  public void tearDown() {
    mockedFactory.closeOnDemand();
  }

  private static ConnectionRegistry mockRegistry(String clusterId, TableName metaTableName) {
    ConnectionRegistry registry = mock(ConnectionRegistry.class);
    when(registry.getClusterId()).thenReturn(CompletableFuture.completedFuture(clusterId));
    when(registry.getMetaTableName()).thenReturn(CompletableFuture.completedFuture(metaTableName));
    return registry;
  }

  @Test
  public void testTwoConnectionsInOneJvmSeeTheirOwnMetaTableName() throws Exception {
    try (Connection connA = ConnectionFactory.createConnection(CLUSTER_A, conf);
      Connection connB = ConnectionFactory.createConnection(CLUSTER_B, conf)) {
      assertEquals(META_A, connA.getMetaTableName());
      assertEquals(META_B, connB.getMetaTableName());
      try (Table metaB = connB.getMetaTable()) {
        assertEquals(META_B, metaB.getName());
      }
      try (Table metaA = connA.getMetaTable()) {
        assertEquals(META_A, metaA.getName());
      }
    }
  }

  @Test
  public void testTwoAsyncConnectionsInOneJvmSeeTheirOwnMetaTableName() throws Exception {
    try (
      AsyncConnection connA =
        FutureUtils.get(ConnectionFactory.createAsyncConnection(CLUSTER_A, conf));
      AsyncConnection connB =
        FutureUtils.get(ConnectionFactory.createAsyncConnection(CLUSTER_B, conf))) {
      assertEquals(META_A, connA.getMetaTableName());
      assertEquals(META_B, connB.getMetaTableName());
      assertEquals(META_B, connB.getMetaTable().getName());
    }
  }
}
