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
package org.apache.hadoop.hbase.rsgroup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableDescriptors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.master.ClusterSchema;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.testclassification.RSGroupTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link RSGroupUtil}.
 */
@Tag(SmallTests.TAG)
@Tag(RSGroupTests.TAG)
public class TestRSGroupUtil {

  private static final String GROUP_A = "groupA";
  private static final String GROUP_B = "groupB";

  @Test
  public void testGetAllTablesByRSGroup() throws IOException {
    TableName tableInA = TableName.valueOf("tableInA");
    TableName tableInB = TableName.valueOf("tableInB");
    TableName tableInNs = TableName.valueOf("ns", "tableInNs");
    TableName tableInDefault = TableName.valueOf("tableInDefault");
    MasterServices master =
      mockMaster(TableDescriptorBuilder.newBuilder(tableInA).setRegionServerGroup(GROUP_A).build(),
        TableDescriptorBuilder.newBuilder(tableInB).setRegionServerGroup(GROUP_B).build(),
        TableDescriptorBuilder.newBuilder(tableInNs).build(),
        TableDescriptorBuilder.newBuilder(tableInDefault).build());

    Map<String, List<TableName>> tablesByGroup = RSGroupUtil.getAllTablesByRSGroup(master);

    assertEquals(Set.of(GROUP_A, GROUP_B, RSGroupInfo.DEFAULT_GROUP), tablesByGroup.keySet());
    assertEquals(Set.of(tableInA), new HashSet<>(tablesByGroup.get(GROUP_A)));
    assertEquals(Set.of(tableInB, tableInNs), new HashSet<>(tablesByGroup.get(GROUP_B)));
    assertEquals(Set.of(tableInDefault),
      new HashSet<>(tablesByGroup.get(RSGroupInfo.DEFAULT_GROUP)));
  }

  @Test
  public void testGetAllTablesByRSGroupMatchesListTablesInRSGroup() throws IOException {
    MasterServices master = mockMaster(
      TableDescriptorBuilder.newBuilder(TableName.valueOf("tableInA")).setRegionServerGroup(GROUP_A)
        .build(),
      TableDescriptorBuilder.newBuilder(TableName.valueOf("tableInB")).setRegionServerGroup(GROUP_B)
        .build(),
      TableDescriptorBuilder.newBuilder(TableName.valueOf("tableInDefault")).build());

    Map<String, List<TableName>> tablesByGroup = RSGroupUtil.getAllTablesByRSGroup(master);

    for (String groupName : List.of(GROUP_A, GROUP_B, RSGroupInfo.DEFAULT_GROUP)) {
      assertEquals(RSGroupUtil.listTablesInRSGroup(master, groupName),
        tablesByGroup.getOrDefault(groupName, List.of()));
    }
  }

  private MasterServices mockMaster(TableDescriptor... tds) throws IOException {
    MasterServices master = mock(MasterServices.class);
    TableDescriptors tableDescriptors = mock(TableDescriptors.class);
    RSGroupInfoManager manager = mock(RSGroupInfoManager.class);
    ClusterSchema clusterSchema = mock(ClusterSchema.class);

    Map<String, TableDescriptor> all = new HashMap<>();
    for (TableDescriptor td : tds) {
      all.put(td.getTableName().getNameAsString(), td);
      when(tableDescriptors.get(td.getTableName())).thenReturn(td);
    }
    when(tableDescriptors.getAll()).thenReturn(all);
    when(master.getTableDescriptors()).thenReturn(tableDescriptors);
    when(master.getRSGroupInfoManager()).thenReturn(manager);
    when(master.getClusterSchema()).thenReturn(clusterSchema);
    when(manager.getRSGroup(GROUP_A)).thenReturn(new RSGroupInfo(GROUP_A));
    when(manager.getRSGroup(GROUP_B)).thenReturn(new RSGroupInfo(GROUP_B));
    when(clusterSchema.getNamespace("default"))
      .thenReturn(NamespaceDescriptor.create("default").build());
    // tables in this namespace fall back to the namespace level rsgroup
    when(clusterSchema.getNamespace("ns")).thenReturn(NamespaceDescriptor.create("ns")
      .addConfiguration(RSGroupInfo.NAMESPACE_DESC_PROP_GROUP, GROUP_B).build());
    return master;
  }
}
