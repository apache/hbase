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

import java.io.IOException;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.snapshot.SnapshotTestingUtils;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.TestTemplate;

public class CloneSnapshotFromClientNormalTestBase extends CloneSnapshotFromClientTestBase {

  protected CloneSnapshotFromClientNormalTestBase(int numReplicas) {
    super(numReplicas);
  }

  @TestTemplate
  public void testCloneSnapshot() throws IOException, InterruptedException {
    TableName clonedTableName =
      TableName.valueOf(getValidMethodName() + "-" + EnvironmentEdgeManager.currentTime());
    testCloneSnapshot(clonedTableName, snapshotName0, snapshot0Rows);
    testCloneSnapshot(clonedTableName, snapshotName1, snapshot1Rows);
    testCloneSnapshot(clonedTableName, emptySnapshot, 0);
  }

  private void testCloneSnapshot(TableName tableName, String snapshotName, int snapshotRows)
    throws IOException, InterruptedException {
    // create a new table from snapshot
    admin.cloneSnapshot(snapshotName, tableName);
    verifyRowCount(TEST_UTIL, tableName, snapshotRows);

    verifyReplicasCameOnline(tableName);
    TEST_UTIL.deleteTable(tableName);
  }

  private void verifyReplicasCameOnline(TableName tableName) throws IOException {
    SnapshotTestingUtils.verifyReplicasCameOnline(tableName, admin, numReplicas);
  }

  @TestTemplate
  public void testCloneWithTableDescriptor() throws IOException, InterruptedException {
    TableName clone = TableName.valueOf(getValidMethodName());
    TableDescriptor source = admin.getSnapshotTableDescriptor(snapshotName1);
    int replicas = numReplicas == 1 ? 3 : 1;
    TableDescriptor target = TableDescriptorBuilder.newBuilder(clone, source)
      .setCompactionEnabled(false).setRegionReplication(replicas).build();
    admin.cloneSnapshot(snapshotName1, target);
    assertEquals(target, admin.getDescriptor(clone));
    SnapshotTestingUtils.verifyReplicasCameOnline(clone, admin, replicas);
    verifyRowCount(TEST_UTIL, clone, snapshot1Rows);
    TEST_UTIL.deleteTable(clone);
  }

  @TestTemplate
  public void testCloneSnapshotCrossNamespace() throws IOException, InterruptedException {
    String nsName = getValidMethodName() + "_ns_" + EnvironmentEdgeManager.currentTime();
    admin.createNamespace(NamespaceDescriptor.create(nsName).build());
    final TableName clonedTableName =
      TableName.valueOf(nsName, getValidMethodName() + "-" + EnvironmentEdgeManager.currentTime());
    testCloneSnapshot(clonedTableName, snapshotName0, snapshot0Rows);
    testCloneSnapshot(clonedTableName, snapshotName1, snapshot1Rows);
    testCloneSnapshot(clonedTableName, emptySnapshot, 0);
  }
}
