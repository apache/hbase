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
package org.apache.hadoop.hbase.mob;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableDescriptors;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestMobFileCleanerChore {

  @Test
  public void testDoesNotSubmitTasksForNonMobTables() throws IOException {
    HMaster master = mock(HMaster.class);
    when(master.getServerName()).thenReturn(ServerName.valueOf("localhost", 12345, 1));
    when(master.getConfiguration()).thenReturn(new Configuration());
    TableDescriptors descriptors = mock(TableDescriptors.class);
    when(master.getTableDescriptors()).thenReturn(descriptors);
    TableName tableName = TableName.valueOf("nonMobTable");
    TableDescriptor table = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("family")).build();
    when(descriptors.getAll())
      .thenReturn(Collections.singletonMap(tableName.getNameAsString(), table));

    MobFileCleanerChore chore = new MobFileCleanerChore(master);
    try {
      chore.chore();
      assertEquals(0L, chore.getExecutor().getTaskCount());
    } finally {
      chore.shutdown();
    }
  }

  @Test
  public void testOnConfigurationChangeResizesExecutor() {
    Configuration conf = new Configuration();
    conf.setInt(MobConstants.MOB_CLEANER_THREAD_COUNT, 2);
    HMaster master = mock(HMaster.class);
    when(master.getServerName()).thenReturn(ServerName.valueOf("localhost", 12345, 1));
    when(master.getConfiguration()).thenReturn(conf);

    MobFileCleanerChore chore = new MobFileCleanerChore(master);
    assertEquals(2, chore.getExecutor().getCorePoolSize());
    assertEquals(2, chore.getExecutor().getMaximumPoolSize());

    Configuration newConf = new Configuration(conf);
    newConf.setInt(MobConstants.MOB_CLEANER_THREAD_COUNT, 4);
    chore.onConfigurationChange(newConf);

    assertEquals(4, chore.getExecutor().getCorePoolSize());
    assertEquals(4, chore.getExecutor().getMaximumPoolSize());

    chore.shutdown();
  }

  @Test
  public void testShutdownCleansUpExecutor() {
    Configuration conf = new Configuration();
    conf.setInt(MobConstants.MOB_CLEANER_THREAD_COUNT, 2);
    HMaster master = mock(HMaster.class);
    when(master.getServerName()).thenReturn(ServerName.valueOf("localhost", 12345, 1));
    when(master.getConfiguration()).thenReturn(conf);

    MobFileCleanerChore chore = new MobFileCleanerChore(master);
    assertFalse(chore.getExecutor().isShutdown());

    chore.shutdown();

    assertTrue(chore.getExecutor().isShutdown());
  }
}
