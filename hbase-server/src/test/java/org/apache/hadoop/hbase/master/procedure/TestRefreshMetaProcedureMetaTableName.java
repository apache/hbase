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
package org.apache.hadoop.hbase.master.procedure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.procedure2.ProcedureUtil;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.Any;

import org.apache.hadoop.hbase.shaded.protobuf.generated.MasterProcedureProtos.RefreshMetaStateData;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ProcedureProtos;

/**
 * Checks that {@link RefreshMetaProcedure} carries the cluster's meta table name for lock routing,
 * and that the name survives a round trip through the procedure store.
 */
@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestRefreshMetaProcedureMetaTableName {

  private static final TableName SUFFIXED_META = TableName.valueOf("hbase:meta_replica1");

  private static RefreshMetaProcedure newProcedure(TableName metaTableName) {
    MasterProcedureEnv env = mock(MasterProcedureEnv.class);
    when(env.getMetaTableName()).thenReturn(metaTableName);
    when(env.getRequestUser())
      .thenReturn(User.createUserForTesting(HBaseConfiguration.create(), "test", new String[0]));
    return new RefreshMetaProcedure(env);
  }

  @Test
  public void testGetTableNameReturnsResolvedName() {
    assertEquals(SUFFIXED_META, newProcedure(SUFFIXED_META).getTableName());
  }

  @Test
  public void testMetaTableNamePersistedAcrossRestart() throws Exception {
    ProcedureProtos.Procedure proto =
      ProcedureUtil.convertToProtoProcedure(newProcedure(SUFFIXED_META));

    RefreshMetaProcedure reloaded =
      assertInstanceOf(RefreshMetaProcedure.class, ProcedureUtil.convertToProcedure(proto));

    assertEquals(SUFFIXED_META, reloaded.getTableName());
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testStateWithoutTableNameFallsBackToDefault() throws Exception {
    ProcedureProtos.Procedure proto =
      ProcedureUtil.convertToProtoProcedure(newProcedure(SUFFIXED_META));
    // Replace the RefreshMetaStateData message with the empty one older versions wrote. The last
    // state message belongs to RefreshMetaProcedure.
    int index = proto.getStateMessageCount() - 1;
    assertTrue(proto.getStateMessage(index).is(RefreshMetaStateData.class));
    ProcedureProtos.Procedure oldFormat = proto.toBuilder()
      .setStateMessage(index, Any.pack(RefreshMetaStateData.getDefaultInstance())).build();

    RefreshMetaProcedure reloaded =
      assertInstanceOf(RefreshMetaProcedure.class, ProcedureUtil.convertToProcedure(oldFormat));

    assertEquals(TableName.META_TABLE_NAME, reloaded.getTableName());
  }
}
