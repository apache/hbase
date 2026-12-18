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
package org.apache.hadoop.hbase.io.asyncfs;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.io.asyncfs.monitor.ExcludeDatanodeManager;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.server.datanode.DataNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Test the default prober of {@link ExcludeDatanodeManager} against real DataNodes.
 */
@Tag(MiscTests.TAG)
@Tag(MediumTests.TAG)
public class TestExcludeDatanodeManagerProbe extends AsyncFSTestBase {

  @BeforeAll
  public static void setUp() throws Exception {
    startMiniDFSCluster(2);
  }

  @AfterAll
  public static void tearDown() {
    shutdownMiniDFSCluster();
  }

  private static DatanodeInfo toDatanodeInfo(DataNode dn) {
    return new DatanodeInfo.DatanodeInfoBuilder().setNodeID(dn.getDatanodeId()).build();
  }

  @Test
  public void testProbeDatanode() throws Exception {
    Configuration conf = UTIL.getConfiguration();
    conf.setLong(ExcludeDatanodeManager.WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_TIMEOUT_MS_KEY, 2000);
    ExcludeDatanodeManager.DatanodeProber prober = ExcludeDatanodeManager.createDefaultProber(conf);
    DatanodeInfo live = toDatanodeInfo(CLUSTER.getDataNodes().get(0));
    DatanodeInfo stopped = toDatanodeInfo(CLUSTER.getDataNodes().get(1));
    CLUSTER.stopDataNode(1);
    assertTrue(prober.isReachable(live));
    long start = System.nanoTime();
    assertFalse(prober.isReachable(stopped));
    // the probe of a dead DataNode must give up within the configured timeout, not hang on retries
    assertTrue(System.nanoTime() - start < 10_000_000_000L);
  }
}
