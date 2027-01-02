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
package org.apache.hadoop.hbase.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.ServerMetrics;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestRegionMoverTargetServer {

  private static final String HOSTNAME = "host";
  private static final int PORT = 16020;
  private static final ServerName TARGET = ServerName.valueOf(HOSTNAME, PORT, 1L);

  @Test
  public void testWaitForFirstRegionServerReport() throws Exception {
    Admin admin = mock(Admin.class);
    ClusterMetrics metrics = mock(ClusterMetrics.class);
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    when(admin.getRegionServers()).thenReturn(Collections.singletonList(TARGET));
    when(admin.getClusterMetrics()).thenReturn(metrics);
    when(metrics.getLiveServerMetrics())
      .thenReturn(Collections.singletonMap(TARGET, serverMetrics));
    when(serverMetrics.getLastReportTimestamp()).thenReturn(0L, 1L);

    ServerName result = RegionMover.waitForTargetServer(admin, HOSTNAME, PORT, 5000);

    assertEquals(TARGET, result);
    verify(serverMetrics, atLeast(2)).getLastReportTimestamp();
  }

  @Test
  public void testWaitForFirstRegionServerReportTimesOut() throws Exception {
    Admin admin = mock(Admin.class);
    ClusterMetrics metrics = mock(ClusterMetrics.class);
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    when(admin.getRegionServers()).thenReturn(Collections.singletonList(TARGET));
    when(admin.getClusterMetrics()).thenReturn(metrics);
    when(metrics.getLiveServerMetrics())
      .thenReturn(Collections.singletonMap(TARGET, serverMetrics));
    when(serverMetrics.getLastReportTimestamp()).thenReturn(0L);

    assertThrows(Exception.class,
      () -> RegionMover.waitForTargetServer(admin, HOSTNAME, PORT, 1000));
  }
}
