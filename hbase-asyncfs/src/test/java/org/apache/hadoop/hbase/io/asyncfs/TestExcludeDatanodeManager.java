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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.io.asyncfs.monitor.ExcludeDatanodeManager;
import org.apache.hadoop.hbase.io.asyncfs.monitor.StreamSlowMonitor;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestExcludeDatanodeManager {

  private static final String CONNECT_ERROR =
    ExcludeDatanodeManager.ExcludeCause.CONNECT_ERROR.getCause();

  @Test
  public void testExcludeSlowDNBySpeed() {
    Configuration conf = HBaseConfiguration.create();
    ExcludeDatanodeManager excludeDatanodeManager = new ExcludeDatanodeManager(conf);
    StreamSlowMonitor streamSlowDNsMonitor =
      excludeDatanodeManager.getStreamSlowMonitor("testMonitor");
    assertEquals(0, excludeDatanodeManager.getExcludeDNs().size());
    DatanodeInfo datanodeInfo = new DatanodeInfo.DatanodeInfoBuilder().setIpAddr("0.0.0.0")
      .setHostName("hostname1").setDatanodeUuid("uuid1").setXferPort(111).setInfoPort(222)
      .setInfoSecurePort(333).setIpcPort(444).setNetworkLocation("location1").build();
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 100000, 5100,
      System.currentTimeMillis() - 5100, 0);
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 100000, 5100,
      System.currentTimeMillis() - 5100, 0);
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 100000, 5100,
      System.currentTimeMillis() - 5100, 0);
    assertEquals(1, excludeDatanodeManager.getExcludeDNs().size());
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(datanodeInfo));
  }

  @Test
  public void testExcludeSlowDNByProcessTime() {
    Configuration conf = HBaseConfiguration.create();
    ExcludeDatanodeManager excludeDatanodeManager = new ExcludeDatanodeManager(conf);
    StreamSlowMonitor streamSlowDNsMonitor =
      excludeDatanodeManager.getStreamSlowMonitor("testMonitor");
    assertEquals(0, excludeDatanodeManager.getExcludeDNs().size());
    DatanodeInfo datanodeInfo = new DatanodeInfo.DatanodeInfoBuilder().setIpAddr("0.0.0.0")
      .setHostName("hostname1").setDatanodeUuid("uuid1").setXferPort(111).setInfoPort(222)
      .setInfoSecurePort(333).setIpcPort(444).setNetworkLocation("location1").build();
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 5000, 7000,
      System.currentTimeMillis() - 7000, 0);
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 5000, 7000,
      System.currentTimeMillis() - 7000, 0);
    streamSlowDNsMonitor.checkProcessTimeAndSpeed(datanodeInfo, 5000, 7000,
      System.currentTimeMillis() - 7000, 0);
    assertEquals(1, excludeDatanodeManager.getExcludeDNs().size());
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(datanodeInfo));
  }

  @Test
  public void testRemoveRecoveredConnectErrorDatanode() {
    List<DatanodeInfo> probed = new ArrayList<>();
    ExcludeDatanodeManager excludeDatanodeManager =
      new ExcludeDatanodeManager(HBaseConfiguration.create(), dn -> {
        probed.add(dn);
        return true;
      });
    DatanodeInfo datanodeInfo = newDatanodeInfo("uuid1");
    excludeDatanodeManager.tryAddExcludeDN(datanodeInfo, CONNECT_ERROR);
    excludeDatanodeManager.checkRecoveredDatanodes();
    assertEquals(1, probed.size());
    assertEquals(0, excludeDatanodeManager.getExcludeDNs().size());
    excludeDatanodeManager.close();
  }

  @Test
  public void testKeepUnreachableConnectErrorDatanode() {
    ExcludeDatanodeManager excludeDatanodeManager =
      new ExcludeDatanodeManager(HBaseConfiguration.create(), dn -> false);
    DatanodeInfo unreachable = newDatanodeInfo("uuid1");
    excludeDatanodeManager.tryAddExcludeDN(unreachable, CONNECT_ERROR);
    excludeDatanodeManager.checkRecoveredDatanodes();
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(unreachable));
    excludeDatanodeManager.close();

    excludeDatanodeManager = new ExcludeDatanodeManager(HBaseConfiguration.create(), dn -> {
      throw new IOException("inject probe failure");
    });
    excludeDatanodeManager.tryAddExcludeDN(unreachable, CONNECT_ERROR);
    excludeDatanodeManager.checkRecoveredDatanodes();
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(unreachable));
    excludeDatanodeManager.close();
  }

  @Test
  public void testNotProbeSlowPacketAckDatanode() {
    List<DatanodeInfo> probed = new ArrayList<>();
    ExcludeDatanodeManager excludeDatanodeManager =
      new ExcludeDatanodeManager(HBaseConfiguration.create(), dn -> {
        probed.add(dn);
        return true;
      });
    DatanodeInfo slow = newDatanodeInfo("uuid1");
    excludeDatanodeManager.tryAddExcludeDN(slow,
      ExcludeDatanodeManager.ExcludeCause.SLOW_PACKET_ACK.getCause());
    excludeDatanodeManager.checkRecoveredDatanodes();
    assertTrue(probed.isEmpty());
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(slow));
    excludeDatanodeManager.close();
  }

  @Test
  public void testKeepDatanodeReAddedDuringProbe() {
    DatanodeInfo datanodeInfo = newDatanodeInfo("uuid1");
    ExcludeDatanodeManager[] holder = new ExcludeDatanodeManager[1];
    holder[0] = new ExcludeDatanodeManager(HBaseConfiguration.create(), dn -> {
      // the datanode is excluded again, for another reason, while the probe is in flight
      holder[0].getExcludeDNs().remove(dn);
      holder[0].tryAddExcludeDN(dn, ExcludeDatanodeManager.ExcludeCause.SLOW_PACKET_ACK.getCause());
      return true;
    });
    holder[0].tryAddExcludeDN(datanodeInfo, CONNECT_ERROR);
    holder[0].checkRecoveredDatanodes();
    assertTrue(holder[0].getExcludeDNs().containsKey(datanodeInfo));
    holder[0].close();
  }

  @Test
  public void testRecoveryCheckerRunsPeriodically() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.setLong(ExcludeDatanodeManager.WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS_KEY, 100);
    ExcludeDatanodeManager excludeDatanodeManager = new ExcludeDatanodeManager(conf, dn -> true);
    assertFalse(excludeDatanodeManager.isRecoveryCheckerRunning());
    excludeDatanodeManager.tryAddExcludeDN(newDatanodeInfo("uuid1"), CONNECT_ERROR);
    assertTrue(excludeDatanodeManager.isRecoveryCheckerRunning());
    Waiter.waitFor(conf, 10000, () -> excludeDatanodeManager.getExcludeDNs().isEmpty());
    excludeDatanodeManager.close();
    assertFalse(excludeDatanodeManager.isRecoveryCheckerRunning());
  }

  @Test
  public void testRecoveryCheckDisabled() {
    Configuration conf = HBaseConfiguration.create();
    conf.setBoolean(ExcludeDatanodeManager.WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_ENABLED_KEY, false);
    conf.setLong(ExcludeDatanodeManager.WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS_KEY, 100);
    ExcludeDatanodeManager excludeDatanodeManager = new ExcludeDatanodeManager(conf, dn -> true);
    DatanodeInfo datanodeInfo = newDatanodeInfo("uuid1");
    excludeDatanodeManager.tryAddExcludeDN(datanodeInfo, CONNECT_ERROR);
    assertFalse(excludeDatanodeManager.isRecoveryCheckerRunning());
    assertTrue(excludeDatanodeManager.getExcludeDNs().containsKey(datanodeInfo));
    excludeDatanodeManager.close();
  }

  private static DatanodeInfo newDatanodeInfo(String uuid) {
    return new DatanodeInfo.DatanodeInfoBuilder().setIpAddr("0.0.0.0").setHostName(uuid)
      .setDatanodeUuid(uuid).setXferPort(111).setInfoPort(222).setInfoSecurePort(333)
      .setIpcPort(444).setNetworkLocation("location1").build();
  }
}
