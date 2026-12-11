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
package org.apache.hadoop.hbase.master;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.StartTestingClusterOption;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Hbck;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.access.SecureTestUtil;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.protobuf.ServiceException;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;

/**
 * Verifies that HBCK2 repair RPCs remain accessible to superusers (and authorized global admins)
 * while the active Master is still initializing (for example, blocked waiting for hbase:meta to
 * come online), while continuing to enforce authorization checks.
 */
@Tag(MasterTests.TAG)
@Tag(LargeTests.TAG)
public class TestHbckRepairWhileMasterInitializing {

  private static final Logger LOG =
    LoggerFactory.getLogger(TestHbckRepairWhileMasterInitializing.class);

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  private static volatile CountDownLatch ARRIVED;
  private static volatile CountDownLatch RELEASE;

  /**
   * Test HMaster subclass that pauses initialization at {@link #waitForMetaOnline()} while the
   * coordination latches are armed.
   */
  public static final class HMasterForTest extends HMaster {

    public HMasterForTest(Configuration conf) throws IOException {
      super(conf);
    }

    @Override
    public boolean waitForMetaOnline() {
      CountDownLatch arrived = ARRIVED;
      CountDownLatch release = RELEASE;
      if (arrived != null && release != null) {
        LOG.info("Holding master initialization before hbase:meta online check");
        arrived.countDown();
        try {
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
      return super.waitForMetaOnline();
    }
  }

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    SecureTestUtil.enableSecurity(UTIL.getConfiguration());
    UTIL.startMiniCluster(StartTestingClusterOption.builder().masterClass(HMasterForTest.class)
      .numMasters(2).numRegionServers(1).build());
    UTIL.waitFor(60000, () -> UTIL.getMiniHBaseCluster().getMaster() != null
      && UTIL.getMiniHBaseCluster().getMaster().isInitialized());
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    CountDownLatch release = RELEASE;
    if (release != null) {
      release.countDown();
    }
    UTIL.shutdownMiniCluster();
  }

  private static void assertAccessDenied(Executable call) {
    IOException e = assertThrows(IOException.class, call);
    assertInstanceOf(ServiceException.class, e.getCause());
    assertInstanceOf(AccessDeniedException.class,
      ProtobufUtil.handleRemoteException((ServiceException) e.getCause()));
  }

  @Test
  public void testRepairRpcsWhileMasterInitializing() throws Exception {
    ARRIVED = new CountDownLatch(1);
    RELEASE = new CountDownLatch(1);
    try {
      HMaster oldMaster = UTIL.getMiniHBaseCluster().getMaster();
      ServerName oldMasterName = oldMaster.getServerName();
      oldMaster.stop("Stop active master for test");
      assertTrue(ARRIVED.await(120, TimeUnit.SECONDS),
        "Standby master did not reach the hbase:meta online check");

      HMaster master = UTIL.getMiniHBaseCluster().getMaster();
      assertNotEquals(oldMasterName, master.getServerName());
      assertTrue(master.isActiveMaster());
      assertFalse(master.isInitialized());

      List<String> metaRegion =
        Collections.singletonList(RegionInfoBuilder.FIRST_META_REGIONINFO.getEncodedName());
      // Unprivileged callers remain rejected during Master initialization.
      User nonAdmin = User.createUserForTesting(UTIL.getConfiguration(), "nonadmin", new String[0]);
      try (Connection conn = ConnectionFactory.createConnection(UTIL.getConfiguration(), nonAdmin);
        Hbck hbck = conn.getHbck()) {
        assertAccessDenied(() -> hbck.assigns(metaRegion));
        assertAccessDenied(() -> hbck.scheduleServerCrashProcedures(Collections.emptyList()));
      }
      // Superuser callers can invoke repair RPCs before initialization completes.
      try (Connection conn = ConnectionFactory.createConnection(UTIL.getConfiguration());
        Hbck hbck = conn.getHbck()) {
        List<Long> pids = hbck.assigns(metaRegion);
        assertEquals(1, pids.size());
        assertEquals(0, hbck.unassigns(Collections.emptyList()).size());
        List<Boolean> procResults =
          hbck.bypassProcedure(Collections.singletonList(Long.MAX_VALUE), 1000, false, false);
        assertEquals(Collections.singletonList(false), procResults);
        assertEquals(0, hbck.scheduleServerCrashProcedures(Collections.emptyList()).size());
      }
      assertFalse(master.isInitialized());
    } finally {
      RELEASE.countDown();
    }
    UTIL.waitFor(120000, () -> UTIL.getMiniHBaseCluster().getMaster() != null
      && UTIL.getMiniHBaseCluster().getMaster().isInitialized());
  }
}
