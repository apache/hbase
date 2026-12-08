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
package org.apache.hadoop.hbase.master.assignment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CallQueueTooBigException;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.StartTestingClusterOption;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.master.RegionPlan;
import org.apache.hadoop.hbase.master.procedure.MasterProcedureEnv;
import org.apache.hadoop.hbase.master.procedure.RSProcedureDispatcher;
import org.apache.hadoop.hbase.procedure2.ProcedureExecutor;
import org.apache.hadoop.hbase.procedure2.RemoteProcedureDispatcher.RemoteProcedure;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.JVMClusterUtil.MasterThread;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RegionServerStatusProtos.RegionStateTransition.TransitionCode;

@Tag(MasterTests.TAG)
@Tag(MediumTests.TAG)
public class TestRegionOpenAfterMasterFailover {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final TableName NAME = TableName.valueOf("OpenAfterFailover");
  private static final byte[] CF = Bytes.toBytes("cf");
  private static volatile CountDownLatch OPENED;
  private static volatile CountDownLatch REPORT;
  private static volatile long OPEN_PROC_ID = -1;
  private static volatile MasterServices OLD_MASTER;
  private static final CountDownLatch REJECTED = new CountDownLatch(1);
  private static final CountDownLatch RETRIED = new CountDownLatch(1);
  private static final AtomicInteger ATTEMPTS = new AtomicInteger();
  private static final AtomicInteger OPENS = new AtomicInteger();

  public static final class RegionServerForTest extends HRegionServer {

    public RegionServerForTest(Configuration conf) throws IOException {
      super(conf);
    }

    @Override
    public void postOpenDeployTasks(PostOpenDeployContext context) throws IOException {
      if (context.getRegion().getRegionInfo().getTable().equals(NAME) && REPORT != null) {
        OPENS.incrementAndGet();
      }
      super.postOpenDeployTasks(context);
    }

    @Override
    public boolean reportRegionStateTransition(RegionStateTransitionContext context) {
      if (
        context.getCode() == TransitionCode.OPENED && context.getHris()[0].getTable().equals(NAME)
          && REPORT != null
      ) {
        OPEN_PROC_ID = context.getProcIds()[0];
        OPENED.countDown();
        try {
          if (!REPORT.await(120, TimeUnit.SECONDS)) {
            throw new AssertionError("Timed out waiting to report OPENED");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
      }
      return super.reportRegionStateTransition(context);
    }
  }

  public static final class DispatcherForTest extends RSProcedureDispatcher {

    public DispatcherForTest(MasterServices master) {
      super(master);
    }

    @Override
    protected void remoteDispatch(ServerName serverName, Set<RemoteProcedure> remoteProcedures) {
      submitTask(new ExecuteProceduresRemoteCall(serverName, remoteProcedures) {
        @Override
        protected ExecuteProceduresResponse sendRequest(ServerName server,
          ExecuteProceduresRequest request) throws IOException {
          boolean replayedOpen = master != OLD_MASTER
            && request.getOpenRegionList().stream().flatMap(open -> open.getOpenInfoList().stream())
              .anyMatch(info -> info.getOpenProcId() == OPEN_PROC_ID);
          if (replayedOpen) {
            if (ATTEMPTS.getAndIncrement() == 0) {
              REJECTED.countDown();
              throw new CallQueueTooBigException("Reject the first OPEN replay after failover");
            }
            RETRIED.countDown();
          }
          return super.sendRequest(server, request);
        }
      });
    }
  }

  @BeforeAll
  public static void setUp() throws Exception {
    Configuration conf = UTIL.getConfiguration();
    conf.setClass(HConstants.REGION_SERVER_IMPL, RegionServerForTest.class, HRegionServer.class);
    conf.setClass(HMaster.HBASE_MASTER_RSPROC_DISPATCHER_CLASS, DispatcherForTest.class,
      RSProcedureDispatcher.class);
    UTIL.startMiniCluster(
      StartTestingClusterOption.builder().numMasters(2).numRegionServers(2).build());
    UTIL.createTable(NAME, CF);
    UTIL.getAdmin().balancerSwitch(false, true);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    if (REPORT != null) {
      REPORT.countDown();
    }
    if (OLD_MASTER != null) {
      OLD_MASTER.stop("Stopping the old active master");
    }
    UTIL.shutdownMiniCluster();
  }

  @Test
  public void testRetryReplayedOpen() throws Exception {
    HMaster oldMaster = UTIL.getMiniHBaseCluster().getMaster();
    OLD_MASTER = oldMaster;
    HRegionServer rs = UTIL.getRSForFirstRegionInTable(NAME);
    RegionInfo region = rs.getRegions(NAME).get(0).getRegionInfo();
    OPENED = new CountDownLatch(1);
    REPORT = new CountDownLatch(1);
    oldMaster.getAssignmentManager()
      .moveAsync(new RegionPlan(region, rs.getServerName(), rs.getServerName()));
    try {
      assertTrue(OPENED.await(30, TimeUnit.SECONDS));
      long openProcId = OPEN_PROC_ID;
      long parentProcId =
        oldMaster.getMasterProcedureExecutor().getProcedure(openProcId).getParentProcId();
      oldMaster.getZooKeeper().close();
      UTIL.waitFor(60_000, () -> getNewMaster() != null && getNewMaster().isInitialized());
      assertTrue(REJECTED.await(30, TimeUnit.SECONDS), "The replay was not rejected");
      assertTrue(RETRIED.await(20, TimeUnit.SECONDS), "The original OPEN must be retried");
      ProcedureExecutor<MasterProcedureEnv> executor = getNewMaster().getMasterProcedureExecutor();
      assertFalse(executor.isFinished(openProcId), "OPEN must wait for the original RS report");
      REPORT.countDown();
      UTIL.waitFor(30_000, () -> executor.isFinished(openProcId));
      UTIL.waitFor(30_000, () -> executor.isFinished(parentProcId));
      UTIL.waitFor(30_000, () -> rs.getRegion(region.getEncodedName()) != null);
      assertEquals(1, OPENS.get(), "The region must only be opened once during failover");
      assertEquals(rs.getServerName(), getNewMaster().getAssignmentManager().getRegionStates()
        .getRegionState(region).getServerName());
      assertTrue(
        getNewMaster().getAssignmentManager().getRegionStates().getRegionState(region).isOpened());
      assertEquals(rs.getServerName(),
        MetaTableAccessor.getRegionLocation(UTIL.getConnection(), region).getServerName());
      assertEquals(rs.getRegion(region.getEncodedName()).getOpenSeqNum(),
        MetaTableAccessor.getRegionLocation(UTIL.getConnection(), region).getSeqNum());
      assertEquals(1, UTIL.getMiniHBaseCluster().getRegions(NAME).size(),
        "Only one RS may host the region after the replay");
      UTIL.waitUntilNoRegionsInTransition();
    } finally {
      REPORT.countDown();
    }
  }

  private static HMaster getNewMaster() {
    for (MasterThread thread : UTIL.getMiniHBaseCluster().getMasterThreads()) {
      HMaster master = thread.getMaster();
      if (master != OLD_MASTER && master.isActiveMaster()) {
        return master;
      }
    }
    return null;
  }
}
