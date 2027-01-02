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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.StartTestingClusterOption;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.executor.ExecutorType;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.master.RegionPlan;
import org.apache.hadoop.hbase.master.procedure.MasterProcedureEnv;
import org.apache.hadoop.hbase.master.procedure.RSProcedureDispatcher;
import org.apache.hadoop.hbase.procedure2.ProcedureExecutor;
import org.apache.hadoop.hbase.procedure2.RemoteProcedureDispatcher.RemoteProcedure;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.regionserver.RegionServerServices.RegionStateTransitionContext;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.JVMClusterUtil.MasterThread;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.cache.Cache;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.OpenRegionRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.OpenRegionRequest.RegionOpenInfo;
import org.apache.hadoop.hbase.shaded.protobuf.generated.RegionServerStatusProtos.RegionStateTransition.TransitionCode;

/** Regression tests for recovery from the state described in HBASE-30048. */
@Tag(MasterTests.TAG)
@Tag(MediumTests.TAG)
public class TestRegionOpenReplayBoundaries {

  private static final Logger LOG = LoggerFactory.getLogger(TestRegionOpenReplayBoundaries.class);
  private static final TableName NAME = TableName.valueOf("ReplayBoundaries");
  private static final byte[] CF = Bytes.toBytes("cf");
  private static final AtomicBoolean CAPTURE = new AtomicBoolean();
  private static final AtomicInteger LATE_OPENS = new AtomicInteger();
  private static final AtomicInteger UNEXPECTED_REPORTS = new AtomicInteger();
  private static volatile long unexpectedProcId = -1;
  private static HBaseTestingUtil util;
  private static volatile HMaster oldMaster;
  private static volatile HRegionServer source;
  private static volatile HRegionServer target;
  private static volatile ExecuteProceduresRequest originalOpen;
  private static volatile RegionStateTransitionContext suppressedReport;
  private static volatile boolean suppressReport;
  private static volatile boolean monitorLateOpen;
  private static volatile boolean duplicateHosting;
  private static volatile CountDownLatch replayCompleted;

  public static final class RegionServerForTest extends HRegionServer {

    public RegionServerForTest(Configuration conf) throws IOException {
      super(conf);
    }

    @Override
    public boolean reportRegionStateTransition(RegionStateTransitionContext context) {
      if (
        context.getCode() == TransitionCode.OPENED && context.getHris()[0].getTable().equals(NAME)
          && context.getProcIds()[0] == unexpectedProcId
      ) {
        UNEXPECTED_REPORTS.incrementAndGet();
      }
      if (
        suppressReport && context.getCode() == TransitionCode.OPENED
          && context.getHris()[0].getTable().equals(NAME)
      ) {
        // Model a lost master-side outcome while allowing the RS to finish bringing the region
        // online.
        suppressReport = false;
        suppressedReport = context;
        return true;
      }
      return super.reportRegionStateTransition(context);
    }

    @Override
    public void postOpenDeployTasks(PostOpenDeployContext context) throws IOException {
      if (
        monitorLateOpen && this == source
          && context.getRegion().getRegionInfo().getTable().equals(NAME)
      ) {
        LATE_OPENS.incrementAndGet();
      }
      super.postOpenDeployTasks(context);
    }

    @Override
    public void addRegion(HRegion region) {
      super.addRegion(region);
      if (
        this == source && region.getRegionInfo().getTable().equals(NAME) && target != null
          && target.getRegion(region.getRegionInfo().getEncodedName()) != null
      ) {
        duplicateHosting = true;
      }
    }
  }

  public static final class DispatcherForTest extends RSProcedureDispatcher {

    public DispatcherForTest(MasterServices master) {
      super(master);
    }

    @Override
    protected void remoteDispatch(ServerName serverName, Set<RemoteProcedure> procedures) {
      submitTask(new ExecuteProceduresRemoteCall(serverName, procedures) {
        @Override
        protected ExecuteProceduresResponse sendRequest(ServerName server,
          ExecuteProceduresRequest request) throws IOException {
          boolean tableOpen = request.getOpenRegionList().stream()
            .flatMap(open -> open.getOpenInfoList().stream())
            .anyMatch(info -> ProtobufUtil.toRegionInfo(info.getRegion()).getTable().equals(NAME));
          if (tableOpen && CAPTURE.compareAndSet(true, false)) {
            originalOpen = request;
          }
          ExecuteProceduresResponse response = super.sendRequest(server, request);
          if (
            tableOpen && master != oldMaster && replayCompleted != null
              && request.getOpenRegionList().stream()
                .flatMap(open -> open.getOpenInfoList().stream())
                .anyMatch(info -> info.getOpenProcId() == suppressedReport.getProcIds()[0])
          ) {
            replayCompleted.countDown();
          }
          return response;
        }
      });
    }
  }

  @BeforeEach
  public void setUp() throws Exception {
    CAPTURE.set(false);
    LATE_OPENS.set(0);
    UNEXPECTED_REPORTS.set(0);
    unexpectedProcId = -1;
    originalOpen = null;
    suppressedReport = null;
    suppressReport = false;
    monitorLateOpen = false;
    duplicateHosting = false;
    source = null;
    target = null;
    replayCompleted = null;
    oldMaster = null;
    util = new HBaseTestingUtil();
    Configuration conf = util.getConfiguration();
    conf.setClass(HConstants.REGION_SERVER_IMPL, RegionServerForTest.class, HRegionServer.class);
    conf.setClass(HMaster.HBASE_MASTER_RSPROC_DISPATCHER_CLASS, DispatcherForTest.class,
      RSProcedureDispatcher.class);
    util.startMiniCluster(
      StartTestingClusterOption.builder().numMasters(2).numRegionServers(2).build());
    util.createTable(NAME, CF);
    util.getAdmin().balancerSwitch(false, true);
    oldMaster = util.getMiniHBaseCluster().getMaster();
    source = util.getRSForFirstRegionInTable(NAME);
    target = util.getOtherRegionServer(source);
  }

  @AfterEach
  public void tearDown() throws Exception {
    suppressReport = false;
    if (oldMaster != null) {
      oldMaster.stop("Stopping the old active master");
    }
    util.shutdownMiniCluster();
  }

  @ParameterizedTest(name = "executed cache expired={0}")
  @ValueSource(booleans = { false, true })
  public void testAlreadyOnlineRegionCompletesAfterFailover(boolean expired) throws Exception {
    RegionInfo region = source.getRegions(NAME).get(0).getRegionInfo();
    suppressReport = true;
    CAPTURE.set(true);
    oldMaster.getAssignmentManager()
      .moveAsync(new RegionPlan(region, source.getServerName(), source.getServerName()));
    util.waitFor(30_000,
      () -> suppressedReport != null && source.getRegion(region.getEncodedName()) != null
        && executedProcedures(source).getIfPresent(suppressedReport.getProcIds()[0]) != null);
    long procId = suppressedReport.getProcIds()[0];
    long parentProcId =
      oldMaster.getMasterProcedureExecutor().getProcedure(procId).getParentProcId();
    assertNotNull(originalOpen);
    assertFalse(oldMaster.getMasterProcedureExecutor().isFinished(procId));
    assertTrue(
      oldMaster.getAssignmentManager().getRegionStates().getRegionState(region).isOpening());
    if (expired) {
      // Removing this completed entry models its eviction after the 600-second TTL.
      executedProcedures(source).invalidate(procId);
    }
    replayCompleted = new CountDownLatch(1);
    oldMaster.getZooKeeper().close();
    util.waitFor(60_000, () -> newMaster() != null && newMaster().isInitialized());
    try {
      assertTrue(replayCompleted.await(30, TimeUnit.SECONDS), "The OPEN was not replayed");
      waitForOpenExecutor(source);
      ProcedureExecutor<MasterProcedureEnv> executor = newMaster().getMasterProcedureExecutor();
      long result = util.waitFor(10_000, 100, false, () -> executor.isFinished(procId));
      LOG.info("Already-online result: expired={}, pid={}, finished={}, masterState={}, online={}",
        expired, procId, executor.isFinished(procId),
        newMaster().getAssignmentManager().getRegionStates().getRegionState(region),
        source.getRegion(region.getEncodedName()) != null);
      assertTrue(result >= 0,
        "Replayed OPEN remains unfinished while its region is already online");
      util.waitFor(30_000, () -> executor.isFinished(parentProcId));
      util.waitUntilNoRegionsInTransition();
      assertEquals(source.getServerName(),
        MetaTableAccessor.getRegionLocation(util.getConnection(), region).getServerName());
      assertEquals(source.getRegion(region.getEncodedName()).getOpenSeqNum(),
        MetaTableAccessor.getRegionLocation(util.getConnection(), region).getSeqNum());
    } finally {
      // Restore the suppressed outcome so an expected diagnostic failure does not block shutdown.
      suppressReport = false;
      source.reportRegionStateTransition(suppressedReport);
      util.waitUntilNoRegionsInTransition();
    }
  }

  @ParameterizedTest(name = "executed cache expired={0}, failover={1}")
  @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
  public void testDelayedOpenAfterMove(boolean expired, boolean failover) throws Exception {
    RegionInfo region = source.getRegions(NAME).get(0).getRegionInfo();
    CAPTURE.set(true);
    oldMaster.getAssignmentManager()
      .moveAsync(new RegionPlan(region, source.getServerName(), source.getServerName()))
      .get(30, TimeUnit.SECONDS);
    assertNotNull(originalOpen);
    long procId = originalOpen.getOpenRegion(0).getOpenInfo(0).getOpenProcId();
    util.waitFor(30_000, () -> executedProcedures(source).getIfPresent(procId) != null);
    HMaster masterForMove = oldMaster;
    if (failover) {
      oldMaster.getZooKeeper().close();
      util.waitFor(60_000, () -> newMaster() != null && newMaster().isInitialized());
      masterForMove = newMaster();
    }
    HMaster activeMaster = masterForMove;
    util.waitFor(30_000,
      () -> activeMaster.getServerManager().createDestinationServersList()
        .contains(source.getServerName())
        && activeMaster.getServerManager().createDestinationServersList()
          .contains(target.getServerName()));
    activeMaster.getAssignmentManager()
      .moveAsync(new RegionPlan(region, source.getServerName(), target.getServerName()))
      .get(30, TimeUnit.SECONDS);
    util.waitFor(30_000, () -> source.getRegion(region.getEncodedName()) == null
      && target.getRegion(region.getEncodedName()) != null);
    assertEquals(target.getServerName(),
      MetaTableAccessor.getRegionLocation(util.getConnection(), region).getServerName());
    if (expired) {
      executedProcedures(source).invalidate(procId);
    }
    monitorLateOpen = true;
    source.getRSRpcServices().executeProcedures(null, originalOpen);
    waitForOpenExecutor(source);
    LOG.info("Delayed OPEN result: expired={}, pid={}, reopened={}, duplicateHosting={}", expired,
      procId, LATE_OPENS.get(), duplicateHosting);
    assertEquals(0, LATE_OPENS.get(), "A delayed OPEN reopened the region on its former RS");
    assertFalse(duplicateHosting, "Both RS hosted the region after the delayed OPEN");
    assertNull(source.getRegion(region.getEncodedName()));
    assertNotNull(target.getRegion(region.getEncodedName()));
    assertEquals(1, util.getMiniHBaseCluster().getRegions(NAME).size());
  }

  @Test
  public void testDifferentOpenPidDoesNotConfirmOnlineRegion() throws Exception {
    HRegion original = source.getRegions(NAME).get(0);
    unexpectedProcId = original.getOpenProcId() + 1;
    OpenRegionRequest request =
      OpenRegionRequest.newBuilder().setServerStartCode(source.getServerName().getStartCode())
        .setInitiatingMasterActiveTime(oldMaster.getMasterActiveTime())
        .addOpenInfo(
          RegionOpenInfo.newBuilder().setRegion(ProtobufUtil.toRegionInfo(original.getRegionInfo()))
            .setOpenProcId(unexpectedProcId))
        .build();
    source.getRSRpcServices().executeProcedures(null,
      ExecuteProceduresRequest.newBuilder().addOpenRegion(request).build());
    waitForOpenExecutor(source);
    assertEquals(0, UNEXPECTED_REPORTS.get(),
      "An online instance must not confirm another OPEN PID");
    assertSame(original, source.getRegion(original.getRegionInfo().getEncodedName()));
    assertEquals(original.getOpenSeqNum(), MetaTableAccessor
      .getRegionLocation(util.getConnection(), original.getRegionInfo()).getSeqNum());
  }

  private static void waitForOpenExecutor(HRegionServer rs) throws Exception {
    ThreadPoolExecutor executor =
      rs.getExecutorService().getExecutorThreadPool(ExecutorType.RS_OPEN_REGION);
    long submitted = executor.getTaskCount();
    util.waitFor(30_000, () -> executor.getCompletedTaskCount() >= submitted
      && executor.getActiveCount() == 0 && executor.getQueue().isEmpty());
  }

  @SuppressWarnings("unchecked")
  private static Cache<Long, Long> executedProcedures(HRegionServer rs) throws Exception {
    Field field = HRegionServer.class.getDeclaredField("executedRegionProcedures");
    field.setAccessible(true);
    return (Cache<Long, Long>) field.get(rs);
  }

  private static HMaster newMaster() {
    for (MasterThread thread : util.getMiniHBaseCluster().getMasterThreads()) {
      HMaster master = thread.getMaster();
      if (master != oldMaster && master.isActiveMaster()) {
        return master;
      }
    }
    return null;
  }
}
