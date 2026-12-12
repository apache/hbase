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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MetaTableAccessor;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.StartTestingClusterOption;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableState;
import org.apache.hadoop.hbase.executor.ExecutorType;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.master.RegionPlan;
import org.apache.hadoop.hbase.master.procedure.MasterProcedureEnv;
import org.apache.hadoop.hbase.master.procedure.RSProcedureDispatcher;
import org.apache.hadoop.hbase.master.procedure.TableProcedureInterface;
import org.apache.hadoop.hbase.master.region.MasterRegion;
import org.apache.hadoop.hbase.master.region.MasterRegionFactory;
import org.apache.hadoop.hbase.procedure2.ProcedureExecutor;
import org.apache.hadoop.hbase.procedure2.ProcedureTestingUtility.NoopProcedure;
import org.apache.hadoop.hbase.procedure2.RemoteProcedureDispatcher.RemoteProcedure;
import org.apache.hadoop.hbase.regionserver.HRegion;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.cache.Cache;

import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.AdminProtos.ExecuteProceduresResponse;

@Tag(MasterTests.TAG)
@Tag(MediumTests.TAG)
public class TestRegionOpenAfterProcedureStoreReset {

  private static final Logger LOG =
    LoggerFactory.getLogger(TestRegionOpenAfterProcedureStoreReset.class);
  private static final TableName NAME = TableName.valueOf("BeforeStoreReset");
  private static final TableName OTHER = TableName.valueOf("AfterStoreReset");
  private static final byte[] CF = Bytes.toBytes("cf");
  private static final byte[] ROW = Bytes.toBytes("row");
  private static final AtomicBoolean CAPTURE = new AtomicBoolean();
  private static final AtomicInteger LATE_OPENS = new AtomicInteger();
  private static final AtomicBoolean HOLD_CLOSE = new AtomicBoolean();
  private static volatile CountDownLatch closeEntered;
  private static volatile CountDownLatch resumeClose;
  private static volatile ExecuteProceduresRequest oldOpen;
  private static volatile ExecuteProceduresRequest newOpen;
  private static volatile ExecuteProceduresRequest oldClose;
  private static volatile byte[] capturedRegion;
  private static volatile boolean reset;
  private static volatile boolean monitorLateOpen;
  private static HBaseTestingUtil util;
  private HMaster master;
  private HRegionServer source;
  private HRegionServer target;
  private RegionInfo region;
  private long oldOpenPid;

  public static final class TableNoopProcedure extends NoopProcedure<MasterProcedureEnv>
    implements TableProcedureInterface {
    @Override
    public TableName getTableName() {
      return NAME;
    }

    @Override
    public TableOperationType getTableOperationType() {
      return TableOperationType.READ;
    }
  }

  public static final class RegionServerForTest extends HRegionServer {
    public RegionServerForTest(Configuration conf) throws IOException {
      super(conf);
    }

    @Override
    public void postOpenDeployTasks(PostOpenDeployContext context) throws IOException {
      if (monitorLateOpen && context.getRegion().getRegionInfo().getTable().equals(NAME)) {
        LATE_OPENS.incrementAndGet();
      }
      super.postOpenDeployTasks(context);
    }

    @Override
    public boolean removeRegion(HRegion region, ServerName destination) {
      if (region.getRegionInfo().getTable().equals(NAME) && HOLD_CLOSE.compareAndSet(true, false)) {
        closeEntered.countDown();
        try {
          if (!resumeClose.await(120, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to release the earlier CLOSE");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      return super.removeRegion(region, destination);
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
          if (request.getOpenRegionCount() > 0) {
            if (reset) {
              newOpen = request;
            } else if (CAPTURE.compareAndSet(true, false)) {
              oldOpen = request;
            }
          }
          if (
            !reset && request.getCloseRegionList().stream().anyMatch(
              close -> Bytes.equals(close.getRegion().getValue().toByteArray(), capturedRegion))
          ) {
            oldClose = request;
          }
          return super.sendRequest(server, request);
        }
      });
    }
  }

  @BeforeEach
  public void setUp() throws Exception {
    CAPTURE.set(false);
    LATE_OPENS.set(0);
    HOLD_CLOSE.set(false);
    closeEntered = new CountDownLatch(1);
    resumeClose = new CountDownLatch(1);
    oldOpen = null;
    newOpen = null;
    oldClose = null;
    capturedRegion = null;
    reset = false;
    monitorLateOpen = false;
    util = new HBaseTestingUtil();
    Configuration conf = util.getConfiguration();
    conf.set(HConstants.CLIENT_CONNECTION_REGISTRY_IMPL_CONF_KEY,
      HConstants.ZK_CONNECTION_REGISTRY_CLASS);
    conf.setClass(HConstants.REGION_SERVER_IMPL, RegionServerForTest.class, HRegionServer.class);
    conf.setClass(HMaster.HBASE_MASTER_RSPROC_DISPATCHER_CLASS, DispatcherForTest.class,
      RSProcedureDispatcher.class);
    util.startMiniCluster(
      StartTestingClusterOption.builder().numMasters(1).numRegionServers(2).build());
    util.createTable(NAME, CF).close();
    util.getAdmin().balancerSwitch(false, true);
    master = util.getMiniHBaseCluster().getMaster();
    source = util.getRSForFirstRegionInTable(NAME);
    target = util.getOtherRegionServer(source);
    region = source.getRegions(NAME).get(0).getRegionInfo();
    capturedRegion = region.getRegionName();
    for (int i = 0; i < 32; i++) {
      submitNoop(master);
    }
    CAPTURE.set(true);
    master.getAssignmentManager()
      .moveAsync(new RegionPlan(region, source.getServerName(), source.getServerName()))
      .get(30, TimeUnit.SECONDS);
    assertNotNull(oldOpen);
    oldOpenPid = oldOpen.getOpenRegion(0).getOpenInfo(0).getOpenProcId();
    util.waitFor(30_000, () -> executedProcedures(source).getIfPresent(oldOpenPid) != null);
    try (Table table = util.getConnection().getTable(NAME)) {
      table.put(new Put(ROW).addColumn(CF, ROW, ROW));
    }
  }

  @AfterEach
  public void tearDown() throws Exception {
    resumeClose.countDown();
    util.shutdownMiniCluster();
  }

  private HMaster resetProcedureStore() throws Exception {
    Field field = MasterRegion.class.getDeclaredField("region");
    field.setAccessible(true);
    HRegion store = (HRegion) field.get(master.getMasterRegion());
    Path procDir =
      store.getRegionFileSystem().getStoreDir(Bytes.toString(MasterRegionFactory.PROC_FAMILY));
    FileSystem fs = store.getRegionFileSystem().getFileSystem();
    Path recovered = new Path(store.getRegionFileSystem().getRegionDir(), "recovered.wals");
    util.getMiniHBaseCluster().stopMaster(0).join(60_000);
    assertFalse(master.isAlive(), "Master must stop before its procedure files are removed");
    assertTrue(fs.exists(procDir));
    assertTrue(fs.delete(procDir, true));
    if (fs.exists(recovered)) {
      assertTrue(fs.delete(recovered, true));
    }
    // Remove only the mini cluster's master-local WALs so they cannot restore the deleted proc
    // rows.
    Path walDir = new Path(new Path(CommonFSUtils.getWALRootDir(util.getConfiguration()),
      MasterRegionFactory.getMasterRegionDirName()), HConstants.HREGION_LOGDIR_NAME);
    FileSystem walFs = CommonFSUtils.getWALFileSystem(util.getConfiguration());
    if (walFs.exists(walDir)) {
      assertTrue(walFs.delete(walDir, true));
    }
    reset = true;
    HMaster next = util.getMiniHBaseCluster().startMaster().getMaster();
    util.waitFor(120_000, next::isInitialized);
    util.waitFor(30_000, () -> next.getServerManager().createDestinationServersList().size() == 2);
    long firstPid = submitNoop(next);
    assertTrue(firstPid < oldOpenPid, "The procedure allocator did not roll back");
    assertTrue(next.getMasterActiveTime() > master.getMasterActiveTime());
    LOG.info("Procedure store reset: oldOpenPid={}, firstNewPid={}, oldEpoch={}, newEpoch={}",
      oldOpenPid, firstPid, master.getMasterActiveTime(), next.getMasterActiveTime());
    return next;
  }

  @Test
  public void testLegalLowerPidOpenAfterStoreReset() throws Exception {
    util.getAdmin().disableTable(NAME);
    assertNull(source.getRegion(region.getEncodedName()));
    HMaster next = resetProcedureStore();
    next.getTableStateManager().setTableState(NAME, TableState.State.ENABLED);
    next.getAssignmentManager().assignAsync(region, source.getServerName());
    assertAssignmentCompletes(next, region, oldOpenPid, false);
    assertNotNull(oldClose);
    HRegion online = source.getRegion(region.getEncodedName());
    source.getRSRpcServices().executeProcedures(null, oldClose);
    waitForExecutor(source, ExecutorType.RS_CLOSE_REGION);
    assertEquals(online, source.getRegion(region.getEncodedName()),
      "A delayed CLOSE from the earlier master closed the recovered region");
  }

  @Test
  public void testAlreadyOnlineRegionAfterStoreReset() throws Exception {
    HRegion online = source.getRegion(region.getEncodedName());
    HMaster next = resetProcedureStore();
    assertEquals(online, source.getRegion(region.getEncodedName()));
    // Match the manual table-state repair without closing the region that is still online.
    next.getTableStateManager().setTableState(NAME, TableState.State.DISABLED);
    monitorLateOpen = true;
    var enabled = util.getAsyncConnection().getAdmin().enableTable(NAME);
    assertAssignmentCompletes(next, region, oldOpenPid, false);
    enabled.get(30, TimeUnit.SECONDS);
    assertEquals(online, source.getRegion(region.getEncodedName()));
    assertEquals(0, LATE_OPENS.get(), "Confirming an online region must not reopen it");
  }

  @Test
  public void testOnlineConfirmationWaitsForClosingRegion() throws Exception {
    HRegion online = source.getRegion(region.getEncodedName());
    HMaster next = resetProcedureStore();
    next.getTableStateManager().setTableState(NAME, TableState.State.DISABLED);
    // Hold the RIT marker owned by an earlier CLOSE while the new master submits its OPEN.
    source.getRegionsInTransitionInRS().put(region.getEncodedNameAsBytes(), Boolean.FALSE);
    ThreadPoolExecutor executor =
      source.getExecutorService().getExecutorThreadPool(ExecutorType.RS_OPEN_REGION);
    long completed = executor.getCompletedTaskCount();
    monitorLateOpen = true;
    var enabled = util.getAsyncConnection().getAdmin().enableTable(NAME);
    try {
      util.waitFor(30_000, () -> executor.getCompletedTaskCount() > completed);
      assertFalse(enabled.isDone(), "OPEN must wait for the earlier CLOSE to finish");
      assertEquals(oldOpenPid, online.getOpenProcId(),
        "A closing instance must not confirm a new OPEN");
    } finally {
      source.getRegionsInTransitionInRS().remove(region.getEncodedNameAsBytes(), Boolean.FALSE);
    }
    enabled.get(30, TimeUnit.SECONDS);
    util.waitUntilNoRegionsInTransition();
    assertEquals(online, source.getRegion(region.getEncodedName()));
    assertEquals(0, LATE_OPENS.get());
  }

  @Test
  public void testInFlightCloseReusesNewOpenPid() throws Exception {
    HOLD_CLOSE.set(true);
    master.disableTable(NAME, HConstants.NO_NONCE, HConstants.NO_NONCE);
    assertTrue(closeEntered.await(30, TimeUnit.SECONDS));
    assertNotNull(oldClose);
    long closePid = oldClose.getCloseRegion(0).getCloseProcId();
    HMaster next = resetProcedureStore();
    long pid = submitNoop(next);
    while (pid < closePid - 3) {
      pid = submitNoop(next);
    }
    assertEquals(closePid - 3, pid);
    next.getTableStateManager().setTableState(NAME, TableState.State.DISABLED);
    ThreadPoolExecutor executor =
      source.getExecutorService().getExecutorThreadPool(ExecutorType.RS_OPEN_REGION);
    long completed = executor.getCompletedTaskCount();
    var enabled = util.getAsyncConnection().getAdmin().enableTable(NAME);
    try {
      util.waitFor(30_000, () -> newOpen != null && executor.getCompletedTaskCount() > completed);
      assertEquals(closePid, newOpen.getOpenRegion(0).getOpenInfo(0).getOpenProcId());
      assertFalse(enabled.isDone(), "OPEN must wait for the earlier CLOSE to finish");
    } finally {
      resumeClose.countDown();
    }
    util.waitFor(30_000, () -> enabled.isDone() || source.isAborted());
    assertFalse(source.isAborted(), "An earlier CLOSED report must not abort the RS on PID reuse");
    enabled.get(30, TimeUnit.SECONDS);
    util.waitUntilNoRegionsInTransition();
    assertNotNull(source.getRegion(region.getEncodedName()));
    assertEquals(1, util.getMiniHBaseCluster().getRegions(NAME).size());
    try (Table table = util.getConnection().getTable(NAME)) {
      assertArrayEquals(ROW, table.get(new Get(ROW)).getValue(CF, ROW));
    }
  }

  @Test
  public void testReusedPidForDifferentRegionAfterStoreReset() throws Exception {
    RegionInfo otherInfo = prepareDisabledOtherOnTarget();
    HMaster next = resetProcedureStore();
    long pid = submitNoop(next);
    while (pid < oldOpenPid - 2) {
      pid = submitNoop(next);
    }
    assertEquals(oldOpenPid - 2, pid);
    assertNotNull(executedProcedures(source).getIfPresent(oldOpenPid));
    next.getTableStateManager().setTableState(OTHER, TableState.State.ENABLED);
    next.getAssignmentManager().assignAsync(otherInfo, source.getServerName());
    assertAssignmentCompletes(next, otherInfo, oldOpenPid, true);
  }

  private RegionInfo prepareDisabledOtherOnTarget() throws Exception {
    // Ensure source has no history for OTHER; only the global PID cache can reject this new OPEN.
    master.getServerManager().addServerToDrainList(source.getServerName());
    try {
      util.createTable(OTHER, CF).close();
    } finally {
      master.getServerManager().removeServerFromDrainList(source.getServerName());
    }
    HRegion other = target.getRegions(OTHER).get(0);
    RegionInfo otherInfo = other.getRegionInfo();
    util.getAdmin().disableTable(OTHER);
    return otherInfo;
  }

  @Test
  public void testDelayedOldOpenAfterStoreReset() throws Exception {
    master.getAssignmentManager()
      .moveAsync(new RegionPlan(region, source.getServerName(), target.getServerName()))
      .get(30, TimeUnit.SECONDS);
    util.waitFor(30_000, () -> source.getRegion(region.getEncodedName()) == null
      && target.getRegion(region.getEncodedName()) != null);
    RegionInfo otherInfo = prepareDisabledOtherOnTarget();
    HMaster next = resetProcedureStore();
    long pid = submitNoop(next);
    while (pid < oldOpenPid - 10) {
      pid = submitNoop(next);
    }
    assertEquals(oldOpenPid - 10, pid);
    assertNull(executedProcedures(source).getIfPresent(pid + 2));
    next.getTableStateManager().setTableState(OTHER, TableState.State.ENABLED);
    next.getAssignmentManager().assignAsync(otherInfo, source.getServerName()).get(30,
      TimeUnit.SECONDS);
    util.waitFor(30_000, () -> source.getRegion(otherInfo.getEncodedName()) != null);
    assertNull(executedProcedures(source).getIfPresent(oldOpenPid));
    source.finishRegionProcedure(oldOpenPid, master.getMasterActiveTime());
    assertNull(executedProcedures(source).getIfPresent(oldOpenPid),
      "Completion from the earlier master must not poison the current PID cache");
    executedProcedures(source).invalidate(oldOpenPid);
    monitorLateOpen = true;
    source.getRSRpcServices().executeProcedures(null, oldOpen);
    waitForOpenExecutor(source);
    LOG.info("Store-reset delayed OPEN: oldPid={}, reopened={}, hosts={}", oldOpenPid,
      LATE_OPENS.get(), util.getMiniHBaseCluster().getRegions(NAME).size());
    assertEquals(0, LATE_OPENS.get());
    assertNull(source.getRegion(region.getEncodedName()));
    assertNotNull(target.getRegion(region.getEncodedName()));
    assertEquals(1, util.getMiniHBaseCluster().getRegions(NAME).size());
    try (Table table = util.getConnection().getTable(NAME)) {
      assertArrayEquals(ROW, table.get(new Get(ROW)).getValue(CF, ROW));
    }
  }

  private void assertAssignmentCompletes(HMaster next, RegionInfo info, long oldPid, boolean reused)
    throws Exception {
    util.waitFor(30_000, () -> newOpen != null);
    long pid = newOpen.getOpenRegion(0).getOpenInfo(0).getOpenProcId();
    assertEquals(reused, pid == oldPid);
    if (!reused) {
      assertTrue(pid < oldPid);
    }
    waitForOpenExecutor(source);
    ProcedureExecutor<MasterProcedureEnv> executor = next.getMasterProcedureExecutor();
    long result = util.waitFor(10_000, 100, false, () -> executor.isFinished(pid));
    LOG.info(
      "Store-reset OPEN: region={}, reused={}, oldPid={}, newPid={}, finished={}, state={}, hosts={}",
      info.getEncodedName(), reused, oldPid, pid, executor.isFinished(pid),
      next.getAssignmentManager().getRegionStates().getRegionState(info),
      util.getMiniHBaseCluster().getRegions(info.getTable()).size());
    assertTrue(util.getMiniHBaseCluster().getRegions(info.getTable()).size() <= 1,
      "The recovered assignment must not create duplicate hosts");
    assertTrue(result >= 0, "A legal OPEN after procedure store reset was rejected");
    util.waitUntilNoRegionsInTransition();
    assertTrue(next.getAssignmentManager().getRegionStates().getRegionState(info).isOpened());
    assertEquals(1, util.getMiniHBaseCluster().getRegions(info.getTable()).size());
    assertEquals(source.getServerName(),
      MetaTableAccessor.getRegionLocation(util.getConnection(), info).getServerName());
  }

  private static long submitNoop(HMaster server) throws Exception {
    ProcedureExecutor<MasterProcedureEnv> executor = server.getMasterProcedureExecutor();
    long pid = executor.submitProcedure(new TableNoopProcedure());
    util.waitFor(30_000, () -> executor.isFinished(pid));
    return pid;
  }

  private static void waitForOpenExecutor(HRegionServer rs) throws Exception {
    waitForExecutor(rs, ExecutorType.RS_OPEN_REGION);
  }

  private static void waitForExecutor(HRegionServer rs, ExecutorType type) throws Exception {
    ThreadPoolExecutor executor = rs.getExecutorService().getExecutorThreadPool(type);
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
}
