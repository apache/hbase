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
package org.apache.hadoop.hbase.zookeeper;

import static org.hamcrest.CoreMatchers.hasItems;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Abortable;
import org.apache.hadoop.hbase.HBaseZKTestingUtility;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.ZooKeeperConnectionException;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.ZKTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;

@Tag(ZKTests.TAG)
@Tag(MediumTests.TAG)
public class TestRegionServerAddressTracker {

  private static final Logger LOG = LoggerFactory.getLogger(TestRegionServerAddressTracker.class);

  private static final HBaseZKTestingUtility TEST_UTIL = new HBaseZKTestingUtility();

  private ZKWatcher zk;

  private RegionServerAddressTracker tracker;

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    TEST_UTIL.startMiniZKCluster();
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    TEST_UTIL.shutdownMiniZKCluster();
  }

  @BeforeEach
  public void setUp(TestInfo testInfo)
    throws ZooKeeperConnectionException, IOException, KeeperException {
    TEST_UTIL.getConfiguration().set(HConstants.ZOOKEEPER_ZNODE_PARENT,
      "/" + testInfo.getDisplayName());
    zk = new ZKWatcher(TEST_UTIL.getConfiguration(), testInfo.getDisplayName(), null);
    ZKUtil.createWithParents(zk, zk.getZNodePaths().rsZNode);
    tracker = new RegionServerAddressTracker(zk, new WarnOnlyAbortable());
  }

  @AfterEach
  public void tearDown() throws IOException {
    Closeables.close(zk, true);
  }

  @Test
  public void test() throws KeeperException {
    ServerName rs1 = ServerName.valueOf("127.0.0.1", 16000, EnvironmentEdgeManager.currentTime());
    ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(zk.getZNodePaths().rsZNode, rs1.toString()));
    TEST_UTIL.waitFor(10000, () -> tracker.getRegionServers().size() == 1);
    assertEquals(rs1, tracker.getRegionServers().get(0));

    ServerName rs2 = ServerName.valueOf("127.0.0.2", 16000, EnvironmentEdgeManager.currentTime());
    ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(zk.getZNodePaths().rsZNode, rs2.toString()));
    TEST_UTIL.waitFor(10000, () -> tracker.getRegionServers().size() == 2);
    assertThat(tracker.getRegionServers(), hasItems(rs1, rs2));

    ZKUtil.deleteNode(zk, ZNodePaths.joinZNode(zk.getZNodePaths().rsZNode, rs1.toString()));
    TEST_UTIL.waitFor(10000, () -> tracker.getRegionServers().size() == 1);
    assertEquals(rs2, tracker.getRegionServers().get(0));

    ZKUtil.deleteNode(zk, ZNodePaths.joinZNode(zk.getZNodePaths().rsZNode, rs2.toString()));
    TEST_UTIL.waitFor(10000, () -> tracker.getRegionServers().isEmpty());
  }

  @Test
  public void testRegionServersZNodeCreatedAfterStart() throws Exception {
    try (ZKWatcher watcher = createWatcherWithoutRegionServersZNode("/created-after-start")) {
      RegionServerAddressTracker lateTracker =
        new RegionServerAddressTracker(watcher, new WarnOnlyAbortable());
      assertTrue(lateTracker.getRegionServers().isEmpty());

      String rsZNode = watcher.getZNodePaths().rsZNode;
      ServerName rs1 = ServerName.valueOf("127.0.0.1", 16000, EnvironmentEdgeManager.currentTime());
      ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(rsZNode, rs1.toString()));
      TEST_UTIL.waitFor(10000, () -> lateTracker.getRegionServers().size() == 1);
      assertEquals(rs1, lateTracker.getRegionServers().get(0));

      // The children watch must be in place too, not only the one-off load on creation.
      ServerName rs2 = ServerName.valueOf("127.0.0.2", 16000, EnvironmentEdgeManager.currentTime());
      ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(rsZNode, rs2.toString()));
      TEST_UTIL.waitFor(10000, () -> lateTracker.getRegionServers().size() == 2);
      assertThat(lateTracker.getRegionServers(), hasItems(rs1, rs2));
    }
  }

  @Test
  public void testRegionServersZNodeCreatedWhileSettingWatch() throws Exception {
    try (ZKWatcher watcher = createWatcherWithoutRegionServersZNode("/created-while-watching")) {
      String rsZNode = watcher.getZNodePaths().rsZNode;
      ServerName rs1 = ServerName.valueOf("127.0.0.1", 16000, EnvironmentEdgeManager.currentTime());
      // Create the znode after the tracker found it missing, right before it checks for existence.
      RecoverableZooKeeper recoverableZk = spy(watcher.getRecoverableZooKeeper());
      doAnswer(invocation -> {
        ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(rsZNode, rs1.toString()));
        return invocation.callRealMethod();
      }).when(recoverableZk).exists(eq(rsZNode), any(Watcher.class));
      ZKWatcher spiedWatcher = spy(watcher);
      doReturn(recoverableZk).when(spiedWatcher).getRecoverableZooKeeper();

      RegionServerAddressTracker lateTracker =
        new RegionServerAddressTracker(spiedWatcher, new WarnOnlyAbortable());
      // No creation event will arrive, so the constructor itself has to pick up the region server.
      assertEquals(Collections.singletonList(rs1), lateTracker.getRegionServers());
    }
  }

  @Test
  public void testInitialLoadDoesNotOverwriteNewerList() throws Exception {
    String rsZNode = zk.getZNodePaths().rsZNode;
    ServerName rs1 = ServerName.valueOf("127.0.0.1", 16000, EnvironmentEdgeManager.currentTime());
    AtomicBoolean initialLoad = new AtomicBoolean(true);
    RecoverableZooKeeper recoverableZk = spy(zk.getRecoverableZooKeeper());
    doAnswer(invocation -> {
      Object children = invocation.callRealMethod();
      if (initialLoad.compareAndSet(true, false)) {
        // The initial load has read an empty list. Add a region server, and give the ZK event time
        // to load the newer list before the initial load goes on.
        ZKUtil.createWithParents(zk, ZNodePaths.joinZNode(rsZNode, rs1.toString()));
        Thread.sleep(1000);
      }
      return children;
    }).when(recoverableZk).getChildren(eq(rsZNode), any(Watcher.class));
    ZKWatcher spiedWatcher = spy(zk);
    doReturn(recoverableZk).when(spiedWatcher).getRecoverableZooKeeper();

    RegionServerAddressTracker racingTracker =
      new RegionServerAddressTracker(spiedWatcher, new WarnOnlyAbortable());
    TEST_UTIL.waitFor(10000, () -> racingTracker.getRegionServers().size() == 1);
    assertEquals(rs1, racingTracker.getRegionServers().get(0));
  }

  private ZKWatcher createWatcherWithoutRegionServersZNode(String baseZNode) throws Exception {
    Configuration conf = new Configuration(TEST_UTIL.getConfiguration());
    conf.set(HConstants.ZOOKEEPER_ZNODE_PARENT, baseZNode);
    ZKWatcher watcher = new ZKWatcher(conf, baseZNode, null);
    assertEquals(-1, ZKUtil.checkExists(watcher, watcher.getZNodePaths().rsZNode));
    return watcher;
  }

  private static final class WarnOnlyAbortable implements Abortable {
    @Override
    public void abort(String why, Throwable e) {
      LOG.warn("RegionServerAddressTracker received abort, ignoring.  Reason: {}", why, e);
    }

    @Override
    public boolean isAborted() {
      return false;
    }
  }
}
