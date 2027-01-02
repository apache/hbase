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
package org.apache.hadoop.hbase.security.token;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Abortable;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.zookeeper.ZKUtil;
import org.apache.hadoop.hbase.zookeeper.ZKWatcher;
import org.apache.hadoop.security.token.SecretManager.InvalidToken;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Verifies on-demand ZooKeeper key reloads in {@link AuthenticationTokenSecretManager} when
 * validating tokens signed with an unknown key id.
 */
@Tag(SecurityTests.TAG)
@Tag(MediumTests.TAG)
public class TestAuthenticationTokenSecretManagerKeyRefresh {

  private static final long HOUR = 60 * 60 * 1000;

  private static HBaseTestingUtil TEST_UTIL;

  private final List<AuthenticationTokenSecretManager> managers = new ArrayList<>();
  private final List<ZKWatcher> watchers = new ArrayList<>();

  private static class MockAbortable implements Abortable {
    private volatile boolean abort;

    @Override
    public void abort(String reason, Throwable e) {
      abort = true;
    }

    @Override
    public boolean isAborted() {
      return abort;
    }
  }

  @BeforeAll
  public static void setUpBeforeClass() throws Exception {
    TEST_UTIL = new HBaseTestingUtil();
    TEST_UTIL.startMiniZKCluster();
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    TEST_UTIL.shutdownMiniZKCluster();
  }

  @AfterEach
  public void tearDown() {
    for (AuthenticationTokenSecretManager manager : managers) {
      manager.stop();
    }
    for (ZKWatcher watcher : watchers) {
      watcher.close();
    }
  }

  private static Configuration newConf(TestInfo testInfo, long refreshMinInterval) {
    Configuration conf = HBaseConfiguration.create(TEST_UTIL.getConfiguration());
    conf.set("zookeeper.znode.tokenauth.parent", testInfo.getTestMethod().get().getName());
    conf.setLong(AuthenticationTokenSecretManager.KEY_REFRESH_MIN_INTERVAL_KEY, refreshMinInterval);
    return conf;
  }

  private ZKWatcher newZK(Configuration conf, String name, Abortable abortable) throws Exception {
    ZKWatcher zk = new ZKWatcher(conf, name, abortable);
    watchers.add(zk);
    return zk;
  }

  private AuthenticationTokenSecretManager newManager(Configuration conf, String name,
    Abortable abortable) throws Exception {
    AuthenticationTokenSecretManager manager =
      new AuthenticationTokenSecretManager(conf, newZK(conf, name, abortable), name, HOUR, HOUR);
    managers.add(manager);
    return manager;
  }

  /** Starts a secret manager as leader and waits until its initial key is published. */
  private AuthenticationTokenSecretManager startLeader(Configuration conf) throws Exception {
    AuthenticationTokenSecretManager leader = newManager(conf, "leader", new MockAbortable());
    leader.start();
    TEST_UTIL.waitFor(30000, () -> leader.isMaster() && leader.getCurrentKey() != null);
    return leader;
  }

  /**
   * Creates a stopped follower manager without active watches so keys are only populated through on
   * demand reloads during token validation.
   */
  private AuthenticationTokenSecretManager newFollower(Configuration conf, String name,
    Abortable abortable) throws Exception {
    AuthenticationTokenSecretManager follower = newManager(conf, name, abortable);
    follower.stop();
    return follower;
  }

  private static AuthenticationTokenIdentifier newIdentifier(int keyId) {
    AuthenticationTokenIdentifier ident = new AuthenticationTokenIdentifier("user");
    long now = EnvironmentEdgeManager.currentTime();
    ident.setKeyId(keyId);
    ident.setIssueDate(now);
    ident.setExpirationDate(now + HOUR);
    return ident;
  }

  @Test
  public void testZooKeeperErrorFailsLookup(TestInfo testInfo) throws Exception {
    Configuration conf = newConf(testInfo, 0);
    MockAbortable abortable = new MockAbortable();
    AuthenticationTokenSecretManager follower = newFollower(conf, "follower", abortable);
    ZKWatcher zk = watchers.get(watchers.size() - 1);
    String keysParent = new ZKSecretWatcher(conf, zk, follower).getKeysParentZNode();
    ZKUtil.createWithParents(zk, keysParent);
    // Restrict the keys znode ACL to trigger a ZooKeeper read failure during reload.
    zk.getRecoverableZooKeeper().setAcl(keysParent,
      Collections.singletonList(new ACL(ZooDefs.Perms.ADMIN, ZooDefs.Ids.ANYONE_ID_UNSAFE)), -1);
    try {
      assertThrows(InvalidToken.class, () -> follower.retrievePassword(newIdentifier(1)));
      assertFalse(abortable.isAborted());
      assertFalse(zk.isAborted());
    } finally {
      zk.getRecoverableZooKeeper().setAcl(keysParent, ZooDefs.Ids.OPEN_ACL_UNSAFE, -1);
    }
  }

  @Test
  public void testUnknownKeyReloadIsRateLimited(TestInfo testInfo) throws Exception {
    AuthenticationTokenSecretManager leader = startLeader(newConf(testInfo, 0));
    AuthenticationTokenSecretManager follower =
      newFollower(newConf(testInfo, HOUR), "follower", new MockAbortable());

    AuthenticationTokenIdentifier ident1 = newIdentifier(leader.getCurrentKey().getKeyId());
    assertArrayEquals(leader.retrievePassword(ident1), follower.retrievePassword(ident1));

    leader.rollCurrentKey();
    AuthenticationTokenIdentifier ident2 = newIdentifier(leader.getCurrentKey().getKeyId());
    assertNotEquals(ident1.getKeyId(), ident2.getKeyId());
    // Rate limiting suppresses another reload until the minimum interval elapses.
    assertThrows(InvalidToken.class, () -> follower.retrievePassword(ident2));

    // Disabling the minimum interval allows immediate on demand reloads.
    AuthenticationTokenSecretManager other =
      newFollower(newConf(testInfo, 0), "other", new MockAbortable());
    assertArrayEquals(leader.retrievePassword(ident2), other.retrievePassword(ident2));
    assertArrayEquals(leader.retrievePassword(ident1), other.retrievePassword(ident1));
  }

  @Test
  public void testKeyFromNotificationIsUsedWithinInterval(TestInfo testInfo) throws Exception {
    AuthenticationTokenSecretManager leader = startLeader(newConf(testInfo, 0));
    AuthenticationTokenSecretManager follower =
      newManager(newConf(testInfo, HOUR), "follower", new MockAbortable());
    follower.start();
    int keyId1 = leader.getCurrentKey().getKeyId();
    TEST_UTIL.waitFor(30000, () -> follower.getKey(keyId1) != null);

    // Trigger an on demand reload with a nonexistent key id to consume the refresh interval.
    assertThrows(InvalidToken.class, () -> follower.retrievePassword(newIdentifier(keyId1 + 100)));

    leader.rollCurrentKey();
    int keyId2 = leader.getCurrentKey().getKeyId();
    TEST_UTIL.waitFor(30000, () -> follower.getKey(keyId2) != null);
    AuthenticationTokenIdentifier ident2 = newIdentifier(keyId2);
    assertArrayEquals(leader.retrievePassword(ident2), follower.retrievePassword(ident2));
  }
}
