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
package org.apache.hadoop.hbase.security.access;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.locking.LockServiceClient;
import org.apache.hadoop.hbase.ipc.RpcClient;
import org.apache.hadoop.hbase.ipc.RpcClientFactory;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ServiceException;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.LockServiceProtos.LockHeartbeatRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.LockServiceProtos.LockHeartbeatResponse;
import org.apache.hadoop.hbase.shaded.protobuf.generated.LockServiceProtos.LockRequest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.LockServiceProtos.LockService;
import org.apache.hadoop.hbase.shaded.protobuf.generated.LockServiceProtos.LockType;

/**
 * Verifies authorization for heartbeat and release requests handled by the master lock service.
 */
@Tag(SecurityTests.TAG)
@Tag(MediumTests.TAG)
public class TestLockHeartbeatPermissions {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final String NAMESPACE = "lockns";
  private static final String OTHER_NAMESPACE = "otherlockns";
  private static final TableName TABLE = TableName.valueOf(NAMESPACE, "locktable");

  private static RpcClient rpcClient;
  private static User nsAdmin;
  private static User otherNsAdmin;
  private static User globalAdmin;
  private static User noPermsUser;

  @BeforeAll
  public static void setUp() throws Exception {
    Configuration conf = UTIL.getConfiguration();
    SecureTestUtil.enableSecurity(conf);
    SecureTestUtil.verifyConfiguration(conf);
    UTIL.startMiniCluster();
    UTIL.waitTableAvailable(PermissionStorage.ACL_TABLE_NAME.getName(), 30 * 1000);
    UTIL.getAdmin().createNamespace(NamespaceDescriptor.create(NAMESPACE).build());
    UTIL.getAdmin().createNamespace(NamespaceDescriptor.create(OTHER_NAMESPACE).build());
    UTIL.createTable(TABLE, Bytes.toBytes("f"));

    nsAdmin = User.createUserForTesting(conf, "lock_ns_admin", new String[0]);
    otherNsAdmin = User.createUserForTesting(conf, "lock_other_ns_admin", new String[0]);
    globalAdmin = User.createUserForTesting(conf, "lock_global_admin", new String[0]);
    noPermsUser = User.createUserForTesting(conf, "lock_no_perms", new String[0]);
    SecureTestUtil.grantOnNamespace(UTIL, nsAdmin.getShortName(), NAMESPACE,
      Permission.Action.ADMIN);
    SecureTestUtil.grantOnNamespace(UTIL, otherNsAdmin.getShortName(), OTHER_NAMESPACE,
      Permission.Action.ADMIN);
    SecureTestUtil.grantGlobal(UTIL, globalAdmin.getShortName(), Permission.Action.ADMIN);

    rpcClient = RpcClientFactory.createClient(conf, HConstants.CLUSTER_ID_DEFAULT);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    if (rpcClient != null) {
      rpcClient.close();
    }
    UTIL.shutdownMiniCluster();
  }

  private static LockService.BlockingInterface stub(User user) throws IOException {
    ServerName master = UTIL.getMiniHBaseCluster().getMaster().getServerName();
    return LockService.newBlockingStub(rpcClient.createBlockingRpcChannel(master, user, 60000));
  }

  private static long requestLock(User user, LockRequest request) throws Exception {
    return stub(user).requestLock(null, request).getProcId();
  }

  private static LockHeartbeatResponse heartbeat(User user, long procId, boolean keepAlive)
    throws IOException {
    try {
      return stub(user).lockHeartbeat(null,
        LockHeartbeatRequest.newBuilder().setProcId(procId).setKeepAlive(keepAlive).build());
    } catch (ServiceException e) {
      throw ProtobufUtil.handleRemoteException(e);
    }
  }

  private static void awaitLocked(User user, long procId) throws Exception {
    long deadline = EnvironmentEdgeManager.currentTime() + 30000;
    while (EnvironmentEdgeManager.currentTime() < deadline) {
      if (
        heartbeat(user, procId, true).getLockStatus() == LockHeartbeatResponse.LockStatus.LOCKED
      ) {
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("Lock " + procId + " was not acquired");
  }

  private static void assertDenied(User user, long procId, boolean keepAlive) {
    IOException e = assertThrows(IOException.class, () -> heartbeat(user, procId, keepAlive));
    assertTrue(e.toString().contains("AccessDeniedException"), e.toString());
  }

  private static LockRequest namespaceLock(String description) {
    return LockServiceClient.buildLockRequest(LockType.EXCLUSIVE, NAMESPACE, null, null,
      description, HConstants.NO_NONCE, HConstants.NO_NONCE);
  }

  @Test
  public void testNamespaceAdminHeartbeatsOwnNamespaceLock() throws Exception {
    long procId = requestLock(nsAdmin, namespaceLock("ns admin lock"));
    awaitLocked(nsAdmin, procId);
    assertEquals(LockHeartbeatResponse.LockStatus.LOCKED,
      heartbeat(nsAdmin, procId, true).getLockStatus());
    // Reject heartbeat and release attempts from users without permissions on this namespace.
    assertDenied(noPermsUser, procId, true);
    assertDenied(noPermsUser, procId, false);
    assertDenied(otherNsAdmin, procId, true);
    assertDenied(otherNsAdmin, procId, false);
    // Denied requests must not disturb the active lock before the owner releases it.
    assertEquals(LockHeartbeatResponse.LockStatus.LOCKED,
      heartbeat(nsAdmin, procId, true).getLockStatus());
    heartbeat(nsAdmin, procId, false);
  }

  @Test
  public void testGlobalAdminReleasesNamespaceLock() throws Exception {
    long procId = requestLock(nsAdmin, namespaceLock("lock released by global admin"));
    awaitLocked(nsAdmin, procId);
    heartbeat(globalAdmin, procId, true);
    heartbeat(globalAdmin, procId, false);
  }

  @Test
  public void testTableLockHeartbeatPermissions() throws Exception {
    long procId = requestLock(nsAdmin, LockServiceClient.buildLockRequest(LockType.EXCLUSIVE, null,
      TABLE, null, "table lock", HConstants.NO_NONCE, HConstants.NO_NONCE));
    awaitLocked(nsAdmin, procId);
    assertDenied(noPermsUser, procId, true);
    assertDenied(otherNsAdmin, procId, false);
    heartbeat(globalAdmin, procId, true);
    heartbeat(nsAdmin, procId, false);
  }
}
