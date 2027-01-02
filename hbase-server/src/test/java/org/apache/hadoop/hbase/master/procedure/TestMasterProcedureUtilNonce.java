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
package org.apache.hadoop.hbase.master.procedure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.master.MasterServices;
import org.apache.hadoop.hbase.procedure2.ProcedureExecutor;
import org.apache.hadoop.hbase.procedure2.ProcedureTestingUtility;
import org.apache.hadoop.hbase.procedure2.store.NoopProcedureStore;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.NonceKey;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies nonce failure caching behavior in {@link MasterProcedureUtil#submitProcedure} when a
 * request fails before procedure submission.
 */
@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestMasterProcedureUtilNonce {

  private static final long NONCE_GROUP = 1234;

  private MasterServices master;
  private ProcedureExecutor<MasterProcedureEnv> procExec;

  @BeforeEach
  public void setUp() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    MasterProcedureEnv env = mock(MasterProcedureEnv.class);
    when(env.getRequestUser()).thenReturn(User.getCurrent());
    procExec = new ProcedureExecutor<>(conf, env, new NoopProcedureStore());
    master = mock(MasterServices.class);
    when(master.getMasterProcedureExecutor()).thenReturn(procExec);
  }

  private long submit(long nonce, AtomicInteger runs, IOException failure) throws IOException {
    return MasterProcedureUtil
      .submitProcedure(new MasterProcedureUtil.NonceProcedureRunnable(master, NONCE_GROUP, nonce) {
        @Override
        protected void run() throws IOException {
          runs.incrementAndGet();
          throw failure;
        }

        @Override
        protected String getDescription() {
          return "TestProcedure";
        }
      });
  }

  @Test
  public void testAccessDeniedFailureNotRetained() throws IOException {
    final long nonce = 1;
    final NonceKey nonceKey = procExec.createNonceKey(NONCE_GROUP, nonce);
    final AtomicInteger runs = new AtomicInteger();
    assertThrows(AccessDeniedException.class,
      () -> submit(nonce, runs, new AccessDeniedException("denied")));
    assertEquals(1, runs.get());

    // Access denial must release the nonce without retaining a failed procedure result.
    final long procId = procExec.registerNonce(nonceKey);
    assertFalse(procId >= 0);
    procExec.unregisterNonceIfProcedureWasNotSubmitted(nonceKey);
    assertEquals(0, procExec.getProcedures().size());

    // Retrying with the same nonce executes the submission check again.
    assertThrows(AccessDeniedException.class,
      () -> submit(nonce, runs, new AccessDeniedException("denied")));
    assertEquals(2, runs.get());
  }

  @Test
  public void testOtherFailureRetained() throws IOException {
    final long nonce = 2;
    final NonceKey nonceKey = procExec.createNonceKey(NONCE_GROUP, nonce);
    final AtomicInteger runs = new AtomicInteger();
    assertThrows(DoNotRetryIOException.class,
      () -> submit(nonce, runs, new DoNotRetryIOException("failed")));
    assertEquals(1, runs.get());

    // Non-access failures remain cached and short circuit retries carrying the same nonce.
    final long procId = procExec.registerNonce(nonceKey);
    assertTrue(procId >= 0);
    ProcedureTestingUtility.assertProcFailed(procExec.getResult(procId));
    assertEquals(procId, submit(nonce, runs, new DoNotRetryIOException("failed")));
    assertEquals(1, runs.get());
  }
}
