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
package org.apache.hadoop.hbase.procedure2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseCommonTestingUtil;
import org.apache.hadoop.hbase.procedure2.store.ProcedureStore;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.NonceKey;
import org.apache.hadoop.hbase.util.Threads;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestProcedureNonce {

  private static final Logger LOG = LoggerFactory.getLogger(TestProcedureNonce.class);

  private static final int PROCEDURE_EXECUTOR_SLOTS = 2;

  private static TestProcEnv procEnv;
  private static ProcedureExecutor<TestProcEnv> procExecutor;
  private static ProcedureStore procStore;

  private HBaseCommonTestingUtil htu;
  private FileSystem fs;
  private Path logDir;

  @BeforeEach
  public void setUp() throws IOException {
    htu = new HBaseCommonTestingUtil();
    Path testDir = htu.getDataTestDir();
    fs = testDir.getFileSystem(htu.getConfiguration());
    assertTrue(testDir.depth() > 1);

    logDir = new Path(testDir, "proc-logs");
    procEnv = new TestProcEnv();
    procStore = ProcedureTestingUtility.createStore(htu.getConfiguration(), logDir);
    procExecutor = new ProcedureExecutor<>(htu.getConfiguration(), procEnv, procStore);
    procExecutor.testing = new ProcedureExecutor.Testing();
    procStore.start(PROCEDURE_EXECUTOR_SLOTS);
    ProcedureTestingUtility.initAndStartWorkers(procExecutor, PROCEDURE_EXECUTOR_SLOTS, true);
  }

  @AfterEach
  public void tearDown() throws IOException {
    procExecutor.stop();
    procStore.stop(false);
    fs.delete(logDir, true);
  }

  @Test
  public void testCompletedProcWithSameNonce() throws Exception {
    final long nonceGroup = 123;
    final long nonce = 2222;

    // register the nonce
    final NonceKey nonceKey = procExecutor.createNonceKey(nonceGroup, nonce);
    assertFalse(procExecutor.registerNonce(nonceKey) >= 0);

    // Submit a proc and wait for its completion
    Procedure proc = new TestSingleStepProcedure();
    long procId = procExecutor.submitProcedure(proc, nonceKey);
    ProcedureTestingUtility.waitProcedure(procExecutor, procId);

    // Restart
    ProcedureTestingUtility.restart(procExecutor);
    ProcedureTestingUtility.waitProcedure(procExecutor, procId);

    // try to register a procedure with the same nonce
    // we should get back the old procId
    assertEquals(procId, procExecutor.registerNonce(nonceKey));

    Procedure<?> result = procExecutor.getResult(procId);
    ProcedureTestingUtility.assertProcNotFailed(result);
  }

  @Test
  public void testRunningProcWithSameNonce() throws Exception {
    final long nonceGroup = 456;
    final long nonce = 33333;

    // register the nonce
    final NonceKey nonceKey = procExecutor.createNonceKey(nonceGroup, nonce);
    assertFalse(procExecutor.registerNonce(nonceKey) >= 0);

    // Submit a proc and use a latch to prevent the step execution until we submitted proc2
    CountDownLatch latch = new CountDownLatch(1);
    TestSingleStepProcedure proc = new TestSingleStepProcedure();
    procEnv.setWaitLatch(latch);
    long procId = procExecutor.submitProcedure(proc, nonceKey);
    while (proc.step != 1) {
      Threads.sleep(25);
    }

    // try to register a procedure with the same nonce
    // we should get back the old procId
    assertEquals(procId, procExecutor.registerNonce(nonceKey));

    // complete the procedure
    latch.countDown();

    // Restart, the procedure is not completed yet
    ProcedureTestingUtility.restart(procExecutor);
    ProcedureTestingUtility.waitProcedure(procExecutor, procId);

    // try to register a procedure with the same nonce
    // we should get back the old procId
    assertEquals(procId, procExecutor.registerNonce(nonceKey));

    Procedure<?> result = procExecutor.getResult(procId);
    ProcedureTestingUtility.assertProcNotFailed(result);
  }

  @Test
  public void testSetFailureResultForNonce() throws IOException {
    final long nonceGroup = 234;
    final long nonce = 55555;

    // check and register the request nonce
    final NonceKey nonceKey = procExecutor.createNonceKey(nonceGroup, nonce);
    assertFalse(procExecutor.registerNonce(nonceKey) >= 0);

    procExecutor.setFailureResultForNonce(nonceKey, "testProc", User.getCurrent(),
      new IOException("test failure"));

    final long procId = procExecutor.registerNonce(nonceKey);
    Procedure<?> result = procExecutor.getResult(procId);
    ProcedureTestingUtility.assertProcFailed(result);
  }

  @Test
  public void testFailureResultsForNonceAreBounded() throws IOException {
    htu.getConfiguration().setInt(ProcedureExecutor.FAILED_NONCE_RESULTS_MAX_CONF_KEY, 2);
    final NonceKey[] nonceKeys = new NonceKey[3];
    for (int i = 0; i < nonceKeys.length; i++) {
      nonceKeys[i] = procExecutor.createNonceKey(345, 66666 + i);
      failBeforeSubmit(nonceKeys[i]);
    }

    // Failures within the bound remain cached for duplicate nonce lookups.
    for (int i = 0; i < 2; i++) {
      final long procId = procExecutor.registerNonce(nonceKeys[i]);
      assertTrue(procId >= 0);
      ProcedureTestingUtility.assertProcFailed(procExecutor.getResult(procId));
    }
    // Excess failures are not cached and their nonces are released.
    assertFalse(procExecutor.registerNonce(nonceKeys[2]) >= 0);
    procExecutor.unregisterNonceIfProcedureWasNotSubmitted(nonceKeys[2]);
  }

  @Test
  public void testEvictedFailureResultsForNonceFreeCapacity() throws Exception {
    htu.getConfiguration().setInt(ProcedureExecutor.FAILED_NONCE_RESULTS_MAX_CONF_KEY, 1);
    htu.getConfiguration().setInt(CompletedProcedureCleaner.CLEANER_INTERVAL_CONF_KEY, 100);
    // Restart so the cleaner adopts the shorter interval.
    ProcedureTestingUtility.restart(procExecutor);

    final NonceKey nonceKey1 = procExecutor.createNonceKey(456, 77777);
    failBeforeSubmit(nonceKey1);
    final long procId1 = procExecutor.registerNonce(nonceKey1);
    assertTrue(procId1 >= 0);
    ProcedureTestingUtility.assertProcFailed(procExecutor.getResult(procId1));

    final NonceKey nonceKey2 = procExecutor.createNonceKey(456, 77778);
    failBeforeSubmit(nonceKey2);
    assertFalse(procExecutor.registerNonce(nonceKey2) >= 0);
    procExecutor.unregisterNonceIfProcedureWasNotSubmitted(nonceKey2);

    // Evicting the cached failure frees capacity for subsequent pre-submission failures.
    htu.getConfiguration().setInt(ProcedureExecutor.EVICT_TTL_CONF_KEY, 0);
    htu.waitFor(10000, () -> procExecutor.getResult(procId1) == null);
    htu.getConfiguration().setInt(ProcedureExecutor.EVICT_TTL_CONF_KEY,
      ProcedureExecutor.DEFAULT_EVICT_TTL);
    failBeforeSubmit(nonceKey2);
    final long procId2 = procExecutor.registerNonce(nonceKey2);
    assertTrue(procId2 >= 0);
    ProcedureTestingUtility.assertProcFailed(procExecutor.getResult(procId2));
  }

  @Test
  public void testFailureAfterSubmitDoesNotUseFailureResultCapacity() throws Exception {
    htu.getConfiguration().setInt(ProcedureExecutor.FAILED_NONCE_RESULTS_MAX_CONF_KEY, 1);

    // Simulate a failure occurring after procedure submission while execution is still in flight.
    final NonceKey nonceKey1 = procExecutor.createNonceKey(567, 88888);
    assertFalse(procExecutor.registerNonce(nonceKey1) >= 0);
    final CountDownLatch latch = new CountDownLatch(1);
    procEnv.setWaitLatch(latch);
    final TestSingleStepProcedure proc = new TestSingleStepProcedure();
    final long procId1 = procExecutor.submitProcedure(proc, nonceKey1);
    procExecutor.setFailureResultForNonce(nonceKey1, "testProc", User.getCurrent(),
      new IOException("test failure"));
    procExecutor.unregisterNonceIfProcedureWasNotSubmitted(nonceKey1);
    latch.countDown();
    ProcedureTestingUtility.waitProcedure(procExecutor, procId1);
    ProcedureTestingUtility.assertProcNotFailed(procExecutor.getResult(procId1));
    assertEquals(procId1, procExecutor.registerNonce(nonceKey1));

    // In-flight procedures do not consume failed-nonce capacity, so a new failure can be cached.
    final NonceKey nonceKey2 = procExecutor.createNonceKey(567, 88889);
    failBeforeSubmit(nonceKey2);
    final long procId2 = procExecutor.registerNonce(nonceKey2);
    assertTrue(procId2 >= 0);
    ProcedureTestingUtility.assertProcFailed(procExecutor.getResult(procId2));
  }

  /**
   * Registers a nonce and records a submission failure for it.
   */
  private void failBeforeSubmit(NonceKey nonceKey) throws IOException {
    assertFalse(procExecutor.registerNonce(nonceKey) >= 0);
    procExecutor.setFailureResultForNonce(nonceKey, "testProc", User.getCurrent(),
      new IOException("test failure"));
    procExecutor.unregisterNonceIfProcedureWasNotSubmitted(nonceKey);
  }

  @Test
  public void testConcurrentNonceRegistration() throws IOException {
    testConcurrentNonceRegistration(true, 567, 44444);
  }

  @Test
  public void testConcurrentNonceRegistrationWithRollback() throws IOException {
    testConcurrentNonceRegistration(false, 890, 55555);
  }

  private void testConcurrentNonceRegistration(final boolean submitProcedure, final long nonceGroup,
    final long nonce) throws IOException {
    // register the nonce
    final NonceKey nonceKey = procExecutor.createNonceKey(nonceGroup, nonce);

    final AtomicReference<Throwable> t1Exception = new AtomicReference();
    final AtomicReference<Throwable> t2Exception = new AtomicReference();

    final CountDownLatch t1NonceRegisteredLatch = new CountDownLatch(1);
    final CountDownLatch t2BeforeNonceRegisteredLatch = new CountDownLatch(1);
    final Thread[] threads = new Thread[2];
    threads[0] = new Thread() {
      @Override
      public void run() {
        try {
          // release the nonce and wake t2
          assertFalse(procExecutor.registerNonce(nonceKey) >= 0,
            "unexpected already registered nonce");
          t1NonceRegisteredLatch.countDown();

          // hold the submission until t2 is registering the nonce
          t2BeforeNonceRegisteredLatch.await();
          Threads.sleep(1000);

          if (submitProcedure) {
            CountDownLatch latch = new CountDownLatch(1);
            TestSingleStepProcedure proc = new TestSingleStepProcedure();
            procEnv.setWaitLatch(latch);

            procExecutor.submitProcedure(proc, nonceKey);
            Threads.sleep(100);

            // complete the procedure
            latch.countDown();
          } else {
            procExecutor.unregisterNonceIfProcedureWasNotSubmitted(nonceKey);
          }
        } catch (Throwable e) {
          t1Exception.set(e);
        } finally {
          t1NonceRegisteredLatch.countDown();
          t2BeforeNonceRegisteredLatch.countDown();
        }
      }
    };

    threads[1] = new Thread() {
      @Override
      public void run() {
        try {
          // wait until t1 has registered the nonce
          t1NonceRegisteredLatch.await();

          // register the nonce
          t2BeforeNonceRegisteredLatch.countDown();
          assertFalse(procExecutor.registerNonce(nonceKey) < 0, "unexpected non registered nonce");
        } catch (Throwable e) {
          t2Exception.set(e);
        } finally {
          t1NonceRegisteredLatch.countDown();
          t2BeforeNonceRegisteredLatch.countDown();
        }
      }
    };

    for (int i = 0; i < threads.length; ++i) {
      threads[i].start();
    }

    for (int i = 0; i < threads.length; ++i) {
      Threads.shutdown(threads[i]);
    }

    ProcedureTestingUtility.waitNoProcedureRunning(procExecutor);
    assertNull(t1Exception.get());
    assertNull(t2Exception.get());
  }

  public static class TestSingleStepProcedure extends SequentialProcedure<TestProcEnv> {
    private int step = 0;

    public TestSingleStepProcedure() {
    }

    @Override
    protected Procedure[] execute(TestProcEnv env) throws InterruptedException {
      step++;
      env.waitOnLatch();
      LOG.debug("execute procedure {} step={}", this, step);
      step++;
      setResult(Bytes.toBytes(step));
      return null;
    }

    @Override
    protected void rollback(TestProcEnv env) {
    }

    @Override
    protected boolean abort(TestProcEnv env) {
      return true;
    }
  }

  private static class TestProcEnv {
    private CountDownLatch latch = null;

    /**
     * set/unset a latch. every procedure execute() step will wait on the latch if any.
     */
    public void setWaitLatch(CountDownLatch latch) {
      this.latch = latch;
    }

    public void waitOnLatch() throws InterruptedException {
      if (latch != null) {
        latch.await();
      }
    }
  }
}
