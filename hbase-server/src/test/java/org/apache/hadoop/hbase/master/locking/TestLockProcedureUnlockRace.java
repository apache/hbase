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
package org.apache.hadoop.hbase.master.locking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.procedure2.LockType;
import org.apache.hadoop.hbase.procedure2.ProcedureSuspendedException;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link LockProcedure} does not lose an unlock notification arriving concurrently
 * with suspension in {@code execute()}.
 * <p>
 * Holding the procedure event monitor stalls {@code execute()} after the acquire latch opens so a
 * concurrent {@code unlock()} runs before suspension, ensuring the procedure completes immediately
 * once the monitor is released rather than suspending until timeout.
 */
@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestLockProcedureUnlockRace {

  private static final long WAIT_MS = 30000;

  private enum Outcome {
    FINISHED,
    SUSPENDED,
    FAILED
  }

  @Test
  public void testUnlockWhileExecuteIsAboutToSuspend() throws Exception {
    CountDownLatch lockAcquired = new CountDownLatch(1);
    LockProcedure proc = new LockProcedure(HBaseConfiguration.create(),
      TableName.valueOf("testUnlockRace"), LockType.EXCLUSIVE, "test", lockAcquired);
    // Initialize the heartbeat so execute() does not exit immediately due to lock expiration.
    proc.updateHeartBeat();
    Object event = getEvent(proc);

    AtomicReference<Outcome> outcome = new AtomicReference<>();
    AtomicReference<Throwable> error = new AtomicReference<>();
    Thread executor = new Thread(() -> {
      try {
        outcome.set(proc.execute(null) == null ? Outcome.FINISHED : Outcome.FAILED);
      } catch (ProcedureSuspendedException e) {
        outcome.set(Outcome.SUSPENDED);
      } catch (Throwable t) {
        error.set(t);
        outcome.set(Outcome.FAILED);
      }
    }, "LockProcedure-execute");
    executor.setDaemon(true);

    synchronized (event) {
      executor.start();
      // Wait for execute() to release the acquire latch and block on the event monitor.
      assertTrue(lockAcquired.await(WAIT_MS, TimeUnit.MILLISECONDS));
      waitUntilBlockedOn(executor, event);
      // Unlock before the procedure suspends; env is unused because no wakeup is scheduled.
      proc.unlock(null);
    }

    executor.join(WAIT_MS);
    assertFalse(executor.isAlive(), "execute() did not return");
    assertEquals(Outcome.FINISHED, outcome.get(),
      () -> "execute() must finish after an unlock that arrived before it suspended"
        + (error.get() == null ? "" : "; execute() threw " + error.get()));
  }

  private static Object getEvent(LockProcedure proc) throws ReflectiveOperationException {
    Field field = LockProcedure.class.getDeclaredField("event");
    field.setAccessible(true);
    return field.get(proc);
  }

  private static void waitUntilBlockedOn(Thread thread, Object monitor)
    throws InterruptedException {
    ThreadMXBean threads = ManagementFactory.getThreadMXBean();
    long deadline = EnvironmentEdgeManager.currentTime() + WAIT_MS;
    while (EnvironmentEdgeManager.currentTime() < deadline) {
      ThreadInfo info = threads.getThreadInfo(thread.getId());
      LockInfo lock = info == null ? null : info.getLockInfo();
      if (
        info != null && info.getThreadState() == Thread.State.BLOCKED && lock != null
          && lock.getIdentityHashCode() == System.identityHashCode(monitor)
          && info.getLockOwnerId() == Thread.currentThread().getId()
      ) {
        return;
      }
      Thread.sleep(10);
    }
    fail(thread.getName() + " did not block on the procedure event");
  }
}
