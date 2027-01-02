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
package org.apache.hadoop.hbase.regionserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.Stoppable;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.wal.WAL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reproduces and verifies the fix for the ServerNonceManager startOperation race and the
 * HRegion.doMiniBatchMutate finally-block RowLock + updatesLock leak on upstream master.
 */
@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestNonceFailureRowLockLeak {

  private static final Logger LOG = LoggerFactory.getLogger(TestNonceFailureRowLockLeak.class);

  private static final byte[] FAMILY = Bytes.toBytes("c");
  private static final byte[] QUAL = Bytes.toBytes("cnt");
  private static final byte[] ROW = Bytes.toBytes("test-row-1");

  private HBaseTestingUtil testUtil;
  private Configuration conf;
  private HRegion region;
  private WAL wal;
  private String methodName;

  @BeforeEach
  public void setUp(TestInfo testInfo) {
    methodName = testInfo.getTestMethod().map(m -> m.getName()).orElse("test");
    testUtil = new HBaseTestingUtil();
    conf = testUtil.getConfiguration();
    conf.setInt("hbase.rowlock.wait.duration", 500);
    conf.setInt("hbase.hstore.report.period", 0);
  }

  @AfterEach
  public void tearDown() throws Exception {
    if (region != null) {
      try {
        region.setTimeoutForWriteLock(1);
        region.close(true);
      } catch (Throwable t) {
        LOG.warn("Ignoring teardown close failure: {}", t.toString());
      }
      region = null;
    }
    if (wal != null) {
      try {
        wal.close();
      } catch (Throwable t) {
        LOG.warn("Ignoring WAL close failure: {}", t.toString());
      }
      wal = null;
    }
    testUtil.cleanupTestDir();
  }

  private Stoppable createStoppable() {
    Stoppable stoppable = Mockito.mock(Stoppable.class);
    Mockito.when(stoppable.isStopped()).thenReturn(false);
    return stoppable;
  }

  @SuppressWarnings({ "rawtypes", "unchecked" })
  private void installPutIfAbsentPauseHook(ServerNonceManager nm, CountDownLatch afterPutIfAbsent,
    CountDownLatch allowResume) throws Exception {
    Field noncesField = ServerNonceManager.class.getDeclaredField("nonces");
    noncesField.setAccessible(true);
    AtomicBoolean armed = new AtomicBoolean(true);
    ConcurrentHashMap hookMap = new ConcurrentHashMap() {
      @Override
      public Object putIfAbsent(Object key, Object value) {
        Object existing = super.putIfAbsent(key, value);
        if (existing != null && armed.compareAndSet(true, false)) {
          afterPutIfAbsent.countDown();
          try {
            allowResume.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        return existing;
      }
    };
    noncesField.set(nm, hookMap);
  }

  private ReentrantReadWriteLock getUpdatesLock(HRegion r) throws Exception {
    Field f = HRegion.class.getDeclaredField("updatesLock");
    f.setAccessible(true);
    return (ReentrantReadWriteLock) f.get(r);
  }

  private HRegion openTestRegion(ServerNonceManager nonceManager) throws Exception {
    RegionServerAccounting rsAccounting = new RegionServerAccounting(conf);
    RegionServerServices rs = Mockito.mock(RegionServerServices.class);
    ChunkCreator.initialize(MemStoreLAB.CHUNK_SIZE_DEFAULT, false, 0, 0, 0, null,
      MemStoreLAB.INDEX_CHUNK_SIZE_PERCENTAGE_DEFAULT);
    Mockito.when(rs.getRegionServerAccounting()).thenReturn(rsAccounting);
    Mockito.when(rs.isAborted()).thenReturn(false);
    Mockito.when(rs.getNonceManager()).thenReturn(nonceManager);
    Mockito.when(rs.getServerName()).thenReturn(ServerName.valueOf("test-rs", 60020, 1L));
    Mockito.when(rs.getConfiguration()).thenReturn(conf);

    TableName tableName = TableName.valueOf("test_nonce_rowlock_" + methodName);
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(tableName)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.newBuilder(FAMILY).build()).build();
    RegionInfo info = RegionInfoBuilder.newBuilder(htd.getTableName()).build();
    Path logDir = testUtil.getDataTestDirOnTestFS(methodName + ".log");
    wal = HBaseTestingUtil.createWal(conf, logDir, info);
    Path rootDir = testUtil.getDataTestDir();
    Path tableDir = CommonFSUtils.getTableDir(rootDir, info.getTable());
    HRegionFileSystem.createRegionOnFileSystem(conf, testUtil.getTestFileSystem(), tableDir, info);
    HRegion r = HRegion.newHRegion(tableDir, wal, testUtil.getTestFileSystem(), conf, info, htd, rs,
      rs.getKeyManagementService());
    r.initialize();
    return r;
  }

  @Test
  public void testStartOperationRaceWithFailedEndOperation() throws Exception {
    ServerNonceManager nm = new ServerNonceManager(conf);
    CountDownLatch afterPutIfAbsent = new CountDownLatch(1);
    CountDownLatch allowResume = new CountDownLatch(1);
    installPutIfAbsentPauseHook(nm, afterPutIfAbsent, allowResume);

    final long group = 100L;
    final long nonce = 42L;
    Stoppable stoppable = createStoppable();

    assertTrue(nm.startOperation(group, nonce, stoppable));

    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> retryFuture = exec.submit(() -> nm.startOperation(group, nonce, stoppable));
      assertTrue(afterPutIfAbsent.await(5, TimeUnit.SECONDS),
        "Thread B did not reach putIfAbsent hook");

      nm.endOperation(group, nonce, false);
      allowResume.countDown();

      assertTrue(retryFuture.get(5, TimeUnit.SECONDS), "Retry must be allowed to proceed");

      nm.addMvccToOperationContext(group, nonce, 12345L);
      nm.endOperation(group, nonce, true);

      assertFalse(nm.startOperation(group, nonce, stoppable),
        "Duplicate retry after success must return false");
      assertEquals(12345L, nm.getMvccFromOperationContext(group, nonce));
    } finally {
      exec.shutdownNow();
    }
  }

  @Test
  public void testEndToEndNonceRaceLeaksRowLockOnIncrement() throws Exception {
    ServerNonceManager nm = new ServerNonceManager(conf);
    CountDownLatch afterPutIfAbsent = new CountDownLatch(1);
    CountDownLatch allowResume = new CountDownLatch(1);
    installPutIfAbsentPauseHook(nm, afterPutIfAbsent, allowResume);

    region = openTestRegion(nm);
    final long group = 200L;
    final long nonce = 99L;
    Stoppable stoppable = createStoppable();

    assertTrue(nm.startOperation(group, nonce, stoppable));

    ExecutorService exec = Executors.newFixedThreadPool(2);
    try {
      AtomicReference<Throwable> retryErr = new AtomicReference<>();
      Future<?> retryFuture = exec.submit(() -> {
        try {
          // On master, HRegion.increment() invokes ServerNonceManager.startOperation /
          // endOperation internally inside MutationBatchOperation.
          Increment inc = new Increment(ROW);
          inc.addColumn(FAMILY, QUAL, 1L);
          region.increment(inc, group, nonce);
        } catch (Throwable t) {
          retryErr.set(t);
        }
      });

      assertTrue(afterPutIfAbsent.await(5, TimeUnit.SECONDS),
        "Retry thread did not hit putIfAbsent race window");
      nm.endOperation(group, nonce, false);
      allowResume.countDown();
      retryFuture.get(10, TimeUnit.SECONDS);

      int lockedRowsCount = region.getLockedRows().size();
      int regionReadLockCount = region.getReadLockCount();
      ReentrantReadWriteLock updatesLock = getUpdatesLock(region);
      int updatesReadLockCount = updatesLock.getReadLockCount();
      boolean canAcquireFlushLock = updatesLock.writeLock().tryLock();
      if (canAcquireFlushLock) {
        updatesLock.writeLock().unlock();
      }

      Future<Throwable> otherThreadLock = exec.submit(() -> {
        try {
          Region.RowLock rl = region.getRowLock(ROW, true);
          rl.release();
          return null;
        } catch (Throwable t) {
          return t;
        }
      });
      Throwable putErr = otherThreadLock.get(5, TimeUnit.SECONDS);

      LOG.info(
        "E2E nonce race check: retryErr={}, lockedRows={}, regionReadLockCount={}, "
          + "updatesReadLockCount={}, canAcquireFlushLock={}, otherThreadLockErr={}",
        retryErr.get(), lockedRowsCount, regionReadLockCount, updatesReadLockCount,
        canAcquireFlushLock, putErr);

      assertNull(retryErr.get(),
        "Retry increment+nonce must succeed without error: " + retryErr.get());
      assertEquals(0, lockedRowsCount, "RowLock must NOT leak");
      assertEquals(0, regionReadLockCount, "Region close readLock must NOT leak");
      assertEquals(0, updatesReadLockCount, "updatesLock readLock must NOT leak (blocks flush!)");
      assertTrue(canAcquireFlushLock, "Flush updatesLock.writeLock must be acquirable");
      assertNull(putErr, "RowLock acquisition on another thread must NOT time out: " + putErr);
    } finally {
      exec.shutdownNow();
    }
  }

  @Test
  public void testAddMvccFailureMustNotLeakRowLockOrRegionLocks() throws Exception {
    ServerNonceManager failingNm = new ServerNonceManager(conf) {
      @Override
      public void addMvccToOperationContext(long group, long nonce, long mvcc) {
        throw new NullPointerException("simulated nonce NPE after mvcc.completeAndWait");
      }
    };

    region = openTestRegion(failingNm);
    Increment inc = new Increment(ROW);
    inc.addColumn(FAMILY, QUAL, 5L);

    Throwable caught = null;
    try {
      region.increment(inc, 300L, 777L);
    } catch (Throwable t) {
      caught = t;
    }

    int lockedRowsCount = region.getLockedRows().size();
    int regionReadLockCount = region.getReadLockCount();
    ReentrantReadWriteLock updatesLock = getUpdatesLock(region);
    int updatesReadLockCount = updatesLock.getReadLockCount();
    boolean canAcquireFlushLock = updatesLock.writeLock().tryLock();
    if (canAcquireFlushLock) {
      updatesLock.writeLock().unlock();
    }

    ExecutorService exec = Executors.newSingleThreadExecutor();
    Throwable putErr;
    try {
      putErr = exec.submit(() -> {
        try {
          Region.RowLock rl = region.getRowLock(ROW, true);
          rl.release();
          return null;
        } catch (Throwable t) {
          return t;
        }
      }).get(5, TimeUnit.SECONDS);
    } finally {
      exec.shutdownNow();
    }

    Result getRes = region.get(new Get(ROW));
    long val = Bytes.toLong(getRes.getValue(FAMILY, QUAL));

    LOG.info(
      "Post-MVCC failure check: caught={}, lockedRows={}, regionReadLockCount={}, "
        + "updatesReadLockCount={}, canAcquireFlushLock={}, otherThreadLockErr={}, persistedVal={}",
      caught, lockedRowsCount, regionReadLockCount, updatesReadLockCount, canAcquireFlushLock,
      putErr, val);

    assertTrue(caught instanceof NullPointerException,
      "Expected original NPE rather than MVCC 'There is no first!', got: " + caught);
    assertEquals(0, lockedRowsCount, "RowLock must NOT leak after post-MVCC exception");
    assertEquals(0, regionReadLockCount, "Region close readLock must NOT leak");
    assertEquals(0, updatesReadLockCount, "updatesLock readLock must NOT leak");
    assertTrue(canAcquireFlushLock, "Flush updatesLock.writeLock must be acquirable");
    assertNull(putErr, "Other thread Put must succeed immediately: " + putErr);
    assertEquals(5L, val);
  }
}
