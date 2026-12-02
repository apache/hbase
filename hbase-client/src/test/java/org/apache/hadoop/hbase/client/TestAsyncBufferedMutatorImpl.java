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
package org.apache.hadoop.hbase.client;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.Waiter;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.io.netty.util.HashedWheelTimer;
import org.apache.hbase.thirdparty.io.netty.util.TimerTask;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncBufferedMutatorImpl {

  private static final Configuration CONF = HBaseConfiguration.create();

  private static final byte[] FAMILY = Bytes.toBytes("cf");

  private static final byte[] QUALIFIER = Bytes.toBytes("cq");

  private HashedWheelTimer timer;

  private AsyncTable<?> table;

  @BeforeEach
  public void setUp() {
    timer = mock(HashedWheelTimer.class);
    table = mock(AsyncTable.class);
    when(table.batch(anyList())).then(i -> {
      List<?> actions = i.getArgument(0);
      List<CompletableFuture<Object>> results = new ArrayList<>(actions.size());
      for (int j = 0; j < actions.size(); j++) {
        results.add(CompletableFuture.completedFuture(null));
      }
      return results;
    });
  }

  private static Put newPut() {
    return new Put(Bytes.toBytes("row")).addColumn(FAMILY, QUALIFIER, Bytes.toBytes("value"));
  }

  /**
   * Simulate a mutate() call that passes the unlocked closed check and blocks waiting for the
   * buffer lock while close() runs to completion, verifying that the racing mutation fails its
   * future instead of being stranded in the buffer.
   */
  private void runMutateRacingClose(AsyncBufferedMutatorImpl mutator) throws Exception {
    AtomicReference<List<CompletableFuture<Void>>> futuresRef = new AtomicReference<>();
    Thread mutateThread =
      new Thread(() -> futuresRef.set(mutator.mutate(Collections.singletonList(newPut()))),
        "mutate-racing-close");
    mutator.lock.lock();
    try {
      mutateThread.start();
      Waiter.waitFor(CONF, 10000, () -> mutator.lock.hasQueuedThread(mutateThread));
      // Reenter the buffer lock to complete close() while the mutate thread is queued on it.
      mutator.close();
    } finally {
      mutator.lock.unlock();
    }
    mutateThread.join(10000);
    List<CompletableFuture<Void>> futures = futuresRef.get();
    assertEquals(1, futures.size());
    ExecutionException error =
      assertThrows(ExecutionException.class, () -> futures.get(0).get(10, TimeUnit.SECONDS));
    assertThat(error.getCause(), instanceOf(IOException.class));
    assertEquals("Already closed", error.getCause().getMessage());
    verify(table, never()).batch(anyList());
  }

  @Test
  public void testMutateRacingCloseFailsFutures() throws Exception {
    AsyncBufferedMutatorImpl mutator =
      new AsyncBufferedMutatorImpl(timer, table, 1024L * 1024, 0, 10 * 1024 * 1024, -1);
    runMutateRacingClose(mutator);
  }

  @Test
  public void testMutateRacingCloseSchedulesNoPeriodicFlush() throws Exception {
    AsyncBufferedMutatorImpl mutator = new AsyncBufferedMutatorImpl(timer, table, 1024L * 1024,
      TimeUnit.SECONDS.toNanos(1), 10 * 1024 * 1024, -1);
    runMutateRacingClose(mutator);
    verify(timer, never()).newTimeout(any(TimerTask.class), anyLong(), any(TimeUnit.class));
    assertNull(mutator.periodicFlushTask);
  }

  @Test
  public void testCloseSendsBufferedMutations() throws Exception {
    AsyncBufferedMutatorImpl mutator =
      new AsyncBufferedMutatorImpl(timer, table, 1024L * 1024, 0, 10 * 1024 * 1024, -1);
    List<CompletableFuture<Void>> futures = mutator.mutate(Collections.singletonList(newPut()));
    mutator.close();
    futures.get(0).get(10, TimeUnit.SECONDS);
    verify(table).batch(anyList());
    // Subsequent mutations submitted after close() should fail immediately.
    List<CompletableFuture<Void>> late = mutator.mutate(Collections.singletonList(newPut()));
    ExecutionException error =
      assertThrows(ExecutionException.class, () -> late.get(0).get(10, TimeUnit.SECONDS));
    assertThat(error.getCause(), instanceOf(IOException.class));
  }
}
