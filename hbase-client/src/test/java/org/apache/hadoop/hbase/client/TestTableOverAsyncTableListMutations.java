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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.hbase.RegionTooBusyException;
import org.apache.hadoop.hbase.client.RetriesExhaustedException.ThrowableWithExtraContext;
import org.apache.hadoop.hbase.regionserver.NoSuchColumnFamilyException;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.FutureUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link TableOverAsyncTable#put(List)} and {@link TableOverAsyncTable#delete(List)}
 * aggregate all failed mutations and their underlying causes into a
 * {@link RetriesExhaustedWithDetailsException}.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestTableOverAsyncTableListMutations {

  private static final byte[] FAMILY = Bytes.toBytes("cf");

  private static final byte[] QUALIFIER = Bytes.toBytes("q");

  private AsyncTable<?> asyncTable;

  private Table table;

  @BeforeEach
  public void setUp() {
    asyncTable = mock(AsyncTable.class);
    table = new TableOverAsyncTable(null, asyncTable, null);
  }

  /**
   * Returns a failed future wrapping {@code remote} in a {@link RetriesExhaustedException},
   * matching the failure shape produced by the async batch caller.
   */
  private static CompletableFuture<Void> retriesExhausted(Throwable remote) {
    return FutureUtils.failedFuture(new RetriesExhaustedException(2,
      Collections.singletonList(new ThrowableWithExtraContext(remote, 0L, "server,1,1"))));
  }

  private static Put put(String row) {
    return new Put(Bytes.toBytes(row)).addColumn(FAMILY, QUALIFIER, Bytes.toBytes(row));
  }

  private static Delete delete(String row) {
    return new Delete(Bytes.toBytes(row));
  }

  @Test
  public void testPutListReportsEveryFailure() {
    List<Put> puts = Arrays.asList(put("r0"), put("r1"), put("r2"));
    NoSuchColumnFamilyException nscfe = new NoSuchColumnFamilyException("no family");
    RegionTooBusyException busy = new RegionTooBusyException("busy");
    when(asyncTable.put(puts)).thenReturn(Arrays.asList(retriesExhausted(nscfe),
      CompletableFuture.completedFuture(null), retriesExhausted(busy)));

    RetriesExhaustedWithDetailsException e =
      assertThrows(RetriesExhaustedWithDetailsException.class, () -> table.put(puts));
    assertEquals(2, e.getNumExceptions());
    assertSame(puts.get(0), e.getRow(0));
    assertSame(puts.get(2), e.getRow(1));
    assertSame(nscfe, e.getCause(0));
    assertSame(busy, e.getCause(1));
    assertSame(nscfe, e.getCause());
    assertTrue(e.mayHaveClusterIssues());
    assertEquals("", e.getHostnamePort(0));
  }

  @Test
  public void testDeleteListReportsEveryFailure() {
    List<Delete> deletes = Arrays.asList(delete("r0"), delete("r1"), delete("r2"));
    NoSuchColumnFamilyException first = new NoSuchColumnFamilyException("first");
    NoSuchColumnFamilyException second = new NoSuchColumnFamilyException("second");
    when(asyncTable.delete(deletes)).thenReturn(Arrays.asList(
      CompletableFuture.completedFuture(null), retriesExhausted(first), retriesExhausted(second)));

    RetriesExhaustedWithDetailsException e =
      assertThrows(RetriesExhaustedWithDetailsException.class, () -> table.delete(deletes));
    assertEquals(2, e.getNumExceptions());
    assertSame(deletes.get(1), e.getRow(0));
    assertSame(deletes.get(2), e.getRow(1));
    assertSame(first, e.getCause(0));
    assertSame(second, e.getCause(1));
    assertFalse(e.mayHaveClusterIssues());
  }

  @Test
  public void testFailureWithoutRemoteCauseKeepsRetriesExhausted() {
    List<Put> puts = Collections.singletonList(put("r0"));
    RetriesExhaustedException timeout = new RetriesExhaustedException(3, Collections.emptyList());
    when(asyncTable.put(puts))
      .thenReturn(Collections.singletonList(FutureUtils.failedFuture(timeout)));

    RetriesExhaustedWithDetailsException e =
      assertThrows(RetriesExhaustedWithDetailsException.class, () -> table.put(puts));
    assertEquals(1, e.getNumExceptions());
    assertSame(timeout, e.getCause(0));
    assertThat(e.getCause(), instanceOf(RetriesExhaustedException.class));
  }

  @Test
  public void testListMutationsSucceed() throws Exception {
    List<Put> puts = Arrays.asList(put("r0"), put("r1"));
    List<Delete> deletes = Arrays.asList(delete("r0"), delete("r1"));
    when(asyncTable.put(puts)).thenReturn(Arrays.asList(CompletableFuture.completedFuture(null),
      CompletableFuture.completedFuture(null)));
    when(asyncTable.delete(deletes)).thenReturn(Arrays
      .asList(CompletableFuture.completedFuture(null), CompletableFuture.completedFuture(null)));
    table.put(puts);
    table.delete(deletes);
  }
}
