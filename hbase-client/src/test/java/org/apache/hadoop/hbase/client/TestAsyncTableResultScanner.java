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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer.ScanController;
import org.apache.hadoop.hbase.client.AdvancedScanResultConsumer.ScanResumer;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestAsyncTableResultScanner {

  private static final class CursorController implements ScanController {

    private final Cursor cursor;

    CursorController(Cursor cursor) {
      this.cursor = cursor;
    }

    @Override
    public ScanResumer suspend() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void terminate() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<Cursor> cursor() {
      return Optional.of(cursor);
    }
  }

  /** Verify that a heartbeat cursor wakes a thread blocked in next() immediately. */
  @Test
  public void testHeartbeatCursorWakesBlockedNext() throws Exception {
    AsyncTableResultScanner scanner = new AsyncTableResultScanner(TableName.valueOf("test"),
      new Scan().setNeedCursorResult(true), Long.MAX_VALUE);
    try {
      CompletableFuture<Result> future = new CompletableFuture<>();
      Thread reader = new Thread(() -> {
        try {
          future.complete(scanner.next());
        } catch (Throwable t) {
          future.completeExceptionally(t);
        }
      }, "reader");
      reader.setDaemon(true);
      reader.start();
      // Wait until the reader thread is blocked in next().
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (reader.getState() != Thread.State.WAITING) {
        assertTrue(System.nanoTime() < deadline, "reader does not wait in next()");
        Thread.sleep(10);
      }
      byte[] row = Bytes.toBytes("row");
      scanner.onHeartbeat(new CursorController(new Cursor(row)));
      Result result = future.get(5, TimeUnit.SECONDS);
      assertTrue(result.isCursor());
      assertArrayEquals(row, result.getCursor().getRow());
    } finally {
      scanner.close();
    }
  }
}
