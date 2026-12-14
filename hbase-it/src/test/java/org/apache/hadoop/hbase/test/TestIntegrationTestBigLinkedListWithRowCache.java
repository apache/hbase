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
package org.apache.hadoop.hbase.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.test.IntegrationTestBigLinkedListWithRowCache.HitTracker;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests how {@link IntegrationTestBigLinkedListWithRowCache} counts row cache hits while the chaos
 * monkey restarts region servers.
 */
@Tag(SmallTests.TAG)
public class TestIntegrationTestBigLinkedListWithRowCache {

  /**
   * The point from which hits are counted. Start codes below it are region servers started before.
   */
  private static final long SINCE = 1000;
  private static final ServerName RS1 = ServerName.valueOf("rs1.example.com", 16020, 100);
  private static final ServerName RS2 = ServerName.valueOf("rs2.example.com", 16020, 100);
  private static final ServerName RS2_RESTARTED =
    ServerName.valueOf("rs2.example.com", 16020, 2000);

  private static Map<ServerName, Long> reading(Object... serverAndHits) {
    Map<ServerName, Long> m = new HashMap<>();
    for (int i = 0; i < serverAndHits.length; i += 2) {
      m.put((ServerName) serverAndHits[i], (Long) serverAndHits[i + 1]);
    }
    return m;
  }

  @Test
  public void testHitsOfAServerStartedBeforeAreCountedFromItsFirstReading() {
    HitTracker t = new HitTracker(SINCE);
    t.record(reading(RS1, 100L, RS2, 10L));
    t.record(reading(RS1, 130L, RS2, 15L));
    assertEquals(30 + 5, t.hits());
  }

  @Test
  public void testServerRestartedInBetweenKeepsItsHitsBeforeTheRestart() {
    HitTracker t = new HitTracker(SINCE);
    t.record(reading(RS1, 100L, RS2, 500L));
    t.record(reading(RS1, 110L, RS2, 540L));
    // The chaos monkey restarted rs2: it has a new start code and counts from zero
    t.record(reading(RS1, 130L, RS2_RESTARTED, 7L));
    assertEquals(30 + 40 + 7, t.hits());
  }

  @Test
  public void testServerGoneKeepsTheHitsOfItsLastReading() {
    HitTracker t = new HitTracker(SINCE);
    t.record(reading(RS1, 100L, RS2, 10L));
    t.record(reading(RS1, 120L, RS2, 25L));
    t.record(reading(RS1, 130L));
    assertEquals(30 + 15, t.hits());
  }

  @Test
  public void testServerFirstReadLaterCountsFromThatReadingOnlyIfItStartedBefore() {
    HitTracker t = new HitTracker(SINCE);
    t.record(reading(RS1, 100L));
    // rs2 started before but could not be read the first time: its earlier hits are not counted
    t.record(reading(RS1, 110L, RS2, 50L));
    t.record(reading(RS1, 130L, RS2, 60L));
    assertEquals(30 + 10, t.hits());
  }
}
