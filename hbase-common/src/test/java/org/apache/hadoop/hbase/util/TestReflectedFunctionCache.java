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
package org.apache.hadoop.hbase.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestReflectedFunctionCache {

  /**
   * Verifies that negative lookup entries are bounded while valid class lookups continue to be
   * cached.
   */
  @Test
  public void testNotFoundEntriesAreBounded() {
    ReflectedFunctionCache<String, Number> cache =
      new ReflectedFunctionCache<>(Number.class, String.class, "valueOf", 3);

    for (int i = 0; i < 10; i++) {
      assertNull(cache.getAndCallByName("org.example.NoSuchClass" + i, "1"));
    }
    // Incompatible existing classes also count as negative lookups.
    assertNull(cache.getAndCallByName("java.lang.String", "1"));
    assertEquals(3, cache.size());

    assertEquals(42, cache.getAndCallByName("java.lang.Integer", "42"));
    assertEquals(4, cache.size());
    assertEquals(7L, cache.getAndCallByName("java.lang.Long", "7"));
    assertEquals(5, cache.size());

    // Uncached negative lookups continue to return null without growing the cache.
    assertNull(cache.getAndCallByName("org.example.NoSuchClass9", "1"));
    assertEquals(5, cache.size());
  }
}
