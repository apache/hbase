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
package org.apache.hadoop.hbase.io.hfile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileBlockKeyIndex {

  private static List<Long> offsets(Iterable<BlockCacheKey> keys) {
    List<Long> out = new ArrayList<>();
    for (BlockCacheKey key : keys) {
      out.add(key.getOffset());
    }
    return out;
  }

  private static HFileBlockKeyIndex indexOf(String... hfileNames) {
    HFileBlockKeyIndex index = new HFileBlockKeyIndex();
    for (String name : hfileNames) {
      for (long offset = 0; offset < 500; offset += 100) {
        index.add(new BlockCacheKey(name, offset));
      }
    }
    return index;
  }

  @Test
  public void testKeysOfFileIncludesOnlyThatFile() {
    // "a" sorts right before "a1" and "b"; neither may leak into the keys of "a".
    HFileBlockKeyIndex index = indexOf("a", "a1", "b");
    assertEquals(Arrays.asList(0L, 100L, 200L, 300L, 400L), offsets(index.keysOf("a")));
  }

  @Test
  public void testKeysOfOffsetRangeIsInclusive() {
    HFileBlockKeyIndex index = indexOf("a", "b");
    assertEquals(Arrays.asList(100L, 200L, 300L), offsets(index.keysOf("a", 100, 300)));
    assertEquals(Arrays.asList(100L, 200L), offsets(index.keysOf("a", 50, 250)));
    assertEquals(Collections.emptyList(), offsets(index.keysOf("a", 401, 1000)));
  }

  @Test
  public void testGetReturnsTheAddedInstance() {
    HFileBlockKeyIndex index = new HFileBlockKeyIndex();
    BlockCacheKey added = new BlockCacheKey("a", "cf", "region", 100, true, BlockType.DATA, false);
    index.add(added);
    index.add(new BlockCacheKey("a", 200));
    assertSame(added, index.get(new BlockCacheKey("a", 100)));
    // A key that is absent must not resolve to its successor.
    assertNull(index.get(new BlockCacheKey("a", 150)));
    assertNull(index.get(new BlockCacheKey("a", 300)));
  }

  @Test
  public void testAddAll() {
    HFileBlockKeyIndex index = indexOf("a");
    index.addAll(indexOf("b"));
    assertEquals(10, index.size());
    assertEquals(5, index.keysOf("b").size());
  }
}
