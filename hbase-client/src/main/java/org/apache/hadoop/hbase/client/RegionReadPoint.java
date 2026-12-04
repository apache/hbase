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

import org.apache.hadoop.hbase.util.Bytes;
import org.apache.yetus.audience.InterfaceAudience;

/**
 * Associates a server assigned MVCC read point with the region replica on which the scanner was
 * opened, allowing {@link AsyncClientScanner} to reuse it on same replica reopens.
 */
@InterfaceAudience.Private
final class RegionReadPoint {

  public final byte[] regionName;

  public final long mvccReadPoint;

  public RegionReadPoint(byte[] regionName, long mvccReadPoint) {
    this.regionName = regionName;
    this.mvccReadPoint = mvccReadPoint;
  }

  /**
   * Returns whether this read point applies to {@code region}. MVCC read points are scoped to a
   * single region replica and cannot be reused across regions or replicas.
   */
  boolean isFor(RegionInfo region) {
    return Bytes.equals(regionName, region.getRegionName());
  }
}
