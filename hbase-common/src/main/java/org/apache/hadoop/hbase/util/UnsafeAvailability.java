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

import org.apache.hadoop.hbase.unsafe.HBasePlatformDependent;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.io.netty.util.internal.PlatformDependent;

/**
 * Unsafe capabilities for buffer operations, initialized independently of array-access helpers.
 */
@InterfaceAudience.Private
public final class UnsafeAvailability {

  // Direct-buffer access requires Netty to obtain the buffer's address.
  public static final boolean UNSAFE_AVAIL =
    HBasePlatformDependent.isUnsafeAvailable() && PlatformDependent.hasUnsafe();
  public static final boolean UNSAFE_UNALIGNED = UNSAFE_AVAIL && HBasePlatformDependent.unaligned();

  private UnsafeAvailability() {
  }
}
