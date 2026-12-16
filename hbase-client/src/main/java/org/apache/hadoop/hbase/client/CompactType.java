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

import org.apache.yetus.audience.InterfaceAudience;

/**
 * Currently, there are only two compact types: {@code NORMAL} means do store files compaction, and
 * {@code MOB} means do MOB files compaction.
 * <p>
 * {@code MOB} compactions target only MOB-enabled column families directly on the servers. Requests
 * fail if a specified family is not MOB-enabled or if the table has no MOB-enabled families.
 * <p>
 * Only a major compaction rewrites the MOB files themselves. A minor compaction requested with
 * {@code MOB} is an ordinary minor compaction of the MOB-enabled column families: it may merge some
 * of their store files, which hold the references to MOB cells, and leaves the MOB files as they
 * are. Use {@code majorCompact} to compact MOB files.
 */
@InterfaceAudience.Public
public enum CompactType {

  NORMAL,
  MOB

}
