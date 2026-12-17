/**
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
/**
 * Provides implementations of {@link org.apache.hadoop.hbase.io.hfile.HFile} and HFile
 * block caching.
 *
 * The pluggable cache architecture separates cache access, storage, topology, and
 * placement/admission policy. HFile readers and writers access the cache through
 * {@link org.apache.hadoop.hbase.io.hfile.cache.CacheAccessService}, while
 * {@link org.apache.hadoop.hbase.io.hfile.cache.CacheEngine} implementations provide
 * block storage and retrieval.
 *
 * Cache options are defined by {@link org.apache.hadoop.hbase.io.hfile.CacheConfig},
 * and cache engines are instantiated by
 * {@link org.apache.hadoop.hbase.io.hfile.BlockCacheFactory}.
 *
 * Native cache engines include:
 * <ul>
 *   <li>{@link org.apache.hadoop.hbase.io.hfile.cache.LruCacheEngine} - on-heap
 *       cache engine using an LRU eviction policy.</li>
 *   <li>{@link org.apache.hadoop.hbase.io.hfile.cache.TinyLfuCacheEngine} - on-heap
 *       cache engine using a TinyLFU admission and eviction policy.</li>
 *   <li>{@link org.apache.hadoop.hbase.io.hfile.bucket.BucketCache} - cache engine
 *       supporting off-heap and file-backed storage.</li>
 * </ul>
 *
 * Cache engines are organized by
 * {@link org.apache.hadoop.hbase.io.hfile.cache.CacheTopology}, which defines
 * the participating cache tiers and coordinates block movement between them.
 * The {@link org.apache.hadoop.hbase.io.hfile.cache.CachePlacementAdmissionPolicy}
 * determines block placement, admission, and promotion decisions.
 *
 * <h2>Which cache configuration should I use?</h2>
 *
 * By default, HBase uses a single-tier on-heap LRU cache engine.
 * Enabling BucketCache allows a larger cache capacity while reducing Java heap
 * usage and associated garbage collection overhead.
 *
 * In the default tiered configuration, metadata, index, and Bloom filter blocks
 * are initially cached in the first-level on-heap cache, while data blocks are
 * cached in BucketCache. Capacity-driven evictions from the first-level cache
 * may move blocks to the second-level cache.
 *
 * <h2>Enabling {@link org.apache.hadoop.hbase.io.hfile.bucket.BucketCache}</h2>
 *
 * See the HBase Reference Guide <a
 * href="https://hbase.apache.org/docs/architecture/regionserver#how-to-enable-bucketcache">
 * Enable BucketCache</a>.
 */
package org.apache.hadoop.hbase.io.hfile;
