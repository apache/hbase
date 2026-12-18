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
package org.apache.hadoop.hbase.io.asyncfs.monitor;

import static org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.DFS_CLIENT_USE_DN_HOSTNAME;
import static org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.DFS_CLIENT_USE_DN_HOSTNAME_DEFAULT;

import com.google.errorprone.annotations.RestrictedApi;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.hbase.conf.ConfigurationObserver;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.ipc.RPC;
import org.apache.yetus.audience.InterfaceAudience;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.cache.Cache;
import org.apache.hbase.thirdparty.com.google.common.cache.CacheBuilder;
import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * The class to manage the excluded datanodes of the WALs on the regionserver.
 */
@InterfaceAudience.Private
public class ExcludeDatanodeManager implements ConfigurationObserver {
  private static final Logger LOG = LoggerFactory.getLogger(ExcludeDatanodeManager.class);

  /**
   * Configure for the max count the excluded datanodes.
   */
  public static final String WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT_KEY =
    "hbase.regionserver.async.wal.max.exclude.datanode.count";
  public static final int DEFAULT_WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT = 3;

  /**
   * Configure for the TTL time of the datanodes excluded
   */
  public static final String WAL_EXCLUDE_DATANODE_TTL_KEY =
    "hbase.regionserver.async.wal.exclude.datanode.info.ttl.hour";
  public static final int DEFAULT_WAL_EXCLUDE_DATANODE_TTL = 6; // 6 hours

  /**
   * Whether to probe the datanodes excluded by connect errors and remove them once they respond.
   */
  public static final String WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_ENABLED_KEY =
    "hbase.regionserver.async.wal.exclude.datanode.recovery.check.enabled";
  public static final boolean DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_ENABLED = true;

  /**
   * Configure for the interval between two probes of the excluded datanodes.
   */
  public static final String WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS_KEY =
    "hbase.regionserver.async.wal.exclude.datanode.recovery.check.interval.ms";
  public static final long DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS = 60000;

  /**
   * Configure for the connect and rpc timeout of one probe.
   */
  public static final String WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_TIMEOUT_MS_KEY =
    "hbase.regionserver.async.wal.exclude.datanode.recovery.check.timeout.ms";
  public static final int DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_TIMEOUT_MS = 10000;

  /**
   * Checks whether an excluded datanode is reachable again.
   */
  @FunctionalInterface
  public interface DatanodeProber {
    boolean isReachable(DatanodeInfo datanodeInfo) throws IOException;
  }

  private volatile Cache<DatanodeInfo, Pair<String, Long>> excludeDNsCache;
  private final int maxExcludeDNCount;
  private final Configuration conf;
  // This is a map of providerId->StreamSlowMonitor
  private final Map<String, StreamSlowMonitor> streamSlowMonitors = new ConcurrentHashMap<>(1);
  private volatile DatanodeProber prober;
  private final boolean customProber;
  private ScheduledExecutorService recoveryChecker;
  private boolean closed;

  public ExcludeDatanodeManager(Configuration conf) {
    this(conf, null);
  }

  @RestrictedApi(explanation = "Should only be called in tests", link = "",
      allowedOnPath = ".*/src/test/.*|.*/ExcludeDatanodeManager.java")
  public ExcludeDatanodeManager(Configuration conf, DatanodeProber prober) {
    this.conf = conf;
    this.customProber = prober != null;
    this.prober = prober != null ? prober : createDefaultProber(conf);
    this.maxExcludeDNCount = conf.getInt(WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT_KEY,
      DEFAULT_WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT);
    this.excludeDNsCache = CacheBuilder.newBuilder()
      .expireAfterWrite(
        this.conf.getLong(WAL_EXCLUDE_DATANODE_TTL_KEY, DEFAULT_WAL_EXCLUDE_DATANODE_TTL),
        TimeUnit.HOURS)
      .maximumSize(this.maxExcludeDNCount).build();
  }

  /**
   * Try to add a datanode to the regionserver excluding cache
   * @param datanodeInfo the datanode to be added to the excluded cache
   * @param cause        the cause that the datanode is hope to be excluded
   * @return True if the datanode is added to the regionserver excluding cache, false otherwise
   */
  public boolean tryAddExcludeDN(DatanodeInfo datanodeInfo, String cause) {
    boolean alreadyMarkedSlow = getExcludeDNs().containsKey(datanodeInfo);
    if (!alreadyMarkedSlow) {
      excludeDNsCache.put(datanodeInfo, new Pair<>(cause, EnvironmentEdgeManager.currentTime()));
      LOG.info(
        "Added datanode: {} to exclude cache by [{}] success, current excludeDNsCache size={}",
        datanodeInfo, cause, excludeDNsCache.size());
      if (ExcludeCause.CONNECT_ERROR.getCause().equals(cause)) {
        startRecoveryCheckerIfNeeded();
      }
      return true;
    }
    LOG.debug(
      "Try add datanode {} to exclude cache by [{}] failed, " + "current exclude DNs are {}",
      datanodeInfo, cause, getExcludeDNs().keySet());
    return false;
  }

  public StreamSlowMonitor getStreamSlowMonitor(String name) {
    String key = name == null || name.isEmpty() ? "defaultMonitorName" : name;
    return streamSlowMonitors.computeIfAbsent(key, k -> new StreamSlowMonitor(conf, key, this));
  }

  /**
   * Enumerates the reason of excluding a Datanode from WAL Write due to specific cause. Each enum
   * constant represents a specific cause leading to exclusion.
   */
  public enum ExcludeCause {
    CONNECT_ERROR("connect error"),
    SLOW_PACKET_ACK("slow packet ack");

    private final String cause;

    ExcludeCause(String cause) {
      this.cause = cause;
    }

    public String getCause() {
      return cause;
    }

    @Override
    public String toString() {
      return cause;
    }
  }

  public Map<DatanodeInfo, Pair<String, Long>> getExcludeDNs() {
    return excludeDNsCache.asMap();
  }

  @Override
  public void onConfigurationChange(Configuration conf) {
    for (StreamSlowMonitor monitor : streamSlowMonitors.values()) {
      monitor.onConfigurationChange(conf);
    }
    this.excludeDNsCache = CacheBuilder.newBuilder()
      .expireAfterWrite(
        this.conf.getLong(WAL_EXCLUDE_DATANODE_TTL_KEY, DEFAULT_WAL_EXCLUDE_DATANODE_TTL),
        TimeUnit.HOURS)
      .maximumSize(this.conf.getInt(WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT_KEY,
        DEFAULT_WAL_MAX_EXCLUDE_SLOW_DATANODE_COUNT))
      .build();
    restartRecoveryChecker(conf);
  }

  /**
   * Probe the datanodes excluded by connect errors and remove the reachable ones. Datanodes
   * excluded by slow packet acks are left to the TTL, since a slow datanode usually still answers a
   * probe.
   */
  @RestrictedApi(explanation = "Should only be called in tests", link = "",
      allowedOnPath = ".*/src/test/.*|.*/ExcludeDatanodeManager.java")
  public void checkRecoveredDatanodes() {
    Map<DatanodeInfo, Pair<String, Long>> excludeDNs = getExcludeDNs();
    for (Map.Entry<DatanodeInfo, Pair<String, Long>> entry : excludeDNs.entrySet()) {
      Pair<String, Long> excluded = entry.getValue();
      if (!ExcludeCause.CONNECT_ERROR.getCause().equals(excluded.getFirst())) {
        continue;
      }
      DatanodeInfo datanodeInfo = entry.getKey();
      boolean reachable;
      try {
        reachable = prober.isReachable(datanodeInfo);
      } catch (Exception e) {
        LOG.debug("Probe of excluded datanode {} failed", datanodeInfo, e);
        reachable = false;
      }
      // only remove the entry we probed, not one added again while the probe was in flight
      if (reachable && excludeDNs.remove(datanodeInfo, excluded)) {
        LOG.info("Removed datanode: {} from exclude cache since it is reachable again, "
          + "current excludeDNsCache size={}", datanodeInfo, excludeDNs.size());
      }
    }
  }

  @RestrictedApi(explanation = "Should only be called in tests", link = "",
      allowedOnPath = ".*/src/test/.*")
  public synchronized boolean isRecoveryCheckerRunning() {
    return recoveryChecker != null;
  }

  /**
   * Stop the background recovery check.
   */
  public synchronized void close() {
    closed = true;
    stopRecoveryChecker();
  }

  private synchronized void startRecoveryCheckerIfNeeded() {
    if (
      closed || recoveryChecker != null
        || !conf.getBoolean(WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_ENABLED_KEY,
          DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_ENABLED)
    ) {
      return;
    }
    long intervalMs = conf.getLong(WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS_KEY,
      DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_INTERVAL_MS);
    recoveryChecker = Executors.newSingleThreadScheduledExecutor(new ThreadFactoryBuilder()
      .setDaemon(true).setNameFormat("ExcludeDatanodeRecoveryChecker-%d").build());
    recoveryChecker.scheduleWithFixedDelay(this::checkRecoveredDatanodes, intervalMs, intervalMs,
      TimeUnit.MILLISECONDS);
  }

  private synchronized void stopRecoveryChecker() {
    if (recoveryChecker != null) {
      recoveryChecker.shutdownNow();
      recoveryChecker = null;
    }
  }

  private synchronized void restartRecoveryChecker(Configuration newConf) {
    if (!customProber) {
      prober = createDefaultProber(newConf);
    }
    // the cache has just been rebuilt empty, the checker starts again with the next connect error
    stopRecoveryChecker();
  }

  /**
   * Create a prober which calls ClientDatanodeProtocol#getDatanodeInfo, like the dead node probe of
   * the HDFS client. An rpc is used instead of a TCP connect because a hung datanode process still
   * accepts TCP connections.
   */
  public static DatanodeProber createDefaultProber(Configuration conf) {
    int timeoutMs = conf.getInt(WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_TIMEOUT_MS_KEY,
      DEFAULT_WAL_EXCLUDE_DATANODE_RECOVERY_CHECK_TIMEOUT_MS);
    boolean connectToDnViaHostname =
      conf.getBoolean(DFS_CLIENT_USE_DN_HOSTNAME, DFS_CLIENT_USE_DN_HOSTNAME_DEFAULT);
    // give up within the timeout instead of retrying the connection
    Configuration probeConf = new Configuration(conf);
    probeConf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_TIMEOUT_KEY, timeoutMs);
    probeConf.setInt(CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_KEY, 0);
    probeConf.setInt(
      CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_ON_SOCKET_TIMEOUTS_KEY, 0);
    return datanodeInfo -> {
      ClientDatanodeProtocol proxy = null;
      try {
        proxy = DFSUtilClient.createClientDatanodeProtocolProxy(datanodeInfo, probeConf, timeoutMs,
          connectToDnViaHostname);
        proxy.getDatanodeInfo();
        return true;
      } catch (IOException e) {
        LOG.debug("Excluded datanode {} is still unreachable", datanodeInfo, e);
        return false;
      } finally {
        if (proxy != null) {
          RPC.stopProxy(proxy);
        }
      }
    };
  }
}
