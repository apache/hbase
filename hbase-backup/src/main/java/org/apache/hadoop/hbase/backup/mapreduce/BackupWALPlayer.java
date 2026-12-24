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
package org.apache.hadoop.hbase.backup.mapreduce;

import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.util.BackupUtils;
import org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil;
import org.apache.hadoop.hbase.mapreduce.WALInputFormat.WALSplit;
import org.apache.hadoop.hbase.mapreduce.WALPlayer;
import org.apache.hadoop.hbase.wal.WALEdit;
import org.apache.hadoop.hbase.wal.WALKey;
import org.apache.hadoop.mapreduce.Job;
import org.apache.yetus.audience.InterfaceAudience;

/** Converts shared WALs while respecting the previous backup boundary of each table. */
@InterfaceAudience.Private
public final class BackupWALPlayer extends WALPlayer {

  private static final String BOUNDARY_PREFIX = "hbase.backup.wal.boundary.";

  public BackupWALPlayer(Configuration conf, Map<TableName, Map<String, Long>> timestamps) {
    super(conf);
    Map<String, Long> rootBoundaries = BackupUtils.getRSLogTimestampMins(timestamps);
    timestamps.forEach((table, boundaries) -> boundaries.forEach((host, timestamp) -> {
      // All splits are already newer than the root boundary, so only pass higher boundaries.
      if (timestamp > rootBoundaries.get(host)) {
        conf.setLong(boundaryKey(table.getNameAsString(), host), timestamp);
      }
    }));
  }

  @Override
  protected Class<? extends WALKeyValueMapper> getWALKeyValueMapper() {
    return BackupWALMapper.class;
  }

  @Override
  public Job createSubmittableJob(String[] args) throws IOException {
    Job job = super.createSubmittableJob(args);
    TableMapReduceUtil.addDependencyJarsForClasses(job.getConfiguration(), BackupWALMapper.class);
    return job;
  }

  private static String boundaryKey(String table, String host) {
    return BOUNDARY_PREFIX + table + "/" + host;
  }

  @InterfaceAudience.Private
  public static class BackupWALMapper extends WALKeyValueMapper {

    private final Set<TableName> coveredTables = new HashSet<>();

    @Override
    public void setup(Context context) throws IOException {
      super.setup(context);
      Path wal = new Path(((WALSplit) context.getInputSplit()).getLogFileName());
      String host = BackupUtils.parseHostNameFromLogFile(wal);
      if (host == null) {
        throw new IOException("Cannot identify RegionServer for WAL " + wal);
      }
      long timestamp = BackupUtils.getCreationTime(wal);
      Configuration conf = context.getConfiguration();
      for (String table : conf.getStrings(TABLES_KEY)) {
        if (timestamp <= conf.getLong(boundaryKey(table, host), Long.MIN_VALUE)) {
          coveredTables.add(TableName.valueOf(table));
        }
      }
    }

    @Override
    public void map(WALKey key, WALEdit value, Context context) throws IOException {
      if (!coveredTables.contains(key.getTableName())) {
        super.map(key, value, context);
      }
    }
  }
}
