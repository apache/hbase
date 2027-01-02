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

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.conf.ConfigKey;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.DefaultStoreEngine;
import org.apache.hadoop.hbase.regionserver.HStore;
import org.apache.hadoop.hbase.regionserver.compactions.FIFOCompactionPolicy;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestTableDescriptorChecker {

  @Test
  public void testErasureCodingOnLocalFileSystem() throws IOException {
    Configuration conf = new Configuration();
    FileSystem.setDefaultUri(conf, "file:///");
    conf.setBoolean(TableDescriptorChecker.TABLE_SANITY_CHECKS, true);
    TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(TableName.valueOf("test"))
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("cf"))
      .setErasureCodingPolicy("XOR-2-1-1024k");
    TableDescriptorChecker.sanityCheck(conf, builder.build());
  }

  @Test
  public void testSanityCheck() throws IOException {
    Configuration conf = new Configuration();
    TableDescriptorBuilder t = TableDescriptorBuilder.newBuilder(TableName.valueOf("test"));
    ColumnFamilyDescriptorBuilder cf = ColumnFamilyDescriptorBuilder.newBuilder("cf".getBytes());
    t.setColumnFamily(cf.build());

    // Empty configuration. Should be fine.
    TableDescriptorChecker.sanityCheck(conf, t.build());

    // Declare configuration type as int.
    String key = "hbase.hstore.compaction.ratio";
    ConfigKey.INT(key, v -> v > 0);

    // Error in table configuration.
    t.setValue(key, "xx");
    assertThrows(DoNotRetryIOException.class,
      () -> TableDescriptorChecker.sanityCheck(conf, t.build()),
      "Should have thrown IllegalArgumentException");

    // Fix the error.
    t.setValue(key, "1");
    TableDescriptorChecker.sanityCheck(conf, t.build());

    // Verify column family configuration.
    for (boolean viaSetValue : new boolean[] { true, false }) {
      // Error in column family configuration.
      if (viaSetValue) {
        cf.setValue(key, "xx");
      } else {
        cf.setConfiguration(key, "xx");
      }
      t.removeColumnFamily("cf".getBytes());
      t.setColumnFamily(cf.build());
      assertThrows(DoNotRetryIOException.class,
        () -> TableDescriptorChecker.sanityCheck(conf, t.build()),
        "Should have thrown IllegalArgumentException");

      // Fix the error.
      if (viaSetValue) {
        cf.setValue(key, "");
      } else {
        cf.setConfiguration(key, "");
      }
      t.removeColumnFamily("cf".getBytes());
      t.setColumnFamily(cf.build());
      TableDescriptorChecker.sanityCheck(conf, t.build());
    }
  }

  @Test
  public void testBloomFilterPrefixLengthValidation() throws IOException {
    Configuration conf = new Configuration();
    String key = BloomFilterUtil.PREFIX_LENGTH_KEY;

    for (boolean viaSetValue : new boolean[] { true, false }) {
      ColumnFamilyDescriptorBuilder cf = ColumnFamilyDescriptorBuilder.newBuilder("cf".getBytes())
        .setBloomFilterType(BloomType.ROWPREFIX_FIXED_LENGTH);
      TableDescriptorBuilder t = TableDescriptorBuilder.newBuilder(TableName.valueOf("test"));

      // Invalid: prefix length must be > 0 for ROWPREFIX_FIXED_LENGTH
      if (viaSetValue) {
        cf.setValue(key, "0");
      } else {
        cf.setConfiguration(key, "0");
      }
      t.setColumnFamily(cf.build());
      assertThrows(DoNotRetryIOException.class,
        () -> TableDescriptorChecker.sanityCheck(conf, t.build()),
        "Should reject ROWPREFIX_FIXED_LENGTH with prefix length 0 set via "
          + (viaSetValue ? "setValue" : "setConfiguration"));

      // Fix the error.
      if (viaSetValue) {
        cf.setValue(key, "5");
      } else {
        cf.setConfiguration(key, "5");
      }
      t.removeColumnFamily("cf".getBytes());
      t.setColumnFamily(cf.build());
      TableDescriptorChecker.sanityCheck(conf, t.build());
    }
  }

  @Test
  public void testFifoCompactionPolicyValidation() throws IOException {
    Configuration conf = new Configuration();
    String key = DefaultStoreEngine.DEFAULT_COMPACTION_POLICY_CLASS_KEY;

    // FIFO compaction requires a non-default TTL. The policy must be honored whether it is set on
    // the column family via setValue (the shell path since HBASE-20819) or setConfiguration.
    for (boolean viaSetValue : new boolean[] { true, false }) {
      ColumnFamilyDescriptorBuilder cf = ColumnFamilyDescriptorBuilder.newBuilder("cf".getBytes());
      TableDescriptorBuilder t = TableDescriptorBuilder.newBuilder(TableName.valueOf("test"));

      if (viaSetValue) {
        cf.setValue(key, FIFOCompactionPolicy.class.getName());
        cf.setValue(HStore.BLOCKING_STOREFILES_KEY, "1000");
      } else {
        cf.setConfiguration(key, FIFOCompactionPolicy.class.getName());
        cf.setConfiguration(HStore.BLOCKING_STOREFILES_KEY, "1000");
      }
      t.setColumnFamily(cf.build());
      assertThrows(DoNotRetryIOException.class,
        () -> TableDescriptorChecker.sanityCheck(conf, t.build()),
        "Should reject FIFO compaction with default TTL set via "
          + (viaSetValue ? "setValue" : "setConfiguration"));

      // Fix the error: FIFO needs a finite TTL and no min versions.
      cf.setTimeToLive(3600).setMinVersions(0);
      t.removeColumnFamily("cf".getBytes());
      t.setColumnFamily(cf.build());
      TableDescriptorChecker.sanityCheck(conf, t.build());
    }
  }

  private static TableDescriptorBuilder newTableWithReplication(int regionReplication) {
    return TableDescriptorBuilder.newBuilder(TableName.valueOf("test"))
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("cf"))
      .setRegionReplication(regionReplication);
  }

  @Test
  public void testRegionReplicationAboveConfiguredMaximumIsRejected() throws IOException {
    Configuration conf = new Configuration();
    conf.setInt(TableDescriptorChecker.MASTER_MAX_REGION_REPLICATION, 3);

    // Replication equal to the configured maximum is accepted.
    TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(3).build());

    // Replication above the configured maximum is rejected.
    assertThrows(DoNotRetryIOException.class,
      () -> TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(4).build()));
  }

  @Test
  public void testRegionReplicationMaximumIgnoresDescriptorOverride() throws IOException {
    Configuration conf = new Configuration();
    conf.setInt(TableDescriptorChecker.MASTER_MAX_REGION_REPLICATION, 3);

    // Table descriptor overrides cannot raise the server configured ceiling.
    TableDescriptorBuilder t = newTableWithReplication(4)
      .setValue(TableDescriptorChecker.MASTER_MAX_REGION_REPLICATION, "100");
    assertThrows(DoNotRetryIOException.class,
      () -> TableDescriptorChecker.sanityCheck(conf, t.build()));
  }

  @Test
  public void testRegionReplicationMaximumBypassedWhenSanityChecksDisabled() throws IOException {
    Configuration conf = new Configuration();
    conf.setInt(TableDescriptorChecker.MASTER_MAX_REGION_REPLICATION, 3);

    // Disabling sanity checks in the table descriptor turns ceiling violations into warnings.
    TableDescriptor td = newTableWithReplication(4)
      .setValue(TableDescriptorChecker.TABLE_SANITY_CHECKS, Boolean.FALSE.toString()).build();
    TableDescriptorChecker.sanityCheck(conf, td);

    // Disabling sanity checks in server configuration also turns ceiling violations into warnings.
    conf.setBoolean(TableDescriptorChecker.TABLE_SANITY_CHECKS, false);
    TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(4).build());
  }

  @Test
  public void testRegionReplicationMaximumDefaultAndDisabled() throws IOException {
    // Default ceiling permits up to DEFAULT_MASTER_MAX_REGION_REPLICATION replicas.
    Configuration conf = new Configuration();
    int max = TableDescriptorChecker.DEFAULT_MASTER_MAX_REGION_REPLICATION;
    TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(max).build());
    assertThrows(DoNotRetryIOException.class,
      () -> TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(max + 1).build()));

    // Non-positive values disable the ceiling.
    conf.setInt(TableDescriptorChecker.MASTER_MAX_REGION_REPLICATION, 0);
    TableDescriptorChecker.sanityCheck(conf, newTableWithReplication(max + 1).build());
  }
}
