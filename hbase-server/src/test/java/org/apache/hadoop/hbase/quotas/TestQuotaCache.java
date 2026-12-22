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
package org.apache.hadoop.hbase.quotas;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.concurrent.TimeUnit;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.NamespaceDescriptor;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestQuotaCache {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final int REFRESH_TIME_MS = 1000;

  @AfterEach
  public void tearDown() throws Exception {
    ThrottleQuotaTestUtil.clearQuotaCache(TEST_UTIL);
    EnvironmentEdgeManager.reset();
    TEST_UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUp() throws Exception {
    TEST_UTIL.getConfiguration().setBoolean(QuotaUtil.QUOTA_CONF_KEY, true);
    TEST_UTIL.getConfiguration().setInt(QuotaCache.REFRESH_CONF_KEY, REFRESH_TIME_MS);
    TEST_UTIL.getConfiguration().setInt(QuotaUtil.QUOTA_DEFAULT_USER_MACHINE_READ_NUM, 1000);
    TEST_UTIL.getConfiguration().setInt(QuotaUtil.QUOTA_DEFAULT_USER_MACHINE_WRITE_NUM, 2000);

    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.waitTableAvailable(QuotaTableUtil.QUOTA_TABLE_NAME);
  }

  @Test
  public void testUserQuotaLookup() throws Exception {
    QuotaCache quotaCache =
      ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleUser("my_user", ThrottleType.READ_NUMBER, 3737,
      TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("my_user");
    QuotaLimiter quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific user quota, fall back to default
    ugi = UserGroupInformation.createRemoteUser("my_user2");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(1000, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    ugi = UserGroupInformation.createRemoteUser("my_user");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    ugi = UserGroupInformation.createRemoteUser("my_user2");
    quotaLimiter = quotaCache.getUserLimiter(ugi, TableName.valueOf("my_table"));
    assertEquals(1000, quotaLimiter.getReadNumLimit());
  }

  @Test
  public void testDefaultsFillThrottleTypesNotSetByUser() throws Exception {
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleUser("my_user", ThrottleType.READ_NUMBER, 3737,
      TimeUnit.MINUTES));
    admin.setQuota(QuotaSettingsFactory.bypassGlobals("bypass_user", true));

    QuotaLimiter quotaLimiter = refreshAndGetUserLimiter("my_user", "my_table");
    assertEquals(3737, quotaLimiter.getReadNumLimit());
    assertEquals(2000, quotaLimiter.getWriteNumLimit());

    quotaLimiter = refreshAndGetUserLimiter("bypass_user", "my_table");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
    assertEquals(Long.MAX_VALUE, quotaLimiter.getWriteNumLimit());
  }

  @Test
  public void testUserTableAndNamespaceQuotasReplaceDefaultsThere() throws Exception {
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleUser("my_user", TableName.valueOf("my_table"),
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));
    admin.createNamespace(NamespaceDescriptor.create("my_namespace").build());
    admin.setQuota(QuotaSettingsFactory.throttleUser("ns_user", "my_namespace",
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));

    QuotaLimiter quotaLimiter = refreshAndGetUserLimiter("my_user", "my_table");
    assertEquals(3737, quotaLimiter.getReadNumLimit());
    assertEquals(Long.MAX_VALUE, quotaLimiter.getWriteNumLimit());

    quotaLimiter = refreshAndGetUserLimiter("my_user", "my_table2");
    assertEquals(1000, quotaLimiter.getReadNumLimit());
    assertEquals(2000, quotaLimiter.getWriteNumLimit());

    quotaLimiter = refreshAndGetUserLimiter("ns_user", "my_namespace:my_table");
    assertEquals(3737, quotaLimiter.getReadNumLimit());
    assertEquals(Long.MAX_VALUE, quotaLimiter.getWriteNumLimit());

    quotaLimiter = refreshAndGetUserLimiter("ns_user", "my_table");
    assertEquals(1000, quotaLimiter.getReadNumLimit());
    assertEquals(2000, quotaLimiter.getWriteNumLimit());
  }

  @Test
  public void testTableQuotaLookup() throws Exception {
    QuotaCache quotaCache =
      ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleTable(TableName.valueOf("my_table"),
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific table quota, fall back to default
    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table2"));
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table"));
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getTableLimiter(TableName.valueOf("my_table2"));
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  @Test
  public void testNamespaceQuotaLookup() throws Exception {
    QuotaCache quotaCache =
      ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleNamespace("my_namespace", ThrottleType.READ_NUMBER,
      3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific namespace quota, fall back to default
    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getNamespaceLimiter("my_namespace2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  @Test
  public void testRegionServerQuotaLookup() throws Exception {
    QuotaCache quotaCache =
      ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
    final Admin admin = TEST_UTIL.getAdmin();
    admin.setQuota(QuotaSettingsFactory.throttleRegionServer("my_region_server",
      ThrottleType.READ_NUMBER, 3737, TimeUnit.MINUTES));

    // Setting a quota and then looking it up from the cache should work, even if the cache has not
    // refreshed
    QuotaLimiter quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    // if no specific server quota, fall back to default
    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());

    // still works after refresh
    quotaCache.forceSynchronousCacheRefresh();
    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server");
    assertEquals(3737, quotaLimiter.getReadNumLimit());

    quotaLimiter = quotaCache.getRegionServerQuotaLimiter("my_region_server2");
    assertEquals(Long.MAX_VALUE, quotaLimiter.getReadNumLimit());
  }

  private static QuotaLimiter refreshAndGetUserLimiter(String user, String table) throws Exception {
    QuotaCache quotaCache =
      ThrottleQuotaTestUtil.getQuotaCaches(TEST_UTIL).stream().findAny().get();
    quotaCache.forceSynchronousCacheRefresh();
    return quotaCache.getUserLimiter(UserGroupInformation.createRemoteUser(user),
      TableName.valueOf(table));
  }
}
