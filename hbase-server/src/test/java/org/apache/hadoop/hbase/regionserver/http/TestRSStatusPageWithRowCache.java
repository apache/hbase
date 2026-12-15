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
package org.apache.hadoop.hbase.regionserver.http;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.regionserver.RowCache;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.TestServerHttpUtils;
import org.apache.hadoop.util.StringUtils.TraditionalBinaryPrefix;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests the Row Cache tab of the region server status page when the row cache is enabled.
 */
@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestRSStatusPageWithRowCache {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final TableName TABLE_NAME = TableName.valueOf("TestRSStatusPageWithRowCache");
  private static final byte[] CF = Bytes.toBytes("cf");
  private static final byte[] ROW = Bytes.toBytes("row");

  @BeforeAll
  public static void beforeClass() throws Exception {
    Configuration conf = UTIL.getConfiguration();
    // Make room for the row cache, since the default heap fractions already add up to 100%
    conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.01f);
    conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.39f);
    conf.setInt(HConstants.REGIONSERVER_INFO_PORT, 0);
    UTIL.startMiniCluster(1);
    UTIL.getAdmin().createTable(TableDescriptorBuilder.newBuilder(TABLE_NAME)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of(CF)).setRowCacheEnabled(true).build());
  }

  @AfterAll
  public static void afterClass() throws Exception {
    UTIL.shutdownMiniCluster();
  }

  @Test
  public void testRowCacheStats() throws Exception {
    // No request has reached the row cache yet, so there is no hit ratio to show
    String page = getRowCacheTab();
    assertFalse(page.contains("Row cache is disabled."));
    assertTrue(page.contains("<td>Hits</td><td>0</td>"), page);
    assertTrue(page.contains("<td>AllTimeHitRatio</td><td>-</td>"), page);
    assertTrue(page.contains("<td>TooLargeRows</td><td>0</td>"), page);
    // The limit of the row size is shown with the size of the row cache it is derived from
    RowCache rowCache = UTIL.getHBaseCluster().getRegionServer(0).getRowCache();
    String limit = "larger than "
      + TraditionalBinaryPrefix.long2String(rowCache.getMaxRowSize(), "B", 1) + ", 1% of the "
      + TraditionalBinaryPrefix.long2String(rowCache.getMaxSize(), "B", 1) + " row cache";
    assertTrue(page.contains(limit.replaceAll("\\s", "")), page);

    byte[] largeRow = Bytes.toBytes("largeRow");
    long maxRowSize = rowCache.getMaxRowSize();
    try (Table table = UTIL.getConnection().getTable(TABLE_NAME)) {
      table.put(new Put(ROW).addColumn(CF, Bytes.toBytes("q"), Bytes.toBytes("v")));
      table
        .put(new Put(largeRow).addColumn(CF, Bytes.toBytes("q"), new byte[(int) maxRowSize + 1]));
      UTIL.getAdmin().flush(TABLE_NAME);
      // The first Get misses and caches the row, and the others hit it
      for (int i = 0; i < 4; i++) {
        table.get(new Get(ROW));
      }
      // A row too large for the row cache misses and is counted instead of cached
      table.get(new Get(largeRow));
      // A Get of a subset of the columns is not served by the row cache
      table.get(new Get(ROW).addColumn(CF, Bytes.toBytes("q")));
    }

    // The hit and miss counts differ so that the assertions tell them apart
    page = getRowCacheTab();
    assertTrue(page.contains("<td>Count</td><td>1</td>"), page);
    assertTrue(page.contains("<td>TooLargeRows</td><td>1</td>"), page);
    assertTrue(page.contains("<td>Hits</td><td>3</td>"), page);
    assertTrue(page.contains("<td>Misses</td><td>2</td>"), page);
    assertTrue(page.contains("<td>AllTimeHitRatio</td><td>60.00%</td>"), page);
    assertTrue(page.contains("<td>EvictedRows</td><td>0</td>"), page);
    assertTrue(page.contains("<td>UncacheableGets</td><td>1</td>"), page);

    // A mutation of the cached row invalidates it
    try (Table table = UTIL.getConnection().getTable(TABLE_NAME)) {
      table.put(new Put(ROW).addColumn(CF, Bytes.toBytes("q"), Bytes.toBytes("v2")));
    }
    page = getRowCacheTab();
    assertTrue(page.contains("<td>Count</td><td>0</td>"), page);
    assertTrue(page.contains("<td>InvalidatedRows</td><td>1</td>"), page);
    assertTrue(page.contains("<td>EvictedRows</td><td>0</td>"), page);
  }

  /**
   * Returns the Row Cache tab of the status page, without whitespace so that the assertions do not
   * depend on the layout of the template.
   */
  private static String getRowCacheTab() throws Exception {
    ServerName serverName = UTIL.getHBaseCluster().getRegionServer(0).getServerName();
    int infoPort = UTIL.getHBaseCluster().getRegionServer(0).getInfoServer().getPort();
    URL url = new URL("http://" + serverName.getHostname() + ":" + infoPort + "/regionserver.jsp");
    String page = TestServerHttpUtils.getPageContent(url, "text/html;charset=utf-8");
    int start = page.indexOf("id=\"tab_row_cache\"");
    assertTrue(start >= 0, page);
    int end = page.indexOf("</div>", start);
    assertTrue(end >= 0, page);
    return page.substring(start, end).replaceAll("\\s", "");
  }
}
