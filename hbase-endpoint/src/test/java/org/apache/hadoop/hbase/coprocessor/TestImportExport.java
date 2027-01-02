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
package org.apache.hadoop.hbase.coprocessor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.mapreduce.TestImportExportBase;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(LargeTests.TAG)
public class TestImportExport extends TestImportExportBase {

  @BeforeAll
  public static void beforeClass() throws Throwable {
    UTIL.getConfiguration().setStrings(CoprocessorHost.REGION_COPROCESSOR_CONF_KEY,
      org.apache.hadoop.hbase.coprocessor.Export.class.getName());
    TestImportExportBase.setUpBeforeClass();
  }

  @AfterAll
  public static void afterClass() throws Throwable {
    UTIL.shutdownMiniCluster();
  }

  @Override
  protected boolean runExport(String[] args) throws Throwable {
    Export.run(new Configuration(UTIL.getConfiguration()), args);
    return true;
  }

  @Override
  protected void runExportMain(String[] args) throws Throwable {
    Export.main(args);
  }

  @Test
  @Disabled
  @Override
  public void testImport94Table() throws Throwable {
    // Skip the test which is unrelated to the coprocessor.Export.
  }

  /**
   * Verifies that endpoint exports match equivalent client scans across row ranges spanning
   * bounded, unbounded, and multi-region boundaries of a presplit table.
   */
  @Test
  public void testExportRowRangeMatchesClientScan() throws Throwable {
    byte[] family = Bytes.toBytes("f");
    byte[] qualifier = Bytes.toBytes("q");
    byte[][] splitKeys = { Bytes.toBytes("b"), Bytes.toBytes("d") };
    try (Table table = UTIL.createTable(EXPORT_TABLE, family, splitKeys)) {
      List<Put> puts = new ArrayList<>();
      for (char prefix = 'a'; prefix <= 'e'; prefix++) {
        for (int i = 0; i < 10; i++) {
          byte[] row = Bytes.toBytes(prefix + Integer.toString(i));
          puts.add(new Put(row).addColumn(family, qualifier, row));
        }
      }
      table.put(puts);

      String[][] ranges = {
        // Entirely within the last region.
        { "d3", "d7" },
        // From the middle region into the last region.
        { "c5", "e5" },
        // From the first region into the middle region.
        { "a5", "c5" },
        // Across all regions.
        { "a5", "e5" },
        // Entirely within the middle region.
        { "b2", "c8" },
        // Unbounded stop row.
        { "c5", "" } };
      for (int i = 0; i < ranges.length; i++) {
        byte[] startRow = Bytes.toBytes(ranges[i][0]);
        byte[] stopRow = Bytes.toBytes(ranges[i][1]);
        long expectedRows = 0;
        long expectedCells = 0;
        try (ResultScanner scanner =
          table.getScanner(new Scan().withStartRow(startRow).withStopRow(stopRow))) {
          for (Result result : scanner) {
            expectedRows++;
            expectedCells += result.size();
          }
        }
        Map<byte[],
          Export.Response> responses = Export.run(new Configuration(UTIL.getConfiguration()),
            EXPORT_TABLE, new Scan().withStartRow(startRow).withStopRow(stopRow),
            new Path(FQ_OUTPUT_DIR, "range" + i));
        long exportedRows = 0;
        long exportedCells = 0;
        for (Export.Response response : responses.values()) {
          exportedRows += response.getRowCount();
          exportedCells += response.getCellCount();
        }
        String range = "[" + ranges[i][0] + ", " + ranges[i][1] + ")";
        assertEquals(expectedRows, exportedRows, "rows exported for " + range);
        assertEquals(expectedCells, exportedCells, "cells exported for " + range);
      }
    }
  }
}
