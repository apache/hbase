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
package org.apache.hadoop.hbase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.Snapshot;
import com.codahale.metrics.UniformReservoir;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.NoSuchElementException;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.PerformanceEvaluation.RandomReadTest;
import org.apache.hadoop.hbase.PerformanceEvaluation.Status;
import org.apache.hadoop.hbase.PerformanceEvaluation.TestOptions;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.regionserver.CompactingMemStore;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.GsonUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.gson.Gson;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestPerformanceEvaluation {

  private static final HBaseTestingUtil HTU = new HBaseTestingUtil();

  @Test
  public void testDefaultInMemoryCompaction() {
    PerformanceEvaluation.TestOptions defaultOpts = new PerformanceEvaluation.TestOptions();
    assertEquals(CompactingMemStore.COMPACTING_MEMSTORE_TYPE_DEFAULT,
      defaultOpts.getInMemoryCompaction().toString());
    TableDescriptor tableDescriptor = PerformanceEvaluation.getTableDescriptor(defaultOpts);
    for (ColumnFamilyDescriptor familyDescriptor : tableDescriptor.getColumnFamilies()) {
      assertEquals(CompactingMemStore.COMPACTING_MEMSTORE_TYPE_DEFAULT,
        familyDescriptor.getInMemoryCompaction().toString());
    }
  }

  @Test
  public void testSerialization() {
    PerformanceEvaluation.TestOptions options = new PerformanceEvaluation.TestOptions();
    assertFalse(options.isAutoFlush());
    options.setAutoFlush(true);
    Gson gson = GsonUtil.createGson().create();
    String optionsString = gson.toJson(options);
    PerformanceEvaluation.TestOptions optionsDeserialized =
      gson.fromJson(optionsString, PerformanceEvaluation.TestOptions.class);
    assertTrue(optionsDeserialized.isAutoFlush());
  }

  /**
   * Exercise the mr spec writing. Simple assertions to make sure it is basically working.
   */
  @Test
  public void testWriteInputFile() throws IOException {
    TestOptions opts = new PerformanceEvaluation.TestOptions();
    final int clients = 10;
    opts.setNumClientThreads(clients);
    opts.setPerClientRunRows(10);
    Path dir =
      PerformanceEvaluation.writeInputFile(HTU.getConfiguration(), opts, HTU.getDataTestDir());
    FileSystem fs = FileSystem.get(HTU.getConfiguration());
    Path p = new Path(dir, PerformanceEvaluation.JOB_INPUT_FILENAME);
    long len = fs.getFileStatus(p).getLen();
    assertTrue(len > 0);
    byte[] content = new byte[(int) len];
    try (FSDataInputStream dis = fs.open(p)) {
      dis.readFully(content);
      BufferedReader br = new BufferedReader(
        new InputStreamReader(new ByteArrayInputStream(content), StandardCharsets.UTF_8));
      int count = 0;
      while (br.readLine() != null) {
        count++;
      }
      assertEquals(clients, count);
    }
  }

  @Test
  public void testSizeCalculation() {
    TestOptions opts = new PerformanceEvaluation.TestOptions();
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    long rows = opts.getPerClientRunRows();
    // Default row count
    final int defaultPerClientRunRows = 1024 * 1024;
    assertEquals(defaultPerClientRunRows, rows);
    // If size is 2G, then twice the row count.
    opts.setSize(2.0f);
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    assertEquals(defaultPerClientRunRows * 2, opts.getPerClientRunRows());
    // If two clients, then they get half the rows each.
    opts.setNumClientThreads(2);
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    assertEquals(defaultPerClientRunRows, opts.getPerClientRunRows());
    // What if valueSize is 'random'? Then half of the valueSize so twice the rows.
    opts.valueRandom = true;
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    assertEquals(defaultPerClientRunRows * 2, opts.getPerClientRunRows());
  }

  @Test
  public void testRandomReadCalculation() {
    TestOptions opts = new PerformanceEvaluation.TestOptions();
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    long rows = opts.getPerClientRunRows();
    // Default row count
    final int defaultPerClientRunRows = 1024 * 1024;
    assertEquals(defaultPerClientRunRows, rows);
    // If size is 2G, then twice the row count.
    opts.setSize(2.0f);
    opts.setPerClientRunRows(1000);
    opts.setCmdName(PerformanceEvaluation.RANDOM_READ);
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    assertEquals(1000, opts.getPerClientRunRows());
    // If two clients, then they get half the rows each.
    opts.setNumClientThreads(2);
    opts = PerformanceEvaluation.calculateRowsAndSize(opts);
    assertEquals(1000, opts.getPerClientRunRows());
    // assuming we will get one before this loop expires
    boolean foundValue = false;
    for (int i = 0; i < 10000000; i++) {
      long randomRow = PerformanceEvaluation.generateRandomRow(opts.totalRows);
      if (randomRow > 1000) {
        foundValue = true;
        break;
      }
    }
    assertTrue(foundValue, "We need to get a value more than 1000");
  }

  @Test
  public void testZipfian() throws NoSuchMethodException, SecurityException, InstantiationException,
    IllegalAccessException, IllegalArgumentException, InvocationTargetException {
    TestOptions opts = new PerformanceEvaluation.TestOptions();
    opts.setValueZipf(true);
    final int valueSize = 1024;
    opts.setValueSize(valueSize);
    RandomReadTest rrt = new RandomReadTest(null, opts, null);
    Constructor<?> ctor =
      Histogram.class.getDeclaredConstructor(com.codahale.metrics.Reservoir.class);
    ctor.setAccessible(true);
    Histogram histogram = (Histogram) ctor.newInstance(new UniformReservoir(1024 * 500));
    for (int i = 0; i < 100; i++) {
      histogram.update(rrt.getValueLength());
    }
    Snapshot snapshot = histogram.getSnapshot();
    double stddev = snapshot.getStdDev();
    assertTrue(stddev != 0 && stddev != 1.0);
    assertTrue(snapshot.getStdDev() != 0);
    double median = snapshot.getMedian();
    assertTrue(median != 0 && median != 1 && median != valueSize);
  }

  @Test
  public void testParseOptsRowZipfOpsPerSecAndIntendedLatency() {
    Queue<String> opts = new LinkedList<>();
    opts.offer("--rowZipf=1.2");
    opts.offer("--opsPerSec=500");
    opts.offer("--intendedLatency");
    opts.offer("randomRead");
    opts.offer("4");
    TestOptions options = PerformanceEvaluation.parseOpts(opts);
    assertEquals(1.2, options.getRowZipf(), 0);
    assertEquals(500, options.getOpsPerSec());
    TestOptions copy = new TestOptions(options);
    assertEquals(1.2, copy.getRowZipf(), 0);
    assertEquals(500, copy.getOpsPerSec());
    assertTrue(copy.isIntendedLatency());
  }

  @Test
  public void testParseOptsRejectsInvalidRowZipfOpsPerSecAndIntendedLatency() {
    for (String[] args : new String[][] { { "--rowZipf=-0.5" }, { "--rowZipf=NaN" },
      { "--opsPerSec=-1" }, { "--opsPerSec=1000000001" }, { "--intendedLatency" },
      { "--rows=" + (Integer.MAX_VALUE + 1L), "--rowZipf=1.2" } }) {
      Queue<String> opts = new LinkedList<>(Arrays.asList(args));
      opts.offer("randomRead");
      opts.offer("1");
      assertThrows(IllegalArgumentException.class, () -> PerformanceEvaluation.parseOpts(opts),
        Arrays.toString(args));
    }
  }

  @Test
  public void testParseOptsAcceptsOpsPerSecOfOnePerNanosecond() {
    Queue<String> opts =
      new LinkedList<>(Arrays.asList("--opsPerSec=1000000000", "randomRead", "1"));
    assertEquals(1000000000, PerformanceEvaluation.parseOpts(opts).getOpsPerSec());
  }

  @Test
  public void testRandomRowWithRowZipf() throws IOException {
    final int totalRows = 10000;
    final int draws = 100000;
    long[] zipf = drawRandomRows(totalRows, 1.2, draws);
    long[] uniform = drawRandomRows(totalRows, 0, draws);
    // The 10 most popular of 10000 rows take about half of the draws with exponent 1.2, and well
    // under 1% when the rows are picked uniformly.
    assertTrue(sumOfLargest(zipf, 10) > draws * 0.3, "zipf top 10: " + sumOfLargest(zipf, 10));
    assertTrue(sumOfLargest(uniform, 10) < draws * 0.05,
      "uniform top 10: " + sumOfLargest(uniform, 10));
    // The popular rows spread over the key space instead of filling its first tenth.
    int popularOutsideFirstTenth = 0;
    long[] sorted = zipf.clone();
    Arrays.sort(sorted);
    long tenthLargest = sorted[totalRows - 10];
    for (int row = totalRows / 10; row < totalRows; row++) {
      if (zipf[row] >= tenthLargest) {
        popularOutsideFirstTenth++;
      }
    }
    assertTrue(popularOutsideFirstTenth >= 5,
      "popular rows outside the first tenth: " + popularOutsideFirstTenth);
  }

  @Test
  public void testRowZipfFollowsTheExponent() throws IOException {
    final int totalRows = 10000;
    final int draws = 200000;
    for (double exponent : new double[] { 0.5, 0.99, 1.2 }) {
      long[] counts = drawRandomRows(totalRows, exponent, draws);
      PerformanceEvaluation.ZipfRowGenerator generator =
        new PerformanceEvaluation.ZipfRowGenerator(totalRows, exponent);
      for (int topRanks : new int[] { 1, 10, 100 }) {
        long hits = 0;
        for (int rank = 0; rank < topRanks; rank++) {
          hits += counts[(int) generator.rankToRow(rank)];
        }
        double expected = harmonic(topRanks, exponent) / harmonic(totalRows, exponent);
        assertEquals(expected, (double) hits / draws, 0.01,
          "share of the top " + topRanks + " ranks with exponent " + exponent);
      }
    }
  }

  private static double harmonic(int n, double exponent) {
    double sum = 0;
    for (int k = 1; k <= n; k++) {
      sum += Math.pow(k, -exponent);
    }
    return sum;
  }

  private static long[] drawRandomRows(int totalRows, double rowZipf, int draws)
    throws IOException {
    TestOptions opts = new TestOptions();
    opts.totalRows = totalRows;
    opts.setRowZipf(rowZipf);
    RandomReadTest rrt = new RandomReadTest(null, opts, null);
    long[] counts = new long[totalRows];
    for (int i = 0; i < draws; i++) {
      long row = Long.parseLong(Bytes.toString(rrt.getRandomRow()));
      assertTrue(row >= 0 && row < totalRows, "row out of range: " + row);
      counts[(int) row]++;
    }
    return counts;
  }

  private static long sumOfLargest(long[] counts, int n) {
    long[] sorted = counts.clone();
    Arrays.sort(sorted);
    long sum = 0;
    for (int i = sorted.length - n; i < sorted.length; i++) {
      sum += sorted[i];
    }
    return sum;
  }

  @Test
  public void testZipfRowGeneratorIsSharedForTheSameRowsAndExponent() {
    PerformanceEvaluation.ZipfRowGenerator first =
      PerformanceEvaluation.ZipfRowGenerator.of(1000, 0.99);
    assertSame(first, PerformanceEvaluation.ZipfRowGenerator.of(1000, 0.99));
    PerformanceEvaluation.ZipfRowGenerator otherRows =
      PerformanceEvaluation.ZipfRowGenerator.of(2000, 0.99);
    assertNotSame(first, otherRows);
    assertNotSame(otherRows, PerformanceEvaluation.ZipfRowGenerator.of(2000, 1.2));
  }

  @Test
  public void testZipfRowStrideMapsRanksOneToOne() {
    for (long totalRows : new long[] { 1, 2, 10, 1000, 1024, 10000 }) {
      long stride = PerformanceEvaluation.ZipfRowGenerator.coprimeStride(totalRows);
      Set<Long> rows = new HashSet<>();
      for (long rank = 0; rank < totalRows; rank++) {
        rows.add(rank * stride % totalRows);
      }
      assertEquals(totalRows, rows.size(), "rows reached with " + totalRows + " total rows");
    }
  }

  @Test
  public void testOpsPerSecLimitsTheRate() throws Exception {
    final int rows = 50;
    final int opsPerSec = 500;
    long elapsed = timeRows(rows, opsPerSec);
    // The 50th row may not start before 49 intervals of 2ms have passed.
    assertTrue(elapsed >= TimeUnit.MILLISECONDS.toNanos(98), "elapsed nanos: " + elapsed);
    assertTrue(timeRows(rows, 0) < TimeUnit.MILLISECONDS.toNanos(98),
      "rows without a limit should not wait");
  }

  @Test
  public void testIntendedLatencyStartsAtTheSchedule() throws Exception {
    final long intervalNanos = TimeUnit.SECONDS.toNanos(1) / 500;
    // The first row takes 20ms, so the next rows are behind the 2ms schedule.
    long[] intended = rowStartTimes(true);
    for (int i = 1; i < intended.length; i++) {
      assertEquals(i * intervalNanos, intended[i] - intended[0], "row " + i);
    }
    long[] sent = rowStartTimes(false);
    assertTrue(sent[1] - sent[0] >= TimeUnit.MILLISECONDS.toNanos(20),
      "second row sent " + (sent[1] - sent[0]) + "ns after the first");
  }

  private static long[] rowStartTimes(boolean intendedLatency) throws Exception {
    TestOptions opts = new TestOptions();
    opts.setPerClientRunRows(5);
    opts.setOpsPerSec(500);
    opts.setIntendedLatency(intendedLatency);
    long[] startTimes = new long[5];
    RandomReadTest test = new RandomReadTest(null, opts, null) {
      @Override
      boolean testRow(long i, long startTime) throws InterruptedException {
        startTimes[(int) i] = startTime;
        if (i == 0) {
          Thread.sleep(20);
        }
        return false;
      }
    };
    test.testTimed();
    return startTimes;
  }

  private static long timeRows(int rows, int opsPerSec) throws Exception {
    TestOptions opts = new TestOptions();
    opts.setPerClientRunRows(rows);
    opts.setOpsPerSec(opsPerSec);
    long[] ran = new long[1];
    RandomReadTest test = new RandomReadTest(null, opts, null) {
      @Override
      boolean testRow(long i, long startTime) {
        ran[0]++;
        return false;
      }
    };
    long start = System.nanoTime();
    test.testTimed();
    long elapsed = System.nanoTime() - start;
    assertEquals(rows, ran[0]);
    return elapsed;
  }

  @Test
  public void testSetBufferSizeOption() {
    TestOptions opts = new PerformanceEvaluation.TestOptions();
    long bufferSize = opts.getBufferSize();
    assertEquals(bufferSize, 2L * 1024L * 1024L);
    opts.setBufferSize(64L * 1024L);
    bufferSize = opts.getBufferSize();
    assertEquals(bufferSize, 64L * 1024L);
  }

  @Test
  public void testParseOptsWithThreads() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    int threads = 1;
    opts.offer(cmdName);
    opts.offer(String.valueOf(threads));
    PerformanceEvaluation.TestOptions options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertNotNull(options.getCmdName());
    assertEquals(cmdName, options.getCmdName());
    assertEquals(threads, options.getNumClientThreads());
  }

  @Test
  public void testParseOptsWrongThreads() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    opts.offer(cmdName);
    opts.offer("qq");
    try {
      PerformanceEvaluation.parseOpts(opts);
    } catch (IllegalArgumentException e) {
      System.out.println(e.getMessage());
      assertEquals("Command " + cmdName + " does not have threads number", e.getMessage());
      assertTrue(e.getCause() instanceof NumberFormatException);
    }
  }

  @Test
  public void testParseOptsNoThreads() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    try {
      PerformanceEvaluation.parseOpts(opts);
    } catch (IllegalArgumentException e) {
      System.out.println(e.getMessage());
      assertEquals("Command " + cmdName + " does not have threads number", e.getMessage());
      assertTrue(e.getCause() instanceof NoSuchElementException);
    }
  }

  @Test
  public void testParseOptsMultiPuts() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    opts.offer("--multiPut=10");
    opts.offer(cmdName);
    opts.offer("64");
    PerformanceEvaluation.TestOptions options = null;
    try {
      options = PerformanceEvaluation.parseOpts(opts);
      fail("should fail");
    } catch (IllegalArgumentException e) {
      System.out.println(e.getMessage());
    }

    // Re-create options
    opts = new LinkedList<>();
    opts.offer("--autoFlush=true");
    opts.offer("--multiPut=10");
    opts.offer(cmdName);
    opts.offer("64");

    options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertNotNull(options.getCmdName());
    assertEquals(cmdName, options.getCmdName());
    assertEquals(10, options.getMultiPut());
  }

  @Test
  public void testParseOptsMultiPutsAndAutoFlushOrder() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    String cmdMultiPut = "--multiPut=10";
    String cmdAutoFlush = "--autoFlush=true";
    opts.offer(cmdAutoFlush);
    opts.offer(cmdMultiPut);
    opts.offer(cmdName);
    opts.offer("64");
    PerformanceEvaluation.TestOptions options = null;
    options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertEquals(true, options.autoFlush);
    assertEquals(10, options.getMultiPut());

    // Change the order of AutoFlush and Multiput
    opts = new LinkedList<>();
    opts.offer(cmdMultiPut);
    opts.offer(cmdAutoFlush);
    opts.offer(cmdName);
    opts.offer("64");

    options = null;
    options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertEquals(10, options.getMultiPut());
    assertEquals(true, options.autoFlush);
  }

  @Test
  public void testParseOptsConnCount() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    opts.offer("--oneCon=true");
    opts.offer("--connCount=10");
    opts.offer(cmdName);
    opts.offer("64");
    PerformanceEvaluation.TestOptions options = null;
    try {
      options = PerformanceEvaluation.parseOpts(opts);
      fail("should fail");
    } catch (IllegalArgumentException e) {
      System.out.println(e.getMessage());
    }

    opts = new LinkedList<>();
    opts.offer("--connCount=10");
    opts.offer(cmdName);
    opts.offer("64");

    options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertNotNull(options.getCmdName());
    assertEquals(cmdName, options.getCmdName());
    assertEquals(10, options.getConnCount());
  }

  @Test
  public void testParseOptsValueRandom() {
    Queue<String> opts = new LinkedList<>();
    String cmdName = "sequentialWrite";
    opts.offer("--valueRandom");
    opts.offer("--valueZipf");
    opts.offer(cmdName);
    opts.offer("64");
    PerformanceEvaluation.TestOptions options = null;
    try {
      options = PerformanceEvaluation.parseOpts(opts);
      fail("should fail");
    } catch (IllegalStateException e) {
      System.out.println(e.getMessage());
    }

    opts = new LinkedList<>();
    opts.offer("--valueRandom");
    opts.offer(cmdName);
    opts.offer("64");

    options = PerformanceEvaluation.parseOpts(opts);

    assertNotNull(options);
    assertNotNull(options.getCmdName());
    assertEquals(cmdName, options.getCmdName());
    assertEquals(true, options.valueRandom);
  }

  @Test
  public void testCustomTestClassOptions() throws IOException {
    Queue<String> opts = new LinkedList<>();
    // create custom properties that can be used for a custom test class
    Properties commandProps = new Properties();
    commandProps.put("prop1", "val1");
    String cmdPropsFilePath =
      this.getClass().getClassLoader().getResource("").getPath() + "cmd_properties.txt";
    FileWriter writer = new FileWriter(new File(cmdPropsFilePath));
    commandProps.store(writer, null);
    // create opts for the custom test class - commandPropertiesFile, testClassName
    opts.offer("--commandPropertiesFile=" + "cmd_properties.txt");
    String testClassName = "org.apache.hadoop.hbase.TestPerformanceEvaluation$PESampleTestImpl";
    opts.offer(testClassName);
    opts.offer("1");
    PerformanceEvaluation.TestOptions options = PerformanceEvaluation.parseOpts(opts);
    assertNotNull(options);
    assertNotNull(options.getCmdName());
    assertEquals(testClassName, options.getCmdName());
    assertNotNull(options.getCommandProperties());
    assertEquals("val1", options.getCommandProperties().get("prop1"));
  }

  static class PESampleTestImpl extends PerformanceEvaluation.Test {

    PESampleTestImpl(Connection con, TestOptions options, Status status) {
      super(con, options, status);
    }

    @Override
    void onStartup() throws IOException {
    }

    @Override
    void onTakedown() throws IOException {
    }

    @Override
    boolean testRow(long i, long startTime) throws IOException, InterruptedException {
      return false;
    }
  }

  @Test
  public void testParseBooleanFlags() {
    final Queue<String> opts = new LinkedList<>();
    opts.offer("--valueRandom");
    opts.offer("--autoFlush"); // default: false
    opts.offer("--inmemory=true"); // default: false
    opts.offer("--writeToWAL=false"); // default: true
    opts.offer(PerformanceEvaluation.RANDOM_READ);
    opts.offer("1");

    final PerformanceEvaluation.TestOptions options = PerformanceEvaluation.parseOpts(opts);
    assertTrue(options.valueRandom);
    assertTrue(options.autoFlush);
    assertTrue(options.inMemoryCF);
    assertFalse(options.writeToWAL);
    assertEquals(PerformanceEvaluation.RANDOM_READ, options.getCmdName());
    assertEquals(1, options.getNumClientThreads());
  }

  @Test
  public void testOptionMissingValue() {
    final Queue<String> opts = new LinkedList<>();
    opts.offer("--presplit");
    assertThrows(IllegalArgumentException.class, () -> PerformanceEvaluation.parseOpts(opts));
  }
}
