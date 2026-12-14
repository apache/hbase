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
package org.apache.hadoop.hbase.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.IntegrationTestingUtility;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.ServerMetrics;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.mapreduce.TableMapReduceUtil;
import org.apache.hadoop.hbase.mapreduce.TableMapper;
import org.apache.hadoop.hbase.regionserver.HRegionServer;
import org.apache.hadoop.hbase.testclassification.IntegrationTests;
import org.apache.hadoop.hbase.tool.BulkLoadHFiles;
import org.apache.hadoop.hbase.util.AbstractHBaseTool;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.JVMClusterUtil;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.output.NullOutputFormat;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A version of {@link IntegrationTestBigLinkedList} that checks the row cache does not return stale
 * rows.
 * <p>
 * The plain test hardly reads through the row cache: Verify scans the table, and the walkers read
 * only the prev column, while the row cache serves only Gets that read every column family with no
 * qualifiers. Rows are also rarely rewritten, and a stale row only leaves some nodes unreferenced,
 * which Verify accepts.
 * <p>
 * This test creates the table with the row cache enabled, makes the walkers read whole rows, and
 * after each Verify runs an update and check job. Each mapper of that job takes a sample of the
 * rows of its split, which no other mapper writes. Its updater threads write an increasing
 * generation number to those rows with different kinds of mutations, a bulk loader thread bulk
 * loads HFiles with new generations of other rows, and both record the last acknowledged generation
 * of each row. Its checker threads read the same rows with whole row Gets, and count a stale row
 * when a Get returns a generation older than the one acknowledged before the Get was sent. When the
 * updates stop, every sampled row is read once with a Get and once with a Scan, which the row cache
 * does not serve, and the two must be equal. The test fails if any stale, missing, corrupt or
 * mismatched row is found, or if the row cache served too few of the Gets.
 */
@Tag(IntegrationTests.TAG)
public class IntegrationTestBigLinkedListWithRowCache extends IntegrationTestBigLinkedList {
  private static final Logger LOG =
    LoggerFactory.getLogger(IntegrationTestBigLinkedListWithRowCache.class);

  private static final String PREFIX = "IntegrationTestBigLinkedListWithRowCache.";
  static final String UPDATE_DURATION_MS_KEY = PREFIX + "update.duration.ms";
  static final String ROWS_PER_MAPPER_KEY = PREFIX + "rows.per.mapper";
  static final String UPDATER_THREADS_KEY = PREFIX + "updater.threads";
  static final String CHECKER_THREADS_KEY = PREFIX + "checker.threads";
  /** Interval between bulk loads of new generations. 0 disables the bulk loads. */
  static final String BULK_LOAD_INTERVAL_MS_KEY = PREFIX + "bulkload.interval.ms";
  /** Minimum share of the checker Gets that the row cache must serve. */
  static final String MIN_HIT_RATIO_KEY = PREFIX + "min.hit.ratio";
  /** Whether the tool reads the row cache hit count of each region server over JMX. */
  static final String CHECK_HITS_KEY = PREFIX + "check.hits";

  private static final long UPDATE_DURATION_MS_DEFAULT = 10 * 60 * 1000L;
  private static final int ROWS_PER_MAPPER_DEFAULT = 10000;
  private static final int UPDATER_THREADS_DEFAULT = 2;
  private static final int CHECKER_THREADS_DEFAULT = 4;
  private static final long BULK_LOAD_INTERVAL_MS_DEFAULT = 30 * 1000L;
  private static final int BULK_LOAD_ROWS = 100;
  private static final float MIN_HIT_RATIO_DEFAULT = 0.3f;
  private static final int MAX_BATCH = 5;
  private static final int MAX_ERRORS_TO_LOG = 10;

  protected static final byte[] COLUMN_GEN = Bytes.toBytes("gen");
  private static final byte[] COLUMN_TMP = Bytes.toBytes("tmp");

  enum Counts {
    ROWS,
    UPDATES,
    UPDATE_FAILURES,
    BULK_LOADS,
    BULK_LOAD_FAILURES,
    CHECK_AND_MUTATE_FAILED,
    INCREMENT_RESULTS_MISSING,
    CHECKS,
    CHECK_FAILURES,
    STALE,
    MISSING,
    CORRUPT,
    CACHE_MISMATCH
  }

  /** Counters that must stay at zero. */
  private static final Counts[] ERROR_COUNTS =
    { Counts.STALE, Counts.MISSING, Counts.CORRUPT, Counts.CACHE_MISMATCH };

  static class RowCacheGenerator extends Generator {
    @Override
    protected void createSchema() throws IOException {
      super.createSchema();
      TableName tableName = getTableName(getConf());
      try (Connection conn = ConnectionFactory.createConnection(getConf());
        Admin admin = conn.getAdmin()) {
        TableDescriptor td = admin.getDescriptor(tableName);
        if (!Boolean.TRUE.equals(td.getRowCacheEnabled())) {
          LOG.info("Enabling the row cache of {}", tableName);
          admin.modifyTable(TableDescriptorBuilder.newBuilder(td).setRowCacheEnabled(true).build());
        }
      }
    }
  }

  /**
   * Takes a sample of the rows of its split, then updates and checks them from several threads in
   * {@link #cleanup(Context)}.
   */
  static class UpdateCheckMapper extends TableMapper<NullWritable, NullWritable> {
    private int rowsPerMapper;
    private long seen;
    private final List<byte[]> keys = new ArrayList<>();
    private final List<byte[]> prevs = new ArrayList<>();

    @Override
    protected void setup(Context context) {
      rowsPerMapper =
        context.getConfiguration().getInt(ROWS_PER_MAPPER_KEY, ROWS_PER_MAPPER_DEFAULT);
    }

    @Override
    protected void map(ImmutableBytesWritable key, Result value, Context context) {
      byte[] prev = value.getValue(FAMILY_NAME, COLUMN_PREV);
      if (prev == null) {
        return;
      }
      // Reservoir sampling, so that the sample spreads over the whole split
      seen++;
      if (keys.size() < rowsPerMapper) {
        keys.add(value.getRow());
        prevs.add(prev);
      } else {
        long i = ThreadLocalRandom.current().nextLong(seen);
        if (i < rowsPerMapper) {
          keys.set((int) i, value.getRow());
          prevs.set((int) i, prev);
        }
      }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      context.getCounter(Counts.ROWS).increment(keys.size());
      if (keys.isEmpty()) {
        return;
      }
      Configuration conf = context.getConfiguration();
      try (Connection conn = ConnectionFactory.createConnection(conf)) {
        new UpdateCheck(conn, getTableName(conf), keys, prevs, context, conf).run();
      }
    }
  }

  /** Updates and checks the sampled rows of one mapper. */
  static class UpdateCheck {
    private final Connection conn;
    private final TableName tableName;
    private final byte[][] keys;
    private final byte[][] prevs;
    private final TableMapper<NullWritable, NullWritable>.Context context;
    private final long durationMs;
    private final int numUpdaters;
    private final int numCheckers;
    private final long bulkLoadIntervalMs;
    /** The updaters and the bulk loader, each of which writes its own share of the rows. */
    private final int numWriters;
    private final Configuration conf;
    /** The last generation of each row that a mutation acknowledged. 0 when none. */
    private final AtomicLongArray acked;
    /**
     * Counts of the threads. A Hadoop counter is not safe to increment from several threads, so
     * they are added to the job counters once the threads end.
     */
    private final Map<Counts, LongAdder> counts = new EnumMap<>(Counts.class);
    private volatile boolean stop;
    private volatile Throwable failure;
    private int errorsLogged;

    UpdateCheck(Connection conn, TableName tableName, List<byte[]> keys, List<byte[]> prevs,
      TableMapper<NullWritable, NullWritable>.Context context, Configuration conf) {
      this.conn = conn;
      this.tableName = tableName;
      this.keys = keys.toArray(new byte[0][]);
      this.prevs = prevs.toArray(new byte[0][]);
      this.context = context;
      this.durationMs = conf.getLong(UPDATE_DURATION_MS_KEY, UPDATE_DURATION_MS_DEFAULT);
      this.numUpdaters = conf.getInt(UPDATER_THREADS_KEY, UPDATER_THREADS_DEFAULT);
      this.numCheckers = conf.getInt(CHECKER_THREADS_KEY, CHECKER_THREADS_DEFAULT);
      this.bulkLoadIntervalMs =
        conf.getLong(BULK_LOAD_INTERVAL_MS_KEY, BULK_LOAD_INTERVAL_MS_DEFAULT);
      this.numWriters = numUpdaters + (bulkLoadIntervalMs > 0 ? 1 : 0);
      this.conf = conf;
      this.acked = new AtomicLongArray(this.keys.length);
      for (Counts c : Counts.values()) {
        counts.put(c, new LongAdder());
      }
    }

    private void count(Counts c) {
      counts.get(c).increment();
    }

    void run() throws IOException, InterruptedException {
      List<Thread> updaters = new ArrayList<>();
      for (int i = 0; i < numUpdaters; i++) {
        updaters.add(start("updater-" + i, new Updater(i)));
      }
      if (bulkLoadIntervalMs > 0) {
        updaters.add(start("bulkloader", new BulkLoader(numUpdaters)));
      }
      List<Thread> checkers = new ArrayList<>();
      for (int i = 0; i < numCheckers; i++) {
        checkers.add(start("checker-" + i, new Checker()));
      }
      try {
        long deadline = EnvironmentEdgeManager.currentTime() + durationMs;
        while (EnvironmentEdgeManager.currentTime() < deadline && failure == null) {
          Thread.sleep(1000);
          context.progress();
        }
        stop = true;
        for (Thread t : updaters) {
          t.join();
        }
        for (Thread t : checkers) {
          t.join();
        }
        if (failure != null) {
          throw new IOException("Update and check thread failed", failure);
        }
        finalCheck();
      } finally {
        stop = true;
        counts.forEach((c, n) -> context.getCounter(c).increment(n.sum()));
      }
    }

    private Thread start(String name, Runnable task) {
      Thread t = new Thread(() -> {
        try {
          task.run();
        } catch (Throwable e) {
          // The job reports only the message of the failure, so keep its stack trace here
          LOG.error("Thread {} failed", name, e);
          failure = e;
        }
      }, name);
      t.setDaemon(true);
      t.start();
      return t;
    }

    private synchronized void logError(Counts c, int i, String message) {
      count(c);
      if (errorsLogged++ < MAX_ERRORS_TO_LOG) {
        LOG.error("{} row {}: {}", c, Bytes.toStringBinary(keys[i]), message);
      }
    }

    /** Returns the generation in a row, 0 when the row has none. */
    private static long generation(Result result) {
      byte[] value = result.getValue(FAMILY_NAME, COLUMN_GEN);
      return value == null ? 0 : Bytes.toLong(value);
    }

    /**
     * Checks a row read after the generation {@code ackedBeforeRead} was acknowledged. Returns
     * false when the row is not as expected.
     */
    private boolean check(int i, Result result, long ackedBeforeRead) {
      if (result.isEmpty()) {
        logError(Counts.MISSING, i, "row is gone");
        return false;
      }
      byte[] prev = result.getValue(FAMILY_NAME, COLUMN_PREV);
      if (!Bytes.equals(prevs[i], prev)) {
        logError(Counts.CORRUPT, i, "prev changed to " + Bytes.toStringBinary(prev));
        return false;
      }
      long gen = generation(result);
      if (gen < ackedBeforeRead) {
        logError(Counts.STALE, i,
          "read generation " + gen + " after " + ackedBeforeRead + " was acknowledged");
        return false;
      }
      return true;
    }

    /**
     * Writes the rows whose index modulo the number of writers is its own index, so that each row
     * has a single writer and its generations increase.
     */
    private abstract class Writer implements Runnable {
      protected final int[] own;
      /** The highest generation written to each own row, acknowledged or not. */
      protected final long[] attempted;
      /** The highest timestamp written to each own row. */
      protected final long[] timestamps;

      Writer(int id) {
        int n = 0;
        for (int i = id; i < keys.length; i += numWriters) {
          n++;
        }
        own = new int[n];
        for (int i = id, j = 0; i < keys.length; i += numWriters, j++) {
          own[j] = i;
        }
        attempted = new long[n];
        timestamps = new long[n];
      }

      protected long nextGeneration(int j) {
        attempted[j] = Math.max(attempted[j], acked.get(own[j])) + 1;
        return attempted[j];
      }

      /**
       * Each write of a row carries a higher timestamp than the ones before it, and no lower than
       * the current time. Otherwise a write that the client gave up on, but the server applied,
       * could hide a newer generation and show up as a stale row: an increment takes its timestamp
       * from the server clock, so a later put must not carry a timestamp that lags behind it.
       */
      protected long nextTimestamp(int j) {
        timestamps[j] = Math.max(timestamps[j] + 1, EnvironmentEdgeManager.currentTime());
        return timestamps[j];
      }

      protected void acknowledge(int j, long gen) {
        attempted[j] = Math.max(attempted[j], gen);
        acked.accumulateAndGet(own[j], gen, Math::max);
        count(Counts.UPDATES);
      }
    }

    /** Writes its rows with Put, Increment, checkAndMutate, RowMutations and batches. */
    private final class Updater extends Writer {
      private final int id;
      /** Whether the stored generation of an own row may differ from the acknowledged one. */
      private final boolean[] uncertain;

      Updater(int id) {
        super(id);
        this.id = id;
        uncertain = new boolean[own.length];
      }

      @Override
      public void run() {
        if (own.length == 0) {
          return;
        }
        try (Table table = conn.getTable(tableName)) {
          ThreadLocalRandom rand = ThreadLocalRandom.current();
          while (!stop) {
            int j = rand.nextInt(own.length);
            try {
              switch (rand.nextInt(5)) {
                case 0:
                  put(table, j);
                  break;
                case 1:
                  increment(table, j);
                  break;
                case 2:
                  checkAndMutate(table, j);
                  break;
                case 3:
                  mutateRow(table, j);
                  break;
                default:
                  batch(table, rand);
                  break;
              }
            } catch (IOException e) {
              count(Counts.UPDATE_FAILURES);
              LOG.debug("Update of {} failed", Bytes.toStringBinary(keys[own[j]]), e);
            }
          }
        } catch (IOException e) {
          throw new RuntimeException("Updater " + id + " failed", e);
        }
      }

      private long next(int j) {
        // Until the mutation returns, the row may hold either generation
        uncertain[j] = true;
        return nextGeneration(j);
      }

      @Override
      protected void acknowledge(int j, long gen) {
        uncertain[j] = false;
        super.acknowledge(j, gen);
      }

      private Put newPut(int j, long gen) {
        return new Put(keys[own[j]]).addColumn(FAMILY_NAME, COLUMN_GEN, nextTimestamp(j),
          Bytes.toBytes(gen));
      }

      private void put(Table table, int j) throws IOException {
        long gen = next(j);
        table.put(newPut(j, gen));
        acknowledge(j, gen);
      }

      private void increment(Table table, int j) throws IOException {
        next(j);
        Result result =
          table.increment(new Increment(keys[own[j]]).addColumn(FAMILY_NAME, COLUMN_GEN, 1));
        Cell cell = result.getColumnLatestCell(FAMILY_NAME, COLUMN_GEN);
        if (cell == null) {
          // Under the chaos monkey an increment can come back without the cell. The generation of
          // the row is then unknown. Its timestamp is read back so that a later put stays above it
          count(Counts.INCREMENT_RESULTS_MISSING);
          cell = table.get(new Get(keys[own[j]]).addColumn(FAMILY_NAME, COLUMN_GEN))
            .getColumnLatestCell(FAMILY_NAME, COLUMN_GEN);
          if (cell != null) {
            timestamps[j] = Math.max(timestamps[j], cell.getTimestamp());
          }
          return;
        }
        // An increment writes at least the timestamp of the current cell plus one
        timestamps[j] = Math.max(timestamps[j], cell.getTimestamp());
        acknowledge(j, generation(result));
      }

      private void checkAndMutate(Table table, int j) throws IOException {
        if (uncertain[j]) {
          // The stored generation is unknown, so a condition on it would fail
          put(table, j);
          return;
        }
        long expected = acked.get(own[j]);
        long gen = next(j);
        CheckAndMutate.Builder builder = CheckAndMutate.newBuilder(keys[own[j]]);
        if (expected == 0) {
          builder.ifNotExists(FAMILY_NAME, COLUMN_GEN);
        } else {
          builder.ifEquals(FAMILY_NAME, COLUMN_GEN, Bytes.toBytes(expected));
        }
        CheckAndMutateResult result = table.checkAndMutate(builder.build(newPut(j, gen)));
        if (result.isSuccess()) {
          acknowledge(j, gen);
        } else {
          // A retry of a mutation that was applied can see its own write, so this alone is not an
          // error. A stale row is caught by the checkers.
          count(Counts.CHECK_AND_MUTATE_FAILED);
        }
      }

      private void mutateRow(Table table, int j) throws IOException {
        long gen = next(j);
        RowMutations mutations = new RowMutations(keys[own[j]]);
        mutations.add(newPut(j, gen));
        mutations.add(new Delete(keys[own[j]]).addColumns(FAMILY_NAME, COLUMN_TMP));
        table.mutateRow(mutations);
        acknowledge(j, gen);
      }

      private void batch(Table table, ThreadLocalRandom rand) throws IOException {
        int n = Math.min(own.length, 1 + rand.nextInt(MAX_BATCH));
        int[] js = new int[n];
        long[] gens = new long[n];
        List<Row> puts = new ArrayList<>(n);
        for (int k = 0; k < n; k++) {
          js[k] = rand.nextInt(own.length);
          gens[k] = next(js[k]);
          puts.add(newPut(js[k], gens[k]));
        }
        Object[] results = new Object[n];
        try {
          table.batch(puts, results);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException(e);
        } finally {
          for (int k = 0; k < n; k++) {
            if (results[k] instanceof Result) {
              acknowledge(js[k], gens[k]);
            }
          }
        }
      }
    }

    /**
     * Every interval, writes new generations of some of its rows to an HFile and bulk loads it. A
     * bulk load changes the store files of a region outside mutations, so a row cached before it
     * must not be served after it.
     */
    private final class BulkLoader extends Writer {
      BulkLoader(int id) {
        super(id);
      }

      @Override
      public void run() {
        if (own.length == 0) {
          return;
        }
        try {
          FileSystem fs = FileSystem.get(conf);
          Path baseDir = new Path(fs.getHomeDirectory(),
            "IntegrationTestBigLinkedListWithRowCache-bulkload/" + UUID.randomUUID());
          BulkLoadHFiles loader = BulkLoadHFiles.create(conf);
          try {
            for (int n = 0; sleepUntilNextLoad(); n++) {
              try {
                load(fs, loader, new Path(baseDir, Integer.toString(n)));
              } catch (IOException | RuntimeException e) {
                // The bulk load tool can also throw unchecked exceptions while the chaos monkey
                // moves regions. A failed bulk load acknowledges nothing, so the checks stay valid
                count(Counts.BULK_LOAD_FAILURES);
                LOG.warn("Bulk load failed", e);
              }
            }
          } finally {
            fs.delete(baseDir, true);
          }
        } catch (IOException e) {
          throw new RuntimeException("Bulk loader failed", e);
        }
      }

      private boolean sleepUntilNextLoad() {
        long deadline = EnvironmentEdgeManager.currentTime() + bulkLoadIntervalMs;
        while (!stop && EnvironmentEdgeManager.currentTime() < deadline) {
          try {
            Thread.sleep(100);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
          }
        }
        return !stop;
      }

      private void load(FileSystem fs, BulkLoadHFiles loader, Path dir) throws IOException {
        // Distinct rows in key order, as an HFile requires
        TreeMap<byte[], Integer> rows = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        ThreadLocalRandom rand = ThreadLocalRandom.current();
        for (int k = 0; k < Math.min(BULK_LOAD_ROWS, own.length); k++) {
          int j = rand.nextInt(own.length);
          rows.put(keys[own[j]], j);
        }
        Map<Integer, Long> gens = new HashMap<>();
        Path file = new Path(new Path(dir, Bytes.toString(FAMILY_NAME)), "hfile");
        try (HFile.Writer writer = HFile.getWriterFactoryNoCache(conf).withPath(fs, file)
          .withFileContext(new HFileContextBuilder().build()).create()) {
          for (Map.Entry<byte[], Integer> e : rows.entrySet()) {
            int j = e.getValue();
            long gen = nextGeneration(j);
            gens.put(j, gen);
            writer.append(new KeyValue(e.getKey(), FAMILY_NAME, COLUMN_GEN, nextTimestamp(j),
              Bytes.toBytes(gen)));
          }
        }
        Map<byte[], List<Path>> family2Files = new TreeMap<>(Bytes.BYTES_COMPARATOR);
        family2Files.put(FAMILY_NAME, Collections.singletonList(file));
        loader.bulkLoad(tableName, family2Files);
        count(Counts.BULK_LOADS);
        gens.forEach(this::acknowledge);
      }
    }

    /** Reads random rows with whole row Gets, alone or in a batch. */
    private final class Checker implements Runnable {
      @Override
      public void run() {
        try (Table table = conn.getTable(tableName)) {
          ThreadLocalRandom rand = ThreadLocalRandom.current();
          while (!stop) {
            int n = rand.nextBoolean() ? 1 : 1 + rand.nextInt(MAX_BATCH);
            int[] is = new int[n];
            long[] ackedBeforeRead = new long[n];
            List<Get> gets = new ArrayList<>(n);
            for (int k = 0; k < n; k++) {
              is[k] = rand.nextInt(keys.length);
              ackedBeforeRead[k] = acked.get(is[k]);
              gets.add(new Get(keys[is[k]]));
            }
            Result[] results;
            try {
              results = n == 1 ? new Result[] { table.get(gets.get(0)) } : table.get(gets);
            } catch (IOException e) {
              count(Counts.CHECK_FAILURES);
              LOG.debug("Check failed", e);
              continue;
            }
            for (int k = 0; k < n; k++) {
              count(Counts.CHECKS);
              check(is[k], results[k], ackedBeforeRead[k]);
            }
          }
        } catch (IOException e) {
          throw new RuntimeException("Checker failed", e);
        }
      }
    }

    /**
     * Once the updates stopped, reads every row with a Get and with a Scan, which the row cache
     * does not serve, and checks that they are equal. A row cache entry that a mutation failed to
     * invalidate shows up here.
     */
    private void finalCheck() throws IOException {
      try (Table table = conn.getTable(tableName)) {
        for (int i = 0; i < keys.length; i++) {
          if (i % 100 == 0) {
            context.progress();
          }
          long ackedBeforeRead = acked.get(i);
          Result fromGet = table.get(new Get(keys[i]));
          Result fromScan;
          try (ResultScanner scanner =
            table.getScanner(new Scan().withStartRow(keys[i]).withStopRow(keys[i], true))) {
            fromScan = scanner.next();
          }
          count(Counts.CHECKS);
          if (!check(i, fromGet, ackedBeforeRead)) {
            continue;
          }
          if (fromScan == null) {
            logError(Counts.CACHE_MISMATCH, i, "Get found the row but Scan did not");
            continue;
          }
          try {
            Result.compareResults(fromGet, fromScan);
          } catch (Exception e) {
            logError(Counts.CACHE_MISMATCH, i, "Get and Scan differ: " + e.getMessage());
          }
        }
      }
    }
  }

  static class RowCacheLoop extends Loop {
    private static final Logger LOG = LoggerFactory.getLogger(RowCacheLoop.class);

    /** The number of checks of the last update and check job. */
    long lastChecks;

    @Override
    public int run(String[] args) throws Exception {
      getConf().setBoolean(WalkerBase.WALKER_FULL_ROW_KEY, true);
      return super.run(args);
    }

    @Override
    protected void runGenerator(int numMappers, long numNodes, String outputDir, Integer width,
      Integer wrapMultiplier, Integer numWalkers) throws Exception {
      Path generatorOutput = new Path(new Path(outputDir), UUID.randomUUID().toString());
      Generator generator = new RowCacheGenerator();
      generator.setConf(getConf());
      int retCode =
        generator.run(numMappers, numNodes, generatorOutput, width, wrapMultiplier, numWalkers);
      if (retCode > 0) {
        throw new RuntimeException("Generator failed with return code: " + retCode);
      }
      if (numWalkers > 0 && !generator.verify()) {
        throw new RuntimeException("Generator.verify failed");
      }
      LOG.info("Generator finished with success. Total nodes=" + numNodes);
    }

    @Override
    protected void runVerify(String outputDir, int numReducers, long expectedNumNodes)
      throws Exception {
      super.runVerify(outputDir, numReducers, expectedNumNodes);
      runUpdateCheck();
      // The updates must not have lost or broken any node
      super.runVerify(outputDir, numReducers, expectedNumNodes);
    }

    void runUpdateCheck() throws Exception {
      Configuration conf = getConf();
      boolean checkHits = conf.getBoolean(CHECK_HITS_KEY, true);
      HitTracker hitTracker = new HitTracker(EnvironmentEdgeManager.currentTime());
      if (checkHits) {
        hitTracker.record(getRowCacheHitCounts(conf));
      }

      Job job = Job.getInstance(conf);
      job.setJobName("Row Cache Update and Check");
      job.setJarByClass(getClass());
      Scan scan = new Scan();
      scan.addColumn(FAMILY_NAME, COLUMN_PREV);
      scan.setCaching(10000);
      scan.setCacheBlocks(false);
      TableMapReduceUtil.initTableMapperJob(getTableName(conf).getName(), scan,
        UpdateCheckMapper.class, NullWritable.class, NullWritable.class, job, true);
      TableMapReduceUtil.addDependencyJarsForClasses(job.getConfiguration(),
        AbstractHBaseTool.class);
      job.setNumReduceTasks(0);
      job.setOutputFormatClass(NullOutputFormat.class);
      job.getConfiguration().setBoolean("mapreduce.map.speculative", false);
      TableMapReduceUtil.initCredentials(job);
      ScheduledExecutorService hitPoller = null;
      if (checkHits) {
        // A region server that the chaos monkey restarts counts from zero again, so read the hit
        // counts while the job runs to keep the hits it had before the restart
        hitPoller = Executors.newSingleThreadScheduledExecutor(r -> {
          Thread t = new Thread(r, "row-cache-hit-poller");
          t.setDaemon(true);
          return t;
        });
        hitPoller.scheduleWithFixedDelay(() -> {
          try {
            hitTracker.record(getRowCacheHitCounts(conf));
          } catch (IOException e) {
            LOG.warn("Could not read the row cache hit counts", e);
          }
        }, HIT_POLL_MS, HIT_POLL_MS, TimeUnit.MILLISECONDS);
      }
      boolean succeeded;
      try {
        succeeded = job.waitForCompletion(true);
      } finally {
        if (hitPoller != null) {
          hitPoller.shutdownNow();
          // A reading still in progress must not record after the final reading below
          if (!hitPoller.awaitTermination(1, TimeUnit.MINUTES)) {
            LOG.warn("The row cache hit poller did not stop");
          }
        }
      }
      if (!succeeded) {
        throw new RuntimeException("Row cache update and check job failed");
      }

      Counters counters = job.getCounters();
      if (counters == null) {
        throw new RuntimeException("No counters from the row cache update and check job");
      }
      long rows = counters.findCounter(Counts.ROWS).getValue();
      long updates = counters.findCounter(Counts.UPDATES).getValue();
      long checks = counters.findCounter(Counts.CHECKS).getValue();
      LOG.info("Row cache update and check: rows={}, updates={}, checks={}", rows, updates, checks);
      lastChecks = checks;
      long bulkLoads = counters.findCounter(Counts.BULK_LOADS).getValue();
      LOG.info("Row cache update and check: bulk loads={}", bulkLoads);
      if (
        rows == 0 || updates == 0 || checks == 0
          || (conf.getLong(BULK_LOAD_INTERVAL_MS_KEY, BULK_LOAD_INTERVAL_MS_DEFAULT) > 0
            && bulkLoads == 0)
      ) {
        throw new RuntimeException("Row cache update and check did nothing: rows=" + rows
          + ", updates=" + updates + ", checks=" + checks + ", bulk loads=" + bulkLoads);
      }
      boolean failed = false;
      for (Counts count : ERROR_COUNTS) {
        long value = counters.findCounter(count).getValue();
        if (value > 0) {
          LOG.error("Row cache update and check found {} {} rows", value, count);
          failed = true;
        }
      }
      if (failed) {
        throw new RuntimeException("Row cache update and check found errors");
      }
      if (checkHits) {
        hitTracker.record(getRowCacheHitCounts(conf));
        long hits = hitTracker.hits();
        double minRatio = conf.getFloat(MIN_HIT_RATIO_KEY, MIN_HIT_RATIO_DEFAULT);
        LOG.info("Row cache hits during update and check: {}, checks: {}", hits, checks);
        if (hits < checks * minRatio) {
          throw new RuntimeException("The row cache served " + hits + " of " + checks
            + " checks, below the minimum ratio " + minRatio);
        }
      }
      LOG.info("Row cache update and check finished with success");
    }
  }

  private static final Pattern HIT_COUNT =
    Pattern.compile("\"" + "rowCacheHitCount" + "\"\\s*:\\s*(\\d+)");
  private static final int HIT_READ_ATTEMPTS = 3;
  private static final long HIT_READ_RETRY_MS = 5000;
  private static final long HIT_POLL_MS = 30000;

  /**
   * Reads the row cache hit count of each live region server over JMX. A region server that the
   * chaos monkey is restarting can be listed as live but not report its info port or serve the
   * metric yet; it is left out, which can only lower the hit count. The reading fails only if no
   * region server reports an info port.
   */
  static Map<ServerName, Long> getRowCacheHitCounts(Configuration conf) throws IOException {
    Map<ServerName, Long> counts = new HashMap<>();
    try (Connection conn = ConnectionFactory.createConnection(conf);
      Admin admin = conn.getAdmin()) {
      Collection<ServerMetrics> servers = admin.getClusterMetrics().getLiveServerMetrics().values();
      if (!servers.isEmpty() && servers.stream().allMatch(sm -> sm.getInfoServerPort() <= 0)) {
        throw new IOException("No region server has an info server to read the row cache hit "
          + "count from; set " + CHECK_HITS_KEY + "=false to skip the check");
      }
      for (ServerMetrics sm : servers) {
        ServerName sn = sm.getServerName();
        if (sm.getInfoServerPort() <= 0) {
          LOG.warn("Leaving out {}, which reports no info server", sn);
          continue;
        }
        Long hits = readHitCount(sn, sm.getInfoServerPort());
        if (hits == null) {
          LOG.warn("Leaving out {}, whose row cache hit count could not be read", sn);
        } else {
          counts.put(sn, hits);
        }
      }
    }
    return counts;
  }

  private static Long readHitCount(ServerName sn, int infoPort) throws IOException {
    URL url = new URL("http://" + sn.getHostname() + ":" + infoPort
      + "/jmx?qry=Hadoop:service=HBase,name=RegionServer,sub=Server");
    for (int attempt = 1;; attempt++) {
      HttpURLConnection http = (HttpURLConnection) url.openConnection();
      try (InputStream in = http.getInputStream()) {
        Matcher m = HIT_COUNT.matcher(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        if (m.find()) {
          return Long.parseLong(m.group(1));
        }
        LOG.info("No row cache hit count in the JMX of {} yet (attempt {})", sn, attempt);
      } catch (IOException e) {
        LOG.info("Could not read the JMX of {} (attempt {})", sn, attempt, e);
      } finally {
        http.disconnect();
      }
      if (attempt >= HIT_READ_ATTEMPTS) {
        return null;
      }
      try {
        Thread.sleep(HIT_READ_RETRY_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException(e);
      }
    }
  }

  /**
   * Adds up the row cache hits of each region server since a point in time from repeated readings.
   * Region servers are told apart by server name, whose start code changes when a region server
   * restarts and its hit count starts from zero again. A region server keeps the hits of its last
   * reading after it goes away.
   */
  static final class HitTracker {
    private final long since;
    private final Map<ServerName, Long> base = new HashMap<>();
    private final Map<ServerName, Long> last = new HashMap<>();

    HitTracker(long since) {
      this.since = since;
    }

    synchronized void record(Map<ServerName, Long> reading) {
      for (Map.Entry<ServerName, Long> e : reading.entrySet()) {
        // A region server started after the point counts all its hits. One started before counts
        // from its first reading
        base.computeIfAbsent(e.getKey(), sn -> sn.getStartcode() >= since ? 0L : e.getValue());
        last.put(e.getKey(), e.getValue());
      }
    }

    synchronized long hits() {
      long hits = 0;
      for (Map.Entry<ServerName, Long> e : last.entrySet()) {
        hits += e.getValue() - base.get(e.getKey());
      }
      return hits;
    }
  }

  @Override
  public void setUpCluster() throws Exception {
    util = getTestingUtil(getConf());
    if (!util.isDistributedCluster()) {
      Configuration conf = util.getConfiguration();
      // The row cache takes its share of the heap from the block cache
      if (conf.getFloat(HConstants.ROW_CACHE_SIZE_KEY, 0) <= 0) {
        conf.setFloat(HConstants.ROW_CACHE_SIZE_KEY, 0.02f);
        conf.setFloat(HConstants.HFILE_BLOCK_CACHE_SIZE_KEY, 0.38f);
      }
    }
    super.setUpCluster();
  }

  @Override
  @Test
  public void testContinuousIngest() throws IOException, Exception {
    Configuration conf = new Configuration(getTestingUtil(getConf()).getConfiguration());
    conf.setLong(UPDATE_DURATION_MS_KEY, 60 * 1000L);
    conf.setInt(ROWS_PER_MAPPER_KEY, 2000);
    conf.setLong(BULK_LOAD_INTERVAL_MS_KEY, 10 * 1000L);
    // The region servers of the mini cluster have no info server, so count the hits here
    conf.setBoolean(CHECK_HITS_KEY, false);
    long hitsBefore = getMiniClusterRowCacheHitCount();
    RowCacheLoop loop = new RowCacheLoop();
    // Loop <num iterations> <num mappers> <num nodes per mapper> <output dir> <num reducers>
    // <width>
    int ret = ToolRunner.run(conf, loop,
      new String[] { "1", "1", "20000",
        util.getDataTestDirOnTestFS("IntegrationTestBigLinkedListWithRowCache").toString(), "1",
        "10000" });
    assertEquals(0, ret);
    long hits = getMiniClusterRowCacheHitCount() - hitsBefore;
    assertTrue(hits >= loop.lastChecks * MIN_HIT_RATIO_DEFAULT,
      "The row cache served " + hits + " of " + loop.lastChecks + " checks");
  }

  private long getMiniClusterRowCacheHitCount() {
    long total = 0;
    for (JVMClusterUtil.RegionServerThread t : util.getMiniHBaseCluster()
      .getLiveRegionServerThreads()) {
      HRegionServer rs = t.getRegionServer();
      total += rs.getMetrics().getRegionServerWrapper().getRowCacheHitCount();
    }
    return total;
  }

  @Override
  public int runTestFromCommandLine() throws Exception {
    if (toRun.equalsIgnoreCase("Loop")) {
      return ToolRunner.run(getConf(), new RowCacheLoop(), otherArgs);
    }
    return super.runTestFromCommandLine();
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = HBaseConfiguration.create();
    IntegrationTestingUtility.setUseDistributedCluster(conf);
    int ret = ToolRunner.run(conf, new IntegrationTestBigLinkedListWithRowCache(), args);
    System.exit(ret);
  }
}
