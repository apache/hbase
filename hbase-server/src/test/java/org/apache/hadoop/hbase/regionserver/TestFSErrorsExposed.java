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
package org.apache.hadoop.hbase.regionserver;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ref.SoftReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.FutureDataInputStreamBuilder;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PositionedReadable;
import org.apache.hadoop.fs.impl.FutureDataInputStreamBuilderImpl;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.SingleProcessHBaseCluster;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.fs.HFileSystem;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.io.hfile.HFileScanner;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test cases that ensure that file system level errors are bubbled up appropriately to clients,
 * rather than swallowed.
 */
@Tag(RegionServerTests.TAG)
@Tag(LargeTests.TAG)
public class TestFSErrorsExposed {

  private static final Logger LOG = LoggerFactory.getLogger(TestFSErrorsExposed.class);

  HBaseTestingUtil util = new HBaseTestingUtil();
  private String name;

  @BeforeEach
  public void setTestName(TestInfo testInfo) {
    this.name = testInfo.getTestMethod().get().getName();
  }

  /**
   * Injects errors into the pread calls of an on-disk file, and makes sure those bubble up to the
   * HFile scanner
   */
  @Test
  public void testHFileScannerThrowsErrors() throws IOException {
    Path hfilePath = new Path(
      new Path(util.getDataTestDir("internalScannerExposesErrors"), "regionname"), "familyname");
    HFileSystem hfs = (HFileSystem) util.getTestFileSystem();
    FaultyFileSystem faultyfs = new FaultyFileSystem(hfs.getBackingFs());
    FileSystem fs = new HFileSystem(faultyfs);
    CacheConfig cacheConf = new CacheConfig(util.getConfiguration());
    HFileContext meta = new HFileContextBuilder().withBlockSize(2 * 1024).build();
    StoreFileWriter writer = new StoreFileWriter.Builder(util.getConfiguration(), cacheConf, hfs)
      .withOutputDir(hfilePath).withFileContext(meta).build();
    TestHStoreFile.writeStoreFile(writer, Bytes.toBytes("cf"), Bytes.toBytes("qual"));

    StoreFileInfo storeFileInfo = StoreFileInfo.createStoreFileInfoForHFile(util.getConfiguration(),
      fs, writer.getPath(), true);
    HStoreFile sf = new HStoreFile(storeFileInfo, BloomType.NONE, cacheConf);
    sf.initReader();
    StoreFileReader reader = sf.getReader();
    try (HFileScanner scanner = reader.getScanner(false, true, false)) {
      FaultyInputStream inStream = faultyfs.inStreams.get(0).get();
      assertNotNull(inStream);

      scanner.seekTo();
      // Do at least one successful read
      assertTrue(scanner.next());

      faultyfs.startFaults();

      try {
        int scanned = 0;
        while (scanner.next()) {
          scanned++;
        }
        fail("Scanner didn't throw after faults injected");
      } catch (IOException ioe) {
        LOG.info("Got expected exception", ioe);
        assertTrue(ioe.getMessage().contains("Fault"));
      }
    }
    reader.close(true); // end of test so evictOnClose
  }

  /**
   * Injects errors into the pread calls of an on-disk file, and makes sure those bubble up to the
   * StoreFileScanner
   */
  @Test
  public void testStoreFileScannerThrowsErrors() throws IOException {
    Path hfilePath = new Path(
      new Path(util.getDataTestDir("internalScannerExposesErrors"), "regionname"), "familyname");
    HFileSystem hfs = (HFileSystem) util.getTestFileSystem();
    FaultyFileSystem faultyfs = new FaultyFileSystem(hfs.getBackingFs());
    HFileSystem fs = new HFileSystem(faultyfs);
    CacheConfig cacheConf = new CacheConfig(util.getConfiguration());
    HFileContext meta = new HFileContextBuilder().withBlockSize(2 * 1024).build();
    StoreFileWriter writer = new StoreFileWriter.Builder(util.getConfiguration(), cacheConf, hfs)
      .withOutputDir(hfilePath).withFileContext(meta).build();
    TestHStoreFile.writeStoreFile(writer, Bytes.toBytes("cf"), Bytes.toBytes("qual"));

    StoreFileInfo storeFileInfo = StoreFileInfo.createStoreFileInfoForHFile(util.getConfiguration(),
      fs, writer.getPath(), true);
    HStoreFile sf = new HStoreFile(storeFileInfo, BloomType.NONE, cacheConf);

    List<StoreFileScanner> scanners = StoreFileScanner.getScannersForStoreFiles(
      Collections.singletonList(sf), false, true, false, false,
      // 0 is passed as readpoint because this test operates on HStoreFile directly
      0);
    try {
      KeyValueScanner scanner = scanners.get(0);

      FaultyInputStream inStream = faultyfs.inStreams.get(0).get();
      assertNotNull(inStream);

      scanner.seek(KeyValue.LOWESTKEY);
      // Do at least one successful read
      assertNotNull(scanner.next());
      faultyfs.startFaults();

      try {
        int scanned = 0;
        while (scanner.next() != null) {
          scanned++;
        }
        fail("Scanner didn't throw after faults injected");
      } catch (IOException ioe) {
        LOG.info("Got expected exception", ioe);
        assertTrue(ioe.getMessage().contains("Could not iterate"));
      }
    } finally {
      for (StoreFileScanner scanner : scanners) {
        scanner.close();
      }
    }
  }

  /**
   * Cluster test which starts a region server with a region, then removes the data from HDFS
   * underneath it, and ensures that errors are bubbled to the client.
   */
  @Test
  public void testFullSystemBubblesFSErrors() throws Exception {
    // We won't have an error if the datanode is not there if we use short circuit
    // it's a known 'feature'.
    Assumptions.assumeTrue(!util.isReadShortCircuitOn());

    try {
      // Make it fail faster.
      util.getConfiguration().setInt(HConstants.HBASE_CLIENT_RETRIES_NUMBER, 1);
      util.getConfiguration().setInt(HConstants.HBASE_CLIENT_SCANNER_TIMEOUT_PERIOD, 90000);
      util.getConfiguration().setInt("hbase.lease.recovery.timeout", 10000);
      util.getConfiguration().setInt("hbase.lease.recovery.dfs.timeout", 1000);
      util.startMiniCluster(1);
      final TableName tableName = TableName.valueOf(name);
      byte[] fam = Bytes.toBytes("fam");

      Admin admin = util.getAdmin();
      TableDescriptor tableDescriptor =
        TableDescriptorBuilder.newBuilder(tableName).setColumnFamily(ColumnFamilyDescriptorBuilder
          .newBuilder(fam).setMaxVersions(1).setBlockCacheEnabled(false).build()).build();
      admin.createTable(tableDescriptor);

      // Make a new Configuration so it makes a new connection that has the
      // above configuration on it; else we use the old one w/ 10 as default.
      try (Table table = util.getConnection().getTable(tableName)) {
        // Load some data
        util.loadTable(table, fam, false);
        util.flush();
        HBaseTestingUtil.countRows(table);

        // Kill the DFS cluster
        util.getDFSCluster().shutdownDataNodes();

        try {
          HBaseTestingUtil.countRows(table);
          fail("Did not fail to count after removing data");
        } catch (Exception e) {
          LOG.info("Got expected error", e);
          assertTrue(e.getMessage().contains("Could not seek"));
        }
      }

      // Restart data nodes so that HBase can shut down cleanly.
      util.getDFSCluster().restartDataNodes();

    } finally {
      SingleProcessHBaseCluster cluster = util.getMiniHBaseCluster();
      if (cluster != null) cluster.killAll();
      util.shutdownMiniCluster();
    }
  }

  static class FaultyFileSystem extends FilterFileSystem {
    List<SoftReference<FaultyInputStream>> inStreams = new ArrayList<>();

    public FaultyFileSystem(FileSystem testFileSystem) {
      super(testFileSystem);
    }

    @Override
    public FSDataInputStream open(Path p, int bufferSize) throws IOException {
      return wrapOpenedStream(fs.open(p, bufferSize));
    }

    /**
     * Plain HFile reads may use {@link FileSystem#openFile(Path)} (e.g. via {@code withFileStatus})
     * instead of {@link #open(Path, int)}. Route those opens through the same faulty wrapper.
     */
    @Override
    public FutureDataInputStreamBuilder openFile(Path path)
      throws IOException, UnsupportedOperationException {
      FutureDataInputStreamBuilder delegate;
      try {
        delegate = fs.openFile(path);
      } catch (UnsupportedOperationException e) {
        delegate = null;
      }
      return new FaultyFutureDataInputStreamBuilder(path, delegate);
    }

    private FSDataInputStream wrapOpenedStream(FSDataInputStream orig) throws IOException {
      FaultyInputStream faulty = new FaultyInputStream(orig);
      inStreams.add(new SoftReference<>(faulty));
      return faulty;
    }

    private FSDataInputStream wrapOpenedStreamUnchecked(FSDataInputStream orig) {
      try {
        return wrapOpenedStream(orig);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private final class FaultyFutureDataInputStreamBuilder
      extends FutureDataInputStreamBuilderImpl {

      private final FutureDataInputStreamBuilder delegate;

      private FaultyFutureDataInputStreamBuilder(Path path, FutureDataInputStreamBuilder delegate) {
        super(FaultyFileSystem.this, path);
        this.delegate = delegate;
      }

      @Override
      public CompletableFuture<FSDataInputStream> build()
        throws IllegalArgumentException, UnsupportedOperationException, IOException {
        if (delegate != null) {
          return delegate.build().thenApply(FaultyFileSystem.this::wrapOpenedStreamUnchecked);
        }
        return CompletableFuture.completedFuture(open(getPath()));
      }

      @Override
      public FutureDataInputStreamBuilder opt(String key, String value) {
        if (delegate != null) {
          delegate.opt(key, value);
        }
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder opt(String key, String... values) {
        if (delegate != null) {
          delegate.opt(key, values);
        }
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder must(String key, String value) {
        if (delegate != null) {
          delegate.must(key, value);
        }
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder must(String key, String... values) {
        if (delegate != null) {
          delegate.must(key, values);
        }
        return this;
      }
    }

    /**
     * Starts to simulate faults on all streams opened so far
     */
    public void startFaults() {
      for (SoftReference<FaultyInputStream> is : inStreams) {
        is.get().startFaults();
      }
    }
  }

  static class FaultyInputStream extends FSDataInputStream {
    boolean faultsStarted = false;

    public FaultyInputStream(InputStream in) throws IOException {
      super(in);
    }

    public void startFaults() {
      faultsStarted = true;
    }

    @Override
    public int read(long position, byte[] buffer, int offset, int length) throws IOException {
      injectFault();
      return ((PositionedReadable) in).read(position, buffer, offset, length);
    }

    private void injectFault() throws IOException {
      if (faultsStarted) {
        throw new IOException("Fault injected");
      }
    }
  }
}
