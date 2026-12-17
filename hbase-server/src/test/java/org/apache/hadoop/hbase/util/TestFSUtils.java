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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.FutureDataInputStreamBuilder;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.impl.FutureDataInputStreamBuilderImpl;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HDFSBlocksDistribution;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.fs.HFileSystem;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.DFSHedgedReadMetrics;
import org.apache.hadoop.hdfs.DFSTestUtil;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.client.HdfsDataInputStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test {@link FSUtils}.
 */
@Tag(MiscTests.TAG)
@Tag(MediumTests.TAG)
public class TestFSUtils {

  private static final Logger LOG = LoggerFactory.getLogger(TestFSUtils.class);

  private HBaseTestingUtil htu;
  private FileSystem fs;
  private Configuration conf;

  @BeforeEach
  public void setUp() throws IOException {
    htu = new HBaseTestingUtil();
    fs = htu.getTestFileSystem();
    conf = htu.getConfiguration();
  }

  @Test
  public void testIsHDFS() throws Exception {
    assertFalse(CommonFSUtils.isHDFS(conf));
    MiniDFSCluster cluster = null;
    try {
      cluster = htu.startMiniDFSCluster(1);
      assertTrue(CommonFSUtils.isHDFS(conf));
      assertTrue(FSUtils.supportSafeMode(cluster.getFileSystem()));
      FSUtils.checkDfsSafeMode(conf);
    } finally {
      if (cluster != null) {
        cluster.shutdown();
      }
    }
  }

  @Test
  public void testLocalFileSystemSafeMode() throws Exception {
    conf.setClass("fs.file.impl", LocalFileSystem.class, FileSystem.class);
    assertFalse(CommonFSUtils.isHDFS(conf));
    assertFalse(FSUtils.supportSafeMode(FileSystem.get(conf)));
    FSUtils.checkDfsSafeMode(conf);
  }

  private void WriteDataToHDFS(FileSystem fs, Path file, int dataSize) throws Exception {
    FSDataOutputStream out = fs.create(file);
    byte[] data = new byte[dataSize];
    out.write(data, 0, dataSize);
    out.close();
  }

  @Test
  public void testComputeHDFSBlocksDistributionByInputStream() throws Exception {
    testComputeHDFSBlocksDistribution((fs, testFile) -> {
      try (FSDataInputStream open = fs.open(testFile)) {
        assertTrue(open instanceof HdfsDataInputStream);
        return FSUtils.computeHDFSBlocksDistribution((HdfsDataInputStream) open);
      }
    });
  }

  @Test
  public void testComputeHDFSBlockDistribution() throws Exception {
    testComputeHDFSBlocksDistribution((fs, testFile) -> {
      FileStatus status = fs.getFileStatus(testFile);
      return FSUtils.computeHDFSBlocksDistribution(fs, status, 0, status.getLen());
    });
  }

  @FunctionalInterface
  interface HDFSBlockDistributionFunction {
    HDFSBlocksDistribution getForPath(FileSystem fs, Path path) throws IOException;
  }

  private void testComputeHDFSBlocksDistribution(
    HDFSBlockDistributionFunction fileToBlockDistribution) throws Exception {
    final int DEFAULT_BLOCK_SIZE = 1024;
    conf.setLong("dfs.blocksize", DEFAULT_BLOCK_SIZE);
    MiniDFSCluster cluster = null;
    Path testFile = null;

    try {
      // set up a cluster with 3 nodes
      String hosts[] = new String[] { "host1", "host2", "host3" };
      cluster = htu.startMiniDFSCluster(hosts);
      cluster.waitActive();
      FileSystem fs = cluster.getFileSystem();

      // create a file with two blocks
      testFile = new Path("/test1.txt");
      WriteDataToHDFS(fs, testFile, 2 * DEFAULT_BLOCK_SIZE);

      // given the default replication factor is 3, the same as the number of
      // datanodes; the locality index for each host should be 100%,
      // or getWeight for each host should be the same as getUniqueBlocksWeights
      final long maxTime = EnvironmentEdgeManager.currentTime() + 2000;
      boolean ok;
      do {
        ok = true;

        HDFSBlocksDistribution blocksDistribution =
          fileToBlockDistribution.getForPath(fs, testFile);

        long uniqueBlocksTotalWeight = blocksDistribution.getUniqueBlocksTotalWeight();
        for (String host : hosts) {
          long weight = blocksDistribution.getWeight(host);
          ok = (ok && uniqueBlocksTotalWeight == weight);
        }
      } while (!ok && EnvironmentEdgeManager.currentTime() < maxTime);
      assertTrue(ok);
    } finally {
      htu.shutdownMiniDFSCluster();
    }

    try {
      // set up a cluster with 4 nodes
      String hosts[] = new String[] { "host1", "host2", "host3", "host4" };
      cluster = htu.startMiniDFSCluster(hosts);
      cluster.waitActive();
      FileSystem fs = cluster.getFileSystem();

      // create a file with three blocks
      testFile = new Path("/test2.txt");
      WriteDataToHDFS(fs, testFile, 3 * DEFAULT_BLOCK_SIZE);

      // given the default replication factor is 3, we will have total of 9
      // replica of blocks; thus the host with the highest weight should have
      // weight == 3 * DEFAULT_BLOCK_SIZE
      final long maxTime = EnvironmentEdgeManager.currentTime() + 2000;
      long weight;
      long uniqueBlocksTotalWeight;
      do {
        HDFSBlocksDistribution blocksDistribution =
          fileToBlockDistribution.getForPath(fs, testFile);
        uniqueBlocksTotalWeight = blocksDistribution.getUniqueBlocksTotalWeight();

        String tophost = blocksDistribution.getTopHosts().get(0);
        weight = blocksDistribution.getWeight(tophost);

        // NameNode is informed asynchronously, so we may have a delay. See HBASE-6175
      } while (uniqueBlocksTotalWeight != weight && EnvironmentEdgeManager.currentTime() < maxTime);
      assertTrue(uniqueBlocksTotalWeight == weight);

    } finally {
      htu.shutdownMiniDFSCluster();
    }

    try {
      // set up a cluster with 4 nodes
      String hosts[] = new String[] { "host1", "host2", "host3", "host4" };
      cluster = htu.startMiniDFSCluster(hosts);
      cluster.waitActive();
      FileSystem fs = cluster.getFileSystem();

      // create a file with one block
      testFile = new Path("/test3.txt");
      WriteDataToHDFS(fs, testFile, DEFAULT_BLOCK_SIZE);

      // given the default replication factor is 3, we will have total of 3
      // replica of blocks; thus there is one host without weight
      final long maxTime = EnvironmentEdgeManager.currentTime() + 2000;
      HDFSBlocksDistribution blocksDistribution;
      do {
        blocksDistribution = fileToBlockDistribution.getForPath(fs, testFile);
        // NameNode is informed asynchronously, so we may have a delay. See HBASE-6175
      } while (
        blocksDistribution.getTopHosts().size() != 3
          && EnvironmentEdgeManager.currentTime() < maxTime
      );
      assertEquals(3, blocksDistribution.getTopHosts().size(),
        "Wrong number of hosts distributing blocks.");
    } finally {
      htu.shutdownMiniDFSCluster();
    }
  }

  private void writeVersionFile(Path versionFile, String version) throws IOException {
    if (CommonFSUtils.isExists(fs, versionFile)) {
      assertTrue(CommonFSUtils.delete(fs, versionFile, true));
    }
    try (FSDataOutputStream s = fs.create(versionFile)) {
      s.writeUTF(version);
    }
    assertTrue(fs.exists(versionFile));
  }

  @Test
  public void testVersion() throws DeserializationException, IOException {
    final Path rootdir = htu.getDataTestDir();
    final FileSystem fs = rootdir.getFileSystem(conf);
    assertNull(FSUtils.getVersion(fs, rootdir));
    // No meta dir so no complaint from checkVersion.
    // Presumes it a new install. Will create version file.
    FSUtils.checkVersion(fs, rootdir, true);
    // Now remove the version file and create a metadir so checkVersion fails.
    Path versionFile = new Path(rootdir, HConstants.VERSION_FILE_NAME);
    assertTrue(CommonFSUtils.isExists(fs, versionFile));
    assertTrue(CommonFSUtils.delete(fs, versionFile, true));
    Path metaRegionDir =
      FSUtils.getRegionDirFromRootDir(rootdir, RegionInfoBuilder.FIRST_META_REGIONINFO);
    FsPermission defaultPerms =
      CommonFSUtils.getFilePermissions(fs, this.conf, HConstants.DATA_FILE_UMASK_KEY);
    CommonFSUtils.create(fs, metaRegionDir, defaultPerms, false);
    boolean thrown = false;
    try {
      FSUtils.checkVersion(fs, rootdir, true);
    } catch (FileSystemVersionException e) {
      thrown = true;
    }
    assertTrue(thrown, "Expected FileSystemVersionException");
    // Write out a good version file. See if we can read it in and convert.
    String version = HConstants.FILE_SYSTEM_VERSION;
    writeVersionFile(versionFile, version);
    FileStatus[] status = fs.listStatus(versionFile);
    assertNotNull(status);
    assertTrue(status.length > 0);
    String newVersion = FSUtils.getVersion(fs, rootdir);
    assertEquals(version.length(), newVersion.length());
    assertEquals(version, newVersion);
    // File will have been converted. Exercise the pb format
    assertEquals(version, FSUtils.getVersion(fs, rootdir));
    FSUtils.checkVersion(fs, rootdir, true);
    // Write an old version file.
    String oldVersion = "1";
    writeVersionFile(versionFile, oldVersion);
    newVersion = FSUtils.getVersion(fs, rootdir);
    assertNotEquals(version, newVersion);
    thrown = false;
    try {
      FSUtils.checkVersion(fs, rootdir, true);
    } catch (FileSystemVersionException e) {
      thrown = true;
    }
    assertTrue(thrown, "Expected FileSystemVersionException");
  }

  @Test
  public void testPermMask() throws Exception {
    final Path rootdir = htu.getDataTestDir();
    final FileSystem fs = rootdir.getFileSystem(conf);
    // default fs permission
    FsPermission defaultFsPerm =
      CommonFSUtils.getFilePermissions(fs, conf, HConstants.DATA_FILE_UMASK_KEY);
    // 'hbase.data.umask.enable' is false. We will get default fs permission.
    assertEquals(FsPermission.getFileDefault(), defaultFsPerm);

    conf.setBoolean(HConstants.ENABLE_DATA_FILE_UMASK, true);
    // first check that we don't crash if we don't have perms set
    FsPermission defaultStartPerm =
      CommonFSUtils.getFilePermissions(fs, conf, HConstants.DATA_FILE_UMASK_KEY);
    // default 'hbase.data.umask'is 000, and this umask will be used when
    // 'hbase.data.umask.enable' is true.
    // Therefore we will not get the real fs default in this case.
    // Instead we will get the starting point FULL_RWX_PERMISSIONS
    assertEquals(new FsPermission(CommonFSUtils.FULL_RWX_PERMISSIONS), defaultStartPerm);

    conf.setStrings(HConstants.DATA_FILE_UMASK_KEY, "077");
    // now check that we get the right perms
    FsPermission filePerm =
      CommonFSUtils.getFilePermissions(fs, conf, HConstants.DATA_FILE_UMASK_KEY);
    assertEquals(new FsPermission("700"), filePerm);

    // then that the correct file is created
    Path p = new Path("target" + File.separator + HBaseTestingUtil.getRandomUUID().toString());
    try {
      FSDataOutputStream out = FSUtils.create(conf, fs, p, filePerm, null);
      out.close();
      FileStatus stat = fs.getFileStatus(p);
      assertEquals(new FsPermission("700"), stat.getPermission());
      // and then cleanup
    } finally {
      fs.delete(p, true);
    }
  }

  @Test
  public void testDeleteAndExists() throws Exception {
    final Path rootdir = htu.getDataTestDir();
    final FileSystem fs = rootdir.getFileSystem(conf);
    conf.setBoolean(HConstants.ENABLE_DATA_FILE_UMASK, true);
    FsPermission perms = CommonFSUtils.getFilePermissions(fs, conf, HConstants.DATA_FILE_UMASK_KEY);
    // then that the correct file is created
    String file = HBaseTestingUtil.getRandomUUID().toString();
    Path p = new Path(htu.getDataTestDir(), "temptarget" + File.separator + file);
    Path p1 = new Path(htu.getDataTestDir(), "temppath" + File.separator + file);
    try {
      FSDataOutputStream out = FSUtils.create(conf, fs, p, perms, null);
      out.close();
      assertTrue(CommonFSUtils.isExists(fs, p), "The created file should be present");
      // delete the file with recursion as false. Only the file will be deleted.
      CommonFSUtils.delete(fs, p, false);
      // Create another file
      FSDataOutputStream out1 = FSUtils.create(conf, fs, p1, perms, null);
      out1.close();
      // delete the file with recursion as false. Still the file only will be deleted
      CommonFSUtils.delete(fs, p1, true);
      assertFalse(CommonFSUtils.isExists(fs, p1), "The created file should be present");
      // and then cleanup
    } finally {
      CommonFSUtils.delete(fs, p, true);
      CommonFSUtils.delete(fs, p1, true);
    }
  }

  @Test
  public void testFilteredStatusDoesNotThrowOnNotFound() throws Exception {
    MiniDFSCluster cluster = htu.startMiniDFSCluster(1);
    try {
      assertNull(FSUtils.listStatusWithStatusFilter(cluster.getFileSystem(),
        new Path("definitely/doesn't/exist"), null));
    } finally {
      cluster.shutdown();
    }

  }

  @Test
  public void testRenameAndSetModifyTime() throws Exception {
    MiniDFSCluster cluster = htu.startMiniDFSCluster(1);
    assertTrue(CommonFSUtils.isHDFS(conf));

    FileSystem fs = FileSystem.get(conf);
    Path testDir = htu.getDataTestDirOnTestFS("testArchiveFile");

    String file = HBaseTestingUtil.getRandomUUID().toString();
    Path p = new Path(testDir, file);

    FSDataOutputStream out = fs.create(p);
    out.close();
    assertTrue(CommonFSUtils.isExists(fs, p), "The created file should be present");

    long expect = EnvironmentEdgeManager.currentTime() + 1000;
    assertNotEquals(expect, fs.getFileStatus(p).getModificationTime());

    ManualEnvironmentEdge mockEnv = new ManualEnvironmentEdge();
    mockEnv.setValue(expect);
    EnvironmentEdgeManager.injectEdge(mockEnv);
    try {
      String dstFile = HBaseTestingUtil.getRandomUUID().toString();
      Path dst = new Path(testDir, dstFile);

      assertTrue(CommonFSUtils.renameAndSetModifyTime(fs, p, dst));
      assertFalse(CommonFSUtils.isExists(fs, p), "The moved file should not be present");
      assertTrue(CommonFSUtils.isExists(fs, dst), "The dst file should be present");

      assertEquals(expect, fs.getFileStatus(dst).getModificationTime());
      cluster.shutdown();
    } finally {
      EnvironmentEdgeManager.reset();
    }
  }

  @Test
  public void testSetStoragePolicyDefault() throws Exception {
    verifyNoHDFSApiInvocationForDefaultPolicy();
    verifyFileInDirWithStoragePolicy(HConstants.DEFAULT_WAL_STORAGE_POLICY);
  }

  /**
   * Note: currently the default policy is set to defer to HDFS and this case is to verify the
   * logic, will need to remove the check if the default policy is changed
   */
  private void verifyNoHDFSApiInvocationForDefaultPolicy() throws URISyntaxException, IOException {
    FileSystem testFs = new AlwaysFailSetStoragePolicyFileSystem();
    testFs.initialize(new URI("hdfs://localhost/"), conf);
    // There should be no exception thrown when setting to default storage policy, which indicates
    // the HDFS API hasn't been called
    try {
      CommonFSUtils.setStoragePolicy(testFs, new Path("non-exist"),
        HConstants.DEFAULT_WAL_STORAGE_POLICY, true);
    } catch (IOException e) {
      fail("Should have bypassed the FS API when setting default storage policy");
    }
    // There should be exception thrown when given non-default storage policy, which indicates the
    // HDFS API has been called
    try {
      CommonFSUtils.setStoragePolicy(testFs, new Path("non-exist"), "HOT", true);
      fail("Should have invoked the FS API but haven't");
    } catch (IOException e) {
      // expected given an invalid path
    }
  }

  class AlwaysFailSetStoragePolicyFileSystem extends DistributedFileSystem {
    @Override
    public void setStoragePolicy(final Path src, final String policyName) throws IOException {
      throw new IOException("The setStoragePolicy method is invoked");
    }
  }

  /* might log a warning, but still work. (always warning on Hadoop < 2.6.0) */
  @Test
  public void testSetStoragePolicyValidButMaybeNotPresent() throws Exception {
    verifyFileInDirWithStoragePolicy("ALL_SSD");
  }

  final String INVALID_STORAGE_POLICY = "1772";

  /* should log a warning, but still work. (different warning on Hadoop < 2.6.0) */
  @Test
  public void testSetStoragePolicyInvalid() throws Exception {
    verifyFileInDirWithStoragePolicy(INVALID_STORAGE_POLICY);
  }

  // Here instead of TestCommonFSUtils because we need a minicluster
  private void verifyFileInDirWithStoragePolicy(final String policy) throws Exception {
    conf.set(HConstants.WAL_STORAGE_POLICY, policy);

    MiniDFSCluster cluster = htu.startMiniDFSCluster(1);
    try {
      assertTrue(CommonFSUtils.isHDFS(conf));

      FileSystem fs = FileSystem.get(conf);
      Path testDir = htu.getDataTestDirOnTestFS("testArchiveFile");
      fs.mkdirs(testDir);

      String storagePolicy =
        conf.get(HConstants.WAL_STORAGE_POLICY, HConstants.DEFAULT_WAL_STORAGE_POLICY);
      CommonFSUtils.setStoragePolicy(fs, testDir, storagePolicy);

      String file = HBaseTestingUtil.getRandomUUID().toString();
      Path p = new Path(testDir, file);
      WriteDataToHDFS(fs, p, 4096);
      HFileSystem hfs = new HFileSystem(fs);
      String policySet = hfs.getStoragePolicyName(p);
      LOG.debug("The storage policy of path " + p + " is " + policySet);
      if (
        policy.equals(HConstants.DEFER_TO_HDFS_STORAGE_POLICY)
          || policy.equals(INVALID_STORAGE_POLICY)
      ) {
        String hdfsDefaultPolicy = hfs.getStoragePolicyName(hfs.getHomeDirectory());
        LOG.debug("The default hdfs storage policy (indicated by home path: "
          + hfs.getHomeDirectory() + ") is " + hdfsDefaultPolicy);
        assertEquals(hdfsDefaultPolicy, policySet);
      } else {
        assertEquals(policy, policySet);
      }
      // will assert existence before deleting.
      cleanupFile(fs, testDir);
    } finally {
      cluster.shutdown();
    }
  }

  /**
   * Ugly test that ensures we can get at the hedged read counters in dfsclient. Does a bit of
   * preading with hedged reads enabled using code taken from hdfs TestPread.
   */
  @Test
  public void testDFSHedgedReadMetrics() throws Exception {
    // Enable hedged reads and set it so the threshold is really low.
    // Most of this test is taken from HDFS, from TestPread.
    conf.setInt(DFSConfigKeys.DFS_DFSCLIENT_HEDGED_READ_THREADPOOL_SIZE, 5);
    conf.setLong(DFSConfigKeys.DFS_DFSCLIENT_HEDGED_READ_THRESHOLD_MILLIS, 0);
    conf.setLong(DFSConfigKeys.DFS_BLOCK_SIZE_KEY, 4096);
    conf.setLong(DFSConfigKeys.DFS_CLIENT_READ_PREFETCH_SIZE_KEY, 4096);
    // Set short retry timeouts so this test runs faster
    conf.setInt(DFSConfigKeys.DFS_CLIENT_RETRY_WINDOW_BASE, 0);
    conf.setBoolean("dfs.datanode.transferTo.allowed", false);
    // disable metrics logger since it depend on commons-logging internal classes and we do not want
    // commons-logging on our classpath
    conf.setInt(DFSConfigKeys.DFS_NAMENODE_METRICS_LOGGER_PERIOD_SECONDS_KEY, 0);
    conf.setInt(DFSConfigKeys.DFS_DATANODE_METRICS_LOGGER_PERIOD_SECONDS_KEY, 0);
    MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf).numDataNodes(3).build();
    // Get the metrics. Should be empty.
    DFSHedgedReadMetrics metrics = FSUtils.getDFSHedgedReadMetrics(conf);
    assertEquals(0, metrics.getHedgedReadOps());
    FileSystem fileSys = cluster.getFileSystem();
    try {
      Path p = new Path("preadtest.dat");
      // We need > 1 blocks to test out the hedged reads.
      DFSTestUtil.createFile(fileSys, p, 12 * blockSize, 12 * blockSize, blockSize, (short) 3,
        seed);
      pReadFile(fileSys, p);
      cleanupFile(fileSys, p);
      assertTrue(metrics.getHedgedReadOps() > 0);
    } finally {
      fileSys.close();
      cluster.shutdown();
    }
  }

  @Test
  public void testCopyFilesParallel() throws Exception {
    MiniDFSCluster cluster = htu.startMiniDFSCluster(1);
    cluster.waitActive();
    FileSystem fs = cluster.getFileSystem();
    Path src = new Path("/src");
    fs.mkdirs(src);
    for (int i = 0; i < 50; i++) {
      WriteDataToHDFS(fs, new Path(src, String.valueOf(i)), 1024);
    }
    Path sub = new Path(src, "sub");
    fs.mkdirs(sub);
    for (int i = 0; i < 50; i++) {
      WriteDataToHDFS(fs, new Path(sub, String.valueOf(i)), 1024);
    }
    Path dst = new Path("/dst");
    List<Path> allFiles = FSUtils.copyFilesParallel(fs, src, fs, dst, conf, 4);

    assertEquals(102, allFiles.size());
    FileStatus[] list = fs.listStatus(dst);
    assertEquals(51, list.length);
    FileStatus[] sublist = fs.listStatus(new Path(dst, "sub"));
    assertEquals(50, sublist.length);
  }

  // Below is taken from TestPread over in HDFS.
  static final int blockSize = 4096;
  static final long seed = 0xDEADBEEFL;
  private Random rand = new Random(); // This test depends on Random#setSeed

  private void pReadFile(FileSystem fileSys, Path name) throws IOException {
    FSDataInputStream stm = fileSys.open(name);
    byte[] expected = new byte[12 * blockSize];
    rand.setSeed(seed);
    rand.nextBytes(expected);
    // do a sanity check. Read first 4K bytes
    byte[] actual = new byte[4096];
    stm.readFully(actual);
    checkAndEraseData(actual, 0, expected, "Read Sanity Test");
    // now do a pread for the first 8K bytes
    actual = new byte[8192];
    doPread(stm, 0L, actual, 0, 8192);
    checkAndEraseData(actual, 0, expected, "Pread Test 1");
    // Now check to see if the normal read returns 4K-8K byte range
    actual = new byte[4096];
    stm.readFully(actual);
    checkAndEraseData(actual, 4096, expected, "Pread Test 2");
    // Now see if we can cross a single block boundary successfully
    // read 4K bytes from blockSize - 2K offset
    stm.readFully(blockSize - 2048, actual, 0, 4096);
    checkAndEraseData(actual, (blockSize - 2048), expected, "Pread Test 3");
    // now see if we can cross two block boundaries successfully
    // read blockSize + 4K bytes from blockSize - 2K offset
    actual = new byte[blockSize + 4096];
    stm.readFully(blockSize - 2048, actual);
    checkAndEraseData(actual, (blockSize - 2048), expected, "Pread Test 4");
    // now see if we can cross two block boundaries that are not cached
    // read blockSize + 4K bytes from 10*blockSize - 2K offset
    actual = new byte[blockSize + 4096];
    stm.readFully(10 * blockSize - 2048, actual);
    checkAndEraseData(actual, (10 * blockSize - 2048), expected, "Pread Test 5");
    // now check that even after all these preads, we can still read
    // bytes 8K-12K
    actual = new byte[4096];
    stm.readFully(actual);
    checkAndEraseData(actual, 8192, expected, "Pread Test 6");
    // done
    stm.close();
    // check block location caching
    stm = fileSys.open(name);
    stm.readFully(1, actual, 0, 4096);
    stm.readFully(4 * blockSize, actual, 0, 4096);
    stm.readFully(7 * blockSize, actual, 0, 4096);
    actual = new byte[3 * 4096];
    stm.readFully(0 * blockSize, actual, 0, 3 * 4096);
    checkAndEraseData(actual, 0, expected, "Pread Test 7");
    actual = new byte[8 * 4096];
    stm.readFully(3 * blockSize, actual, 0, 8 * 4096);
    checkAndEraseData(actual, 3 * blockSize, expected, "Pread Test 8");
    // read the tail
    stm.readFully(11 * blockSize + blockSize / 2, actual, 0, blockSize / 2);
    IOException res = null;
    try { // read beyond the end of the file
      stm.readFully(11 * blockSize + blockSize / 2, actual, 0, blockSize);
    } catch (IOException e) {
      // should throw an exception
      res = e;
    }
    assertTrue(res != null, "Error reading beyond file boundary.");

    stm.close();
  }

  private void checkAndEraseData(byte[] actual, int from, byte[] expected, String message) {
    for (int idx = 0; idx < actual.length; idx++) {
      assertEquals(expected[from + idx], actual[idx], message + " byte " + (from + idx)
        + " differs. expected " + expected[from + idx] + " actual " + actual[idx]);
      actual[idx] = 0;
    }
  }

  private void doPread(FSDataInputStream stm, long position, byte[] buffer, int offset, int length)
    throws IOException {
    int nread = 0;
    // long totalRead = 0;
    // DFSInputStream dfstm = null;

    /*
     * Disable. This counts do not add up. Some issue in original hdfs tests? if
     * (stm.getWrappedStream() instanceof DFSInputStream) { dfstm = (DFSInputStream)
     * (stm.getWrappedStream()); totalRead = dfstm.getReadStatistics().getTotalBytesRead(); }
     */

    while (nread < length) {
      int nbytes = stm.read(position + nread, buffer, offset + nread, length - nread);
      assertTrue(nbytes > 0, "Error in pread");
      nread += nbytes;
    }

    /*
     * Disable. This counts do not add up. Some issue in original hdfs tests? if (dfstm != null) {
     * if (isHedgedRead) { assertTrue("Expected read statistic to be incremented", length <=
     * dfstm.getReadStatistics().getTotalBytesRead() - totalRead); } else {
     * assertEquals("Expected read statistic to be incremented", length, dfstm
     * .getReadStatistics().getTotalBytesRead() - totalRead); } }
     */
  }

  private void cleanupFile(FileSystem fileSys, Path name) throws IOException {
    assertTrue(fileSys.exists(name));
    assertTrue(fileSys.delete(name, true));
    assertTrue(!fileSys.exists(name));
  }

  static {
    try {
      Class.forName("org.apache.hadoop.fs.StreamCapabilities");
      LOG.debug("Test thought StreamCapabilities class was present.");
    } catch (ClassNotFoundException exception) {
      LOG.debug("Test didn't think StreamCapabilities class was present.");
    }
  }

  // Here instead of TestCommonFSUtils because we need a minicluster
  @Test
  public void checkStreamCapabilitiesOnHdfsDataOutputStream() throws Exception {
    MiniDFSCluster cluster = htu.startMiniDFSCluster(1);
    try (FileSystem filesystem = cluster.getFileSystem()) {
      FSDataOutputStream stream = filesystem.create(new Path("/tmp/foobar"));
      assertTrue(stream.hasCapability(StreamCapabilities.HSYNC));
      assertTrue(stream.hasCapability(StreamCapabilities.HFLUSH));
      assertFalse(stream.hasCapability("a capability that hopefully HDFS doesn't add."));
    } finally {
      cluster.shutdown();
    }
  }

  private void testIsSameHdfs(int nnport) throws IOException {
    Configuration conf = HBaseConfiguration.create();
    Path srcPath = new Path("hdfs://localhost:" + nnport + "/");
    Path desPath = new Path("hdfs://127.0.0.1/");
    FileSystem srcFs = srcPath.getFileSystem(conf);
    FileSystem desFs = desPath.getFileSystem(conf);

    assertTrue(FSUtils.isSameHdfs(conf, srcFs, desFs));

    desPath = new Path("hdfs://127.0.0.1:8070/");
    desFs = desPath.getFileSystem(conf);
    assertTrue(!FSUtils.isSameHdfs(conf, srcFs, desFs));

    desPath = new Path("hdfs://127.0.1.1:" + nnport + "/");
    desFs = desPath.getFileSystem(conf);
    assertTrue(!FSUtils.isSameHdfs(conf, srcFs, desFs));

    conf.set("fs.defaultFS", "hdfs://haosong-hadoop");
    conf.set("dfs.nameservices", "haosong-hadoop");
    conf.set("dfs.ha.namenodes.haosong-hadoop", "nn1,nn2");
    conf.set("dfs.client.failover.proxy.provider.haosong-hadoop",
      "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");

    conf.set("dfs.namenode.rpc-address.haosong-hadoop.nn1", "127.0.0.1:" + nnport);
    conf.set("dfs.namenode.rpc-address.haosong-hadoop.nn2", "127.10.2.1:8000");
    desPath = new Path("/");
    desFs = desPath.getFileSystem(conf);
    assertTrue(FSUtils.isSameHdfs(conf, srcFs, desFs));

    conf.set("dfs.namenode.rpc-address.haosong-hadoop.nn1", "127.10.2.1:" + nnport);
    conf.set("dfs.namenode.rpc-address.haosong-hadoop.nn2", "127.0.0.1:8000");
    desPath = new Path("/");
    desFs = desPath.getFileSystem(conf);
    assertTrue(!FSUtils.isSameHdfs(conf, srcFs, desFs));
  }

  @Test
  public void testIsSameHdfs() throws IOException {
    String hadoopVersion = org.apache.hadoop.util.VersionInfo.getVersion();
    LOG.info("hadoop version is: " + hadoopVersion);
    boolean isHadoop3_0_0 = hadoopVersion.startsWith("3.0.0");
    if (isHadoop3_0_0) {
      // Hadoop 3.0.0 alpha1+ ~ 3.0.0 GA changed default nn port to 9820.
      // See HDFS-9427
      testIsSameHdfs(9820);
    } else {
      // pre hadoop 3.0.0 defaults to port 8020
      // Hadoop 3.0.1 changed it back to port 8020. See HDFS-12990
      testIsSameHdfs(8020);
    }
  }

  @Test
  public void testOpenForReadUsesOpenFileWithSuppliedStatus() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadStatus").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }
    FileStatus status = rawFs.getFileStatus(testPath);

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", OpenForReadTrackingFileSystem.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    OpenForReadTrackingFileSystem trackingFs = (OpenForReadTrackingFileSystem) hfs.getBackingFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs, testPath, status)) {
      assertEquals(1, trackingFs.openFileBuildCount.get());
      assertEquals(0, trackingFs.legacyOpenCount.get());
      assertSame(status, trackingFs.suppliedFileStatus);
      assertNotNull(in);
    }
  }

  @Test
  public void testOpenForReadFallsBackWhenOpenFileUnsupported() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadFallback").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }
    FileStatus status = rawFs.getFileStatus(testPath);

    OpenForReadTrackingFileSystem trackingFs = new OpenForReadTrackingFileSystem(rawFs);
    trackingFs.openFileThrowsUnsupported = true;
    try (FSDataInputStream in = FSUtils.openForRead(trackingFs, testPath, status)) {
      assertEquals(0, trackingFs.openFileBuildCount.get());
      assertEquals(1, trackingFs.legacyOpenCount.get());
      assertNotNull(in);
    }
  }

  @Test
  public void testOpenForReadPreservesLegacyOpenOverride() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadLegacyWrapper").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }
    FileStatus status = rawFs.getFileStatus(testPath);

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", LegacyOpenOnlyFileSystem.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    LegacyOpenOnlyFileSystem legacyWrapper = (LegacyOpenOnlyFileSystem) hfs.getBackingFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs, testPath, status)) {
      assertEquals(1, legacyWrapper.legacyOpenCount.get());
      assertNotNull(in);
    }

    LegacyOpenOnlyFileSystem noChecksumWrapper = (LegacyOpenOnlyFileSystem) hfs.getNoChecksumFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs.getNoChecksumFs(), testPath, status)) {
      assertEquals(1, noChecksumWrapper.legacyOpenCount.get());
      assertNotNull(in);
    }
  }

  @Test
  public void testOpenForReadUsesFastOpenForWrapperWithoutReadOverride() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadNoOpWrapper").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", NoOpFileSystemWrapper.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    NoOpFileSystemWrapper wrapper = (NoOpFileSystemWrapper) hfs.getBackingFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs, testPath, rawFs.getFileStatus(testPath))) {
      assertNotNull(in);
    }
    assertEquals(1, wrapper.delegate.openFileBuildCount.get());
    assertEquals(0, wrapper.delegate.legacyOpenCount.get());
  }

  @Test
  public void testOpenForReadPreservesNestedLegacyOpenOverride() throws IOException {
    Path testPath =
      new Path(htu.getDataTestDir("openForReadNestedLegacyWrapper").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", TransparentFileSystemWrapper.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    TransparentFileSystemWrapper wrapper = (TransparentFileSystemWrapper) hfs.getBackingFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs, testPath, rawFs.getFileStatus(testPath))) {
      assertNotNull(in);
    }
    assertEquals(1, wrapper.delegate.legacyOpenCount.get());
  }

  @Test
  public void testOpenForReadPreservesInheritedLegacyOpenOverride() throws IOException {
    Path testPath =
      new Path(htu.getDataTestDir("openForReadInheritedLegacyWrapper").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", LegacyOpenChildFileSystem.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    LegacyOpenChildFileSystem wrapper = (LegacyOpenChildFileSystem) hfs.getBackingFs();
    try (FSDataInputStream in = FSUtils.openForRead(hfs, testPath, rawFs.getFileStatus(testPath))) {
      assertNotNull(in);
    }
    assertEquals(1, wrapper.legacyOpenCount.get());
  }

  @Test
  public void testOpenForReadPreservesOpenPathOverride() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadPathOnlyWrapper").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }

    Configuration wrapperConf = new Configuration(conf);
    wrapperConf.setClass("hbase.fs.wrapper", PathOpenOnlyFileSystem.class, FileSystem.class);
    HFileSystem hfs = new HFileSystem(wrapperConf, false);
    PathOpenOnlyFileSystem wrapper = (PathOpenOnlyFileSystem) hfs.getNoChecksumFs();
    try (FSDataInputStream in =
      FSUtils.openForRead(hfs.getNoChecksumFs(), testPath, rawFs.getFileStatus(testPath))) {
      assertNotNull(in);
    }
    assertEquals(1, wrapper.legacyOpenCount.get());
  }

  @Test
  public void testOpenForReadPropagatesInterrupt() throws IOException {
    Path testPath = new Path(htu.getDataTestDir("openForReadInterrupt").toString(), "data");
    FileSystem rawFs = testPath.getFileSystem(conf);
    try (FSDataOutputStream out = rawFs.create(testPath)) {
      out.writeBytes("x");
    }
    FileStatus status = rawFs.getFileStatus(testPath);

    OpenForReadTrackingFileSystem trackingFs = new OpenForReadTrackingFileSystem(rawFs);
    trackingFs.interruptOnBuildGet = true;
    try {
      FSUtils.openForRead(trackingFs, testPath, status);
      fail("expected InterruptedIOException");
    } catch (InterruptedIOException e) {
      assertTrue(Thread.currentThread().isInterrupted());
      assertEquals(0, trackingFs.legacyOpenCount.get());
    } finally {
      Thread.interrupted();
    }

    // The asynchronous open completes after the caller gave up; the abandoned stream must be
    // closed.
    AtomicInteger closeCount = new AtomicInteger();
    FSDataInputStream lateStream = new FSDataInputStream(rawFs.open(testPath)) {
      @Override
      public void close() throws IOException {
        closeCount.incrementAndGet();
        super.close();
      }
    };
    assertTrue(trackingFs.pendingOpen.complete(lateStream));
    assertEquals(1, closeCount.get());
  }

  public static class BuilderAwareFileSystem extends FilterFileSystem {

    BuilderAwareFileSystem(FileSystem fs) {
      super(fs);
    }

    @Override
    public FutureDataInputStreamBuilder openFile(Path path) throws IOException {
      return super.openFile(path);
    }
  }

  public static final class LegacyOpenChildFileSystem extends BuilderAwareFileSystem {

    final AtomicInteger legacyOpenCount = new AtomicInteger();

    public LegacyOpenChildFileSystem(FileSystem fs, Configuration conf) {
      super(fs);
    }

    @Override
    public FSDataInputStream open(Path p, int bufferSize) throws IOException {
      legacyOpenCount.incrementAndGet();
      return super.open(p, bufferSize);
    }
  }

  public static final class PathOpenOnlyFileSystem extends FilterFileSystem {

    final AtomicInteger legacyOpenCount = new AtomicInteger();

    public PathOpenOnlyFileSystem(FileSystem fs, Configuration conf) {
      super(fs);
    }

    @Override
    public FSDataInputStream open(Path p) throws IOException {
      legacyOpenCount.incrementAndGet();
      return super.open(p);
    }
  }

  /**
   * Simulates an existing {@code hbase.fs.wrapper} implementation which decorates only legacy opens
   * and inherits {@link FilterFileSystem#openFile(Path)}.
   */
  public static final class LegacyOpenOnlyFileSystem extends FilterFileSystem {

    final AtomicInteger legacyOpenCount = new AtomicInteger();

    public LegacyOpenOnlyFileSystem(FileSystem fs, Configuration conf) {
      super(fs);
    }

    @Override
    public FSDataInputStream open(Path p, int bufferSize) throws IOException {
      legacyOpenCount.incrementAndGet();
      return super.open(p, bufferSize);
    }
  }

  public static final class NoOpFileSystemWrapper extends FilterFileSystem {

    private final OpenForReadTrackingFileSystem delegate;

    public NoOpFileSystemWrapper(FileSystem fs, Configuration conf) {
      this(new OpenForReadTrackingFileSystem(fs));
    }

    private NoOpFileSystemWrapper(OpenForReadTrackingFileSystem delegate) {
      super(delegate);
      this.delegate = delegate;
    }
  }

  public static final class TransparentFileSystemWrapper extends FilterFileSystem {

    private final LegacyOpenOnlyFileSystem delegate;

    public TransparentFileSystemWrapper(FileSystem fs, Configuration conf) {
      this(new LegacyOpenOnlyFileSystem(fs, conf));
    }

    private TransparentFileSystemWrapper(LegacyOpenOnlyFileSystem delegate) {
      super(delegate);
      this.delegate = delegate;
    }
  }

  /**
   * Counts legacy {@link FileSystem#open(Path, int)} vs {@link FileSystem#openFile(Path)} usage and
   * records {@code withFileStatus} for {@link FSUtils#openForRead}.
   */
  public static final class OpenForReadTrackingFileSystem extends FilterFileSystem {

    final AtomicInteger legacyOpenCount = new AtomicInteger();
    final AtomicInteger openFileBuildCount = new AtomicInteger();
    volatile FileStatus suppliedFileStatus;
    boolean openFileThrowsUnsupported;
    boolean interruptOnBuildGet;
    volatile CompletableFuture<FSDataInputStream> pendingOpen;

    OpenForReadTrackingFileSystem(FileSystem fs) {
      super(fs);
    }

    public OpenForReadTrackingFileSystem(FileSystem fs, Configuration conf) {
      super(fs);
    }

    @Override
    public FSDataInputStream open(Path p, int bufferSize) throws IOException {
      legacyOpenCount.incrementAndGet();
      return super.open(p, bufferSize);
    }

    @Override
    public FutureDataInputStreamBuilder openFile(Path path) throws IOException {
      if (openFileThrowsUnsupported) {
        throw new UnsupportedOperationException("openFile not supported");
      }
      FutureDataInputStreamBuilder delegate = super.openFile(path);
      return new TrackingFutureDataInputStreamBuilder(path, delegate);
    }

    private final class TrackingFutureDataInputStreamBuilder
      extends FutureDataInputStreamBuilderImpl {

      private final FutureDataInputStreamBuilder delegate;

      private TrackingFutureDataInputStreamBuilder(Path path,
        FutureDataInputStreamBuilder delegate) {
        super(OpenForReadTrackingFileSystem.this, path);
        this.delegate = delegate;
      }

      @Override
      public FutureDataInputStreamBuilder withFileStatus(FileStatus status) {
        suppliedFileStatus = status;
        delegate.withFileStatus(status);
        return this;
      }

      @Override
      public CompletableFuture<FSDataInputStream> build() throws IOException {
        openFileBuildCount.incrementAndGet();
        if (interruptOnBuildGet) {
          // A pending future makes get() observe the interrupt; the test completes it afterwards
          // to simulate an asynchronous open that finishes after the caller was interrupted.
          Thread.currentThread().interrupt();
          pendingOpen = new CompletableFuture<>();
          return pendingOpen;
        }
        return delegate.build();
      }

      @Override
      public FutureDataInputStreamBuilder opt(String key, String value) {
        delegate.opt(key, value);
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder opt(String key, String... values) {
        delegate.opt(key, values);
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder must(String key, String value) {
        delegate.must(key, value);
        return this;
      }

      @Override
      public FutureDataInputStreamBuilder must(String key, String... values) {
        delegate.must(key, values);
        return this;
      }
    }
  }
}
