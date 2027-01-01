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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.File;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseCommonTestingUtil;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test TestDynamicClassLoader
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestDynamicClassLoader {

  private static final Logger LOG = LoggerFactory.getLogger(TestDynamicClassLoader.class);

  private static final HBaseCommonTestingUtil TEST_UTIL = new HBaseCommonTestingUtil();
  private Configuration conf;

  static {
    TEST_UTIL.getConfiguration().set("hbase.dynamic.jars.dir",
      TEST_UTIL.getDataTestDir().toString());
  }

  @BeforeEach
  public void initializeConfiguration() {
    conf = new Configuration(TEST_UTIL.getConfiguration());
  }

  @Test
  public void testLoadClassFromLocalPath() throws Exception {
    ClassLoader parent = TestDynamicClassLoader.class.getClassLoader();
    DynamicClassLoader classLoader = new DynamicClassLoader(conf, parent);

    String className = "TestLoadClassFromLocalPath";
    deleteClass(className);
    try {
      classLoader.loadClass(className);
      fail("Should not be able to load class " + className);
    } catch (ClassNotFoundException cnfe) {
      // expected, move on
    }

    try {
      String folder = TEST_UTIL.getDataTestDir().toString();
      ClassLoaderTestHelper.buildJar(folder, className, null,
        ClassLoaderTestHelper.localDirPath(conf));
      classLoader.loadClass(className);
    } catch (ClassNotFoundException cnfe) {
      LOG.error("Should be able to load class " + className, cnfe);
      fail(cnfe.getMessage());
    }
  }

  @Test
  public void testLoadClassFromAnotherPath() throws Exception {
    // Disable remote refresh throttling because this test publishes a jar immediately after a
    // miss.
    conf.setLong(DynamicClassLoader.DYNAMIC_JARS_MIN_REFRESH_INTERVAL_KEY, 0);
    ClassLoader parent = TestDynamicClassLoader.class.getClassLoader();
    DynamicClassLoader classLoader = new DynamicClassLoader(conf, parent);

    String className = "TestLoadClassFromAnotherPath";
    deleteClass(className);
    try {
      classLoader.loadClass(className);
      fail("Should not be able to load class " + className);
    } catch (ClassNotFoundException cnfe) {
      // expected, move on
    }

    try {
      String folder = TEST_UTIL.getDataTestDir().toString();
      ClassLoaderTestHelper.buildJar(folder, className, null);
      classLoader.loadClass(className);
    } catch (ClassNotFoundException cnfe) {
      LOG.error("Should be able to load class " + className, cnfe);
      fail(cnfe.getMessage());
    }
  }

  /**
   * Verifies that repeated lookups for unknown classes throttle remote jar directory scans to the
   * configured minimum refresh interval.
   */
  @Test
  public void testRemoteRefreshIsRateLimited() throws Exception {
    conf.setLong(DynamicClassLoader.DYNAMIC_JARS_MIN_REFRESH_INTERVAL_KEY,
      TimeUnit.HOURS.toMillis(1));
    ClassLoader parent = TestDynamicClassLoader.class.getClassLoader();
    DynamicClassLoader classLoader = new DynamicClassLoader(conf, parent);

    String className = "TestRemoteRefreshIsRateLimited";
    deleteClass(className);
    // Initial miss triggers the first remote directory scan.
    assertThrows(ClassNotFoundException.class, () -> classLoader.loadClass(className));

    // Publish the jar only to the remote directory so local directory checks cannot resolve it.
    String folder = TEST_UTIL.getDataTestDir().toString();
    ClassLoaderTestHelper.buildJar(folder, className, null);
    // Second lookup occurs within the throttle window and skips the remote scan.
    assertThrows(ClassNotFoundException.class, () -> classLoader.loadClass(className));

    // With throttling disabled, a new classloader picks up the remote jar immediately.
    conf.setLong(DynamicClassLoader.DYNAMIC_JARS_MIN_REFRESH_INTERVAL_KEY, 0);
    DynamicClassLoader otherClassLoader = new DynamicClassLoader(conf, parent);
    assertNotNull(otherClassLoader.loadClass(className));
    deleteClass(className);
  }

  @Test
  public void testLoadClassFromLocalPathWithDynamicDirOff() throws Exception {
    conf.setBoolean("hbase.use.dynamic.jars", false);
    ClassLoader parent = TestDynamicClassLoader.class.getClassLoader();
    DynamicClassLoader classLoader = new DynamicClassLoader(conf, parent);

    String className = "TestLoadClassFromLocalPath";
    deleteClass(className);

    try {
      String folder = TEST_UTIL.getDataTestDir().toString();
      ClassLoaderTestHelper.buildJar(folder, className, null,
        ClassLoaderTestHelper.localDirPath(conf));
      classLoader.loadClass(className);
      fail("Should not be able to load class " + className);
    } catch (ClassNotFoundException cnfe) {
      // expected, move on
    }
  }

  private void deleteClass(String className) throws Exception {
    String jarFileName = className + ".jar";
    File file = new File(TEST_UTIL.getDataTestDir().toString(), jarFileName);
    file.delete();
    assertFalse(file.exists(), "Should be deleted: " + file.getPath());

    file = new File(conf.get("hbase.dynamic.jars.dir"), jarFileName);
    file.delete();
    assertFalse(file.exists(), "Should be deleted: " + file.getPath());

    file = new File(ClassLoaderTestHelper.localDirPath(conf), jarFileName);
    file.delete();
    assertFalse(file.exists(), "Should be deleted: " + file.getPath());
  }
}
