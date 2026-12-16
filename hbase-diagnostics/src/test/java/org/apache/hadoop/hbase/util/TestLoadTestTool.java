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
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.test.LoadTestDataGeneratorWithACL;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestLoadTestTool {

  /**
   * With security enabled and an authn file that is not on the classpath, the tool must fail with
   * an error instead of throwing a NullPointerException.
   */
  @Test
  public void testMissingAuthnFile() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    conf.set(User.HBASE_SECURITY_CONF_KEY, "kerberos");
    AtomicReference<Exception> error = new AtomicReference<>();
    LoadTestTool tool = new LoadTestTool() {
      @Override
      protected int doWork() throws IOException {
        try {
          return super.doWork();
        } catch (IOException | RuntimeException e) {
          error.set(e);
          throw e;
        }
      }
    };
    tool.setConf(conf);
    // -verbose keeps the tool from changing the ZooKeeper log level, which needs log4j-core.
    int ret = tool.run(new String[] { "-verbose", "-skip_init", "-tn", "test", "-write", "1:10:1",
      "-num_keys", "10", "-generator",
      LoadTestDataGeneratorWithACL.class.getName() + ":no-such-file.properties:owner:user1:1" });
    assertNull(error.get());
    assertEquals(AbstractHBaseTool.EXIT_FAILURE, ret);
  }
}
