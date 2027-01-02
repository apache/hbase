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
package org.apache.hadoop.hbase.thrift;

import static org.apache.hadoop.hbase.thrift.Constants.PORT_CONF_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that generic Hadoop CLI options (such as -D) propagate through ToolRunner into the
 * handler Configuration for both Thrift and Thrift2 servers while preserving server flag
 * precedence.
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestThriftServerGenericOptions {

  private static final String KEY = "hbase.thrift.test.generic.option";

  /** Sentinel exception used to abort server startup once createHandler captures its conf. */
  private static final class HandlerCreated extends IOException {
    private static final long serialVersionUID = 1L;
  }

  private static final class CapturingThriftServer extends ThriftServer {
    private Configuration handlerConf;

    CapturingThriftServer(Configuration conf) {
      super(conf);
    }

    @Override
    protected HBaseServiceHandler createHandler(Configuration conf, UserProvider userProvider)
      throws IOException {
      handlerConf = new Configuration(conf);
      throw new HandlerCreated();
    }
  }

  private static final class CapturingThrift2Server
    extends org.apache.hadoop.hbase.thrift2.ThriftServer {
    private Configuration handlerConf;

    CapturingThrift2Server(Configuration conf) {
      super(conf);
    }

    @Override
    protected HBaseServiceHandler createHandler(Configuration conf, UserProvider userProvider)
      throws IOException {
      handlerConf = new Configuration(conf);
      throw new HandlerCreated();
    }
  }

  @Test
  public void testDefinePropertyReachesThriftHandler() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    CapturingThriftServer server = new CapturingThriftServer(conf);
    assertThrows(HandlerCreated.class,
      () -> ToolRunner.run(conf, server, new String[] { "-D", KEY + "=value1", "start" }));
    assertNotNull(server.handlerConf);
    assertEquals("value1", server.handlerConf.get(KEY));
  }

  @Test
  public void testDefinePropertyReachesThrift2Handler() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    CapturingThrift2Server server = new CapturingThrift2Server(conf);
    assertThrows(HandlerCreated.class,
      () -> ToolRunner.run(conf, server, new String[] { "-D", KEY + "=value2", "start" }));
    assertNotNull(server.handlerConf);
    assertEquals("value2", server.handlerConf.get(KEY));
  }

  @Test
  public void testServerOptionTakesPrecedenceOverDefine() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    CapturingThriftServer server = new CapturingThriftServer(conf);
    assertThrows(HandlerCreated.class, () -> ToolRunner.run(conf, server,
      new String[] { "-D", PORT_CONF_KEY + "=19091", "-D", KEY + "=value3", "-p", "19092" }));
    assertNotNull(server.handlerConf);
    assertEquals(19092, server.handlerConf.getInt(PORT_CONF_KEY, -1));
    assertEquals("value3", server.handlerConf.get(KEY));
  }
}
