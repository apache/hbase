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
package org.apache.hadoop.hbase.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.ReflectionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/**
 * Make sure we can successfully parse the URI component
 */
@Tag(ClientTests.TAG)
@Tag(SmallTests.TAG)
public class TestConnectionRegistryUriParsing {

  private Configuration conf;

  private User user;

  private MockedConstruction<RpcConnectionRegistry> mockedRpcRegistry;

  private MockedConstruction<ZKConnectionRegistry> mockedZkRegistry;

  private MockedStatic<ReflectionUtils> mockedReflectionUtils;

  private List<?> args;

  @BeforeEach
  public void setUp() {
    conf = HBaseConfiguration.create();
    user = mock(User.class);
    args = null;
    mockedRpcRegistry = mockConstruction(RpcConnectionRegistry.class, (mock, context) -> {
      args = context.arguments();
    });
    mockedZkRegistry = mockConstruction(ZKConnectionRegistry.class, (mock, context) -> {
      args = context.arguments();
    });
    mockedReflectionUtils = mockStatic(ReflectionUtils.class);
  }

  @AfterEach
  public void tearDown() {
    mockedRpcRegistry.closeOnDemand();
    mockedZkRegistry.closeOnDemand();
    mockedReflectionUtils.closeOnDemand();
  }

  @Test
  public void testParseRpcSingle() throws Exception {
    ConnectionRegistryFactory.create(new URI("hbase+rpc://server1:123"), conf, user);
    assertEquals(1, mockedRpcRegistry.constructed().size());
    assertSame(user, args.get(1));
    Configuration conf = (Configuration) args.get(0);
    assertEquals("server1:123", conf.get(RpcConnectionRegistry.BOOTSTRAP_NODES));
  }

  @Test
  public void testParseRpcMultiple() throws Exception {
    ConnectionRegistryFactory.create(new URI("hbase+rpc://server1:123,server2:456,server3:789"),
      conf, user);
    assertEquals(1, mockedRpcRegistry.constructed().size());
    assertSame(user, args.get(1));
    Configuration conf = (Configuration) args.get(0);
    assertEquals("server1:123,server2:456,server3:789",
      conf.get(RpcConnectionRegistry.BOOTSTRAP_NODES));
  }

  @Test
  public void testParseZkSingle() throws Exception {
    ConnectionRegistryFactory.create(new URI("hbase+zk://server1:123/root"), conf, user);
    assertEquals(1, mockedZkRegistry.constructed().size());
    assertSame(user, args.get(1));
    Configuration conf = (Configuration) args.get(0);
    assertEquals("server1:123", conf.get(HConstants.CLIENT_ZOOKEEPER_QUORUM));
    assertEquals("/root", conf.get(HConstants.ZOOKEEPER_ZNODE_PARENT));
  }

  @Test
  public void testParseZkMultiple() throws Exception {
    ConnectionRegistryFactory
      .create(new URI("hbase+zk://server1:123,server2:456,server3:789/root/path"), conf, user);
    assertEquals(1, mockedZkRegistry.constructed().size());
    assertSame(user, args.get(1));
    Configuration conf = (Configuration) args.get(0);
    assertEquals("server1:123,server2:456,server3:789",
      conf.get(HConstants.CLIENT_ZOOKEEPER_QUORUM));
    assertEquals("/root/path", conf.get(HConstants.ZOOKEEPER_ZNODE_PARENT));
  }

  @Test
  public void testParseZkTrailingSlash() throws Exception {
    ConnectionRegistryFactory.create(new URI("hbase+zk://server1:123/root/path/"), conf, user);
    assertEquals(1, mockedZkRegistry.constructed().size());
    Configuration conf = (Configuration) args.get(0);
    assertEquals("/root/path", conf.get(HConstants.ZOOKEEPER_ZNODE_PARENT));
  }

  @Test
  public void testRejectZkNoParent() throws Exception {
    for (String uri : new String[] { "hbase+zk://server1:123", "hbase+zk://server1:123/",
      "hbase+zk://server1:123//", "hbase+zk://server1:123?a=1" }) {
      assertThrows(IOException.class,
        () -> ConnectionRegistryFactory.create(new URI(uri), conf, user), uri);
    }
    assertEquals(0, mockedZkRegistry.constructed().size());
  }

  @Test
  public void testRejectZkNoQuorum() throws Exception {
    assertThrows(IOException.class,
      () -> ConnectionRegistryFactory.create(new URI("hbase+zk:///root"), conf, user));
    assertEquals(0, mockedZkRegistry.constructed().size());
  }

  @Test
  public void testRejectRpcNoBootstrapNodes() throws Exception {
    assertThrows(IOException.class,
      () -> ConnectionRegistryFactory.create(new URI("hbase+rpc:///"), conf, user));
    assertEquals(0, mockedRpcRegistry.constructed().size());
  }

  @Test
  public void testFallbackNoScheme() throws Exception {
    conf.setClass(HConstants.CLIENT_CONNECTION_REGISTRY_IMPL_CONF_KEY, ZKConnectionRegistry.class,
      ConnectionRegistry.class);
    ConnectionRegistryFactory.create(new URI("server1:2181/path"), conf, user);
    ArgumentCaptor<Class<?>> clazzCaptor = ArgumentCaptor.forClass(Class.class);
    ArgumentCaptor<Object[]> argsCaptor = ArgumentCaptor.forClass(Object[].class);
    mockedReflectionUtils
      .verify(() -> ReflectionUtils.newInstance(clazzCaptor.capture(), argsCaptor.capture()));
    assertEquals(ZKConnectionRegistry.class, clazzCaptor.getValue());
    assertSame(conf, argsCaptor.getValue()[0]);
    assertSame(user, argsCaptor.getValue()[1]);
  }

  @Test
  public void testFallbackNoCreator() throws Exception {
    conf.setClass(HConstants.CLIENT_CONNECTION_REGISTRY_IMPL_CONF_KEY, RpcConnectionRegistry.class,
      ConnectionRegistry.class);
    ConnectionRegistryFactory.create(new URI("hbase+tls://server1:123/path"), conf, user);
    ArgumentCaptor<Class<?>> clazzCaptor = ArgumentCaptor.forClass(Class.class);
    ArgumentCaptor<Object[]> argsCaptor = ArgumentCaptor.forClass(Object[].class);
    mockedReflectionUtils
      .verify(() -> ReflectionUtils.newInstance(clazzCaptor.capture(), argsCaptor.capture()));
    assertEquals(RpcConnectionRegistry.class, clazzCaptor.getValue());
    assertSame(conf, argsCaptor.getValue()[0]);
    assertSame(user, argsCaptor.getValue()[1]);
  }
}
