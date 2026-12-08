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
package org.apache.hadoop.hbase.monitoring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link StateDumpServlet#getRedactedConfiguration(Configuration)}. The Master and
 * RegionServer Debug Dump pages pass it the live configuration of the server, which the server
 * keeps using after the page has been rendered.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestStateDumpServlet {

  private static final String SENSITIVE_CONFIG_KEYS = "hadoop.security.sensitive-config-keys";
  private static final String KEYSTORE_PASSWORD_KEY = "hbase.rpc.tls.keystore.password";

  private final StateDumpServlet servlet = new StateDumpServlet() {
    private static final long serialVersionUID = 1L;
  };

  private static Configuration createServerConfiguration() {
    Configuration conf = new Configuration(false);
    // Like the default of Hadoop 2.10 and 3.4, the patterns also match their own key
    conf.set(SENSITIVE_CONFIG_KEYS, "password$,secret$," + SENSITIVE_CONFIG_KEYS);
    conf.set(KEYSTORE_PASSWORD_KEY, "keystorePassword");
    conf.set("fs.s3a.access.secret", "s3Secret");
    conf.set("hbase.zookeeper.quorum", "zk1,zk2,zk3");
    return conf;
  }

  private static Map<String, String> toMap(Configuration conf) {
    Map<String, String> map = new HashMap<>();
    for (Map.Entry<String, String> entry : conf) {
      map.put(entry.getKey(), entry.getValue());
    }
    return map;
  }

  @Test
  public void testServerConfigurationIsNotChanged() throws IOException {
    Configuration conf = createServerConfiguration();
    Map<String, String> before = toMap(conf);

    Configuration redactedConf = servlet.getRedactedConfiguration(conf);

    assertNotSame(conf, redactedConf);
    assertEquals(StateDumpServlet.REDACTED_TEXT, redactedConf.get(KEYSTORE_PASSWORD_KEY));
    assertEquals(StateDumpServlet.REDACTED_TEXT, redactedConf.get("fs.s3a.access.secret"));
    assertEquals("zk1,zk2,zk3", redactedConf.get("hbase.zookeeper.quorum"));
    // The server still needs the real values, for example to create a TLS context later on
    assertEquals(before, toMap(conf));
    assertEquals("keystorePassword", new String(conf.getPassword(KEYSTORE_PASSWORD_KEY)));
  }

  @Test
  public void testRedactedAgainOnNextCall() {
    Configuration conf = createServerConfiguration();
    servlet.getRedactedConfiguration(conf);

    // The next Debug Dump of the same server must be redacted the same way
    Configuration redactedConf = servlet.getRedactedConfiguration(conf);

    assertEquals(StateDumpServlet.REDACTED_TEXT, redactedConf.get(KEYSTORE_PASSWORD_KEY));
    assertEquals(StateDumpServlet.REDACTED_TEXT, redactedConf.get(SENSITIVE_CONFIG_KEYS));
  }
}
