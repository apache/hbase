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
package org.apache.hadoop.hbase.http;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Locale;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link InfoServer#computeUIAuthenticationInstalled(String)}.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestInfoServerUIAuthentication {

  private Configuration conf = new Configuration(false);

  private String authType(Configuration c) {
    return c.get(HttpServer.HTTP_UI_AUTHENTICATION, "").toLowerCase(Locale.ROOT);
  }

  @Test
  public void testKerberosInstalled() {
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    assertTrue(InfoServer.computeUIAuthenticationInstalled(authType(conf)));
  }

  @Test
  public void testKerberosWithWhitespaceIsNotInstalled() {
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, " kerberos ");
    // InfoServer does not trim the value, so SPNEGO is not installed for this configuration.
    assertFalse(InfoServer.computeUIAuthenticationInstalled(authType(conf)));
  }

  @Test
  public void testSimpleAuthenticationIsNotInstalled() {
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "simple");
    assertFalse(InfoServer.computeUIAuthenticationInstalled(authType(conf)));
  }
}
