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
package org.apache.hadoop.hbase.master.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeys;
import org.apache.hadoop.hbase.http.HttpServer;
import org.apache.hadoop.hbase.http.InfoServer;
import org.apache.hadoop.hbase.http.log.LogLevel;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.security.access.AccessChecker;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.security.authorize.AccessControlList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link MasterUIAuthorization}.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestMasterUIAuthorization {

  private Configuration conf;
  private AccessChecker accessChecker;
  private UserProvider userProvider;
  private HttpServletRequest request;
  private ServletContext context;
  private User user;
  private HMaster master;
  private InfoServer infoServer;

  @BeforeEach
  public void setUp() {
    conf = new Configuration(false);
    accessChecker = mock(AccessChecker.class);
    userProvider = mock(UserProvider.class);
    request = mock(HttpServletRequest.class);
    context = mock(ServletContext.class);
    user = mock(User.class);
    master = mock(HMaster.class);
    infoServer = mock(InfoServer.class);
  }

  private MasterUIAuthorization auth(boolean uiAuthenticationInstalled) {
    return new MasterUIAuthorization(conf, accessChecker, userProvider,
      uiAuthenticationInstalled);
  }

  @Test
  public void testUiGateSkippedWhenHBaseAuthorizationDisabled() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, false);
    conf.setBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, false);
    when(request.getRemoteUser()).thenReturn("dr.stack");
    assertTrue(auth(false).canModifyUI(request, context));
  }

  @Test
  public void testUiGateReadOnly() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, false);
    conf.setBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, true);
    assertFalse(auth(false).canModifyUI(request, context));
  }

  @Test
  public void testUiGateRequiresInstalledAuthentication() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.setBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, false);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION, true);
    when(context.getAttribute(HttpServer.ADMINS_ACL))
      .thenReturn(new AccessControlList("admin", null));
    when(request.getRemoteUser()).thenReturn("admin");
    // The current configuration says kerberos, but that filter was not installed at startup.
    assertFalse(auth(false).canModifyUI(request, context));
  }

  @Test
  public void testUiGateWithKerberosAdmin() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.setBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, false);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    conf.setBoolean(CommonConfigurationKeys.HADOOP_SECURITY_AUTHORIZATION, true);
    when(context.getAttribute(HttpServer.ADMINS_ACL))
      .thenReturn(new AccessControlList("admin", null));
    when(request.getRemoteUser()).thenReturn("admin");
    assertTrue(auth(true).canModifyUI(request, context));
    when(request.getRemoteUser()).thenReturn("other");
    assertFalse(auth(true).canModifyUI(request, context));
  }

  @Test
  public void testRequireGlobalAdminWhenAuthorizationDisabled() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, false);
    MasterUIAuthorization.Result result = auth(false).requireGlobalAdmin(request, "runHbckChore");
    assertTrue(result.isAllowed());
  }

  @Test
  public void testRequireGlobalAdminRejectsStaleConfig() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    // The configuration says kerberos, but the installed filter chain does not authenticate it.
    MasterUIAuthorization.Result result = auth(false).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertFalse(result.isError());
    assertEquals(MasterUIAuthorization.MSG_NOT_AUTHENTICATED, result.getMessage());
  }

  @Test
  public void testRequireGlobalAdminRejectsEmptyRemoteUser() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("");
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertFalse(result.isError());
    assertEquals(MasterUIAuthorization.MSG_NOT_AUTHENTICATED, result.getMessage());
  }

  @Test
  public void testRequireGlobalAdminAllowed() throws Exception {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenReturn(user);
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertTrue(result.isAllowed());
    verify(accessChecker).requirePermission(user, "getLogEntries", null,
      Permission.Action.ADMIN);
  }

  @Test
  public void testRequireGlobalAdminDenied() throws Exception {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenReturn(user);
    doThrow(new AccessDeniedException("denied")).when(accessChecker)
      .requirePermission(any(), anyString(), any(), any());
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertFalse(result.isError());
    assertEquals(MasterUIAuthorization.MSG_NO_HBASE_ADMIN, result.getMessage());
  }

  @Test
  public void testRequireGlobalAdminError() throws Exception {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenReturn(user);
    doThrow(new IOException("boom")).when(accessChecker)
      .requirePermission(any(), anyString(), any(), any());
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertTrue(result.isError());
    assertTrue(result.getMessage().contains("boom"));
  }

  @Test
  public void testUserProviderRuntimeExceptionBecomesError() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenThrow(new RuntimeException("boom"));
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertTrue(result.isError());
    assertTrue(result.getMessage().contains("boom"));
  }

  @Test
  public void testUserProviderNullUserIsDenied() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenReturn(null);
    MasterUIAuthorization.Result result = auth(true).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertFalse(result.isError());
    assertEquals(MasterUIAuthorization.MSG_NOT_AUTHENTICATED, result.getMessage());
  }

  @Test
  public void testKerberosResolveUser() {
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(request.getRemoteUser()).thenReturn("admin");
    when(userProvider.create(any())).thenReturn(user);
    assertTrue(auth(true).resolveUser(request).isPresent());
    verify(userProvider).create(any());
  }

  @Test
  public void testForMasterUsesInstalledAuthenticationState() {
    conf.setBoolean(User.HBASE_SECURITY_AUTHORIZATION_CONF_KEY, true);
    conf.set(HttpServer.HTTP_UI_AUTHENTICATION, "kerberos");
    when(master.getConfiguration()).thenReturn(conf);
    when(master.getAccessChecker()).thenReturn(accessChecker);
    when(master.getUserProvider()).thenReturn(userProvider);
    when(master.getInfoServer()).thenReturn(infoServer);
    when(infoServer.isUIAuthenticationInstalled()).thenReturn(false);
    when(request.getRemoteUser()).thenReturn("admin");
    MasterUIAuthorization.Result result =
      MasterUIAuthorization.forMaster(master).requireGlobalAdmin(request, "getLogEntries");
    assertFalse(result.isAllowed());
    assertFalse(result.isError());
    assertEquals(MasterUIAuthorization.MSG_NOT_AUTHENTICATED, result.getMessage());
  }
}
