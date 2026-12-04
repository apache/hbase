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

import java.io.IOException;
import java.util.Optional;
import javax.servlet.ServletContext;
import javax.servlet.http.HttpServletRequest;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.http.InfoServer;
import org.apache.hadoop.hbase.http.log.LogLevel;
import org.apache.hadoop.hbase.master.HMaster;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.security.UserProvider;
import org.apache.hadoop.hbase.security.access.AccessChecker;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.yetus.audience.InterfaceAudience;

/**
 * Authorization helper for the master Web UI.
 * <p>
 * The master Web UI has two independent authorization layers:
 * <ol>
 * <li>The Web UI layer, implemented by {@link InfoServer#canUserModifyUI}: it answers whether the
 * current HTTP request may modify the UI (read-only switch, Web UI authentication type and the UI
 * administrators ACL).</li>
 * <li>The HBase layer, implemented by {@link AccessChecker}: it answers whether the HBase user
 * carries the required permission (for example global ADMIN).</li>
 * </ol>
 * Pages must not mix these layers. This class centralizes the transition from an authenticated
 * HTTP request to an HBase {@link User}, validates that the request really comes from a trusted Web
 * UI authentication mechanism installed by {@link InfoServer} at startup, and exposes the HBase
 * permission checks that pages need.
 * <p>
 * When HBase authorization is disabled the HBase checks are skipped and {@link #canModifyUI} does
 * not require the Web UI gate, so that clusters without HBase ACLs keep the pre-existing behavior.
 */
@InterfaceAudience.Private
public final class MasterUIAuthorization {

  /** Message shown when the Web UI request cannot be mapped to an authenticated HBase user. */
  public static final String MSG_NOT_AUTHENTICATED =
    "The current user is not an authenticated Web UI user; HBase global ADMIN permission "
      + "cannot be verified. Enable Web UI Kerberos (SPNEGO) authentication and retry.";

  /** Message shown when the authenticated user lacks HBase global ADMIN permission. */
  public static final String MSG_NO_HBASE_ADMIN =
    "The current user does not have HBase global ADMIN permission.";

  /** Prefix for errors raised while checking HBase permissions. */
  public static final String MSG_CHECK_ERROR = "Failed to check HBase global ADMIN permission: ";

  /** Message shown when HBase authorization is enabled but no access checker is available. */
  public static final String MSG_NO_CHECKER =
    "HBase authorization is enabled but the access checker is not available.";

  private final Configuration conf;
  private final AccessChecker accessChecker;
  private final UserProvider userProvider;
  private final boolean uiAuthenticationInstalled;

  MasterUIAuthorization(Configuration conf, AccessChecker accessChecker,
    UserProvider userProvider, boolean uiAuthenticationInstalled) {
    this.conf = conf;
    this.accessChecker = accessChecker;
    this.userProvider = userProvider;
    this.uiAuthenticationInstalled = uiAuthenticationInstalled;
  }

  /**
   * Creates the helper for the given master. The Web UI authentication state is taken from the
   * {@link InfoServer} instance that is actually serving requests, not from the current (possibly
   * reloaded) configuration.
   * @param master the active master
   * @return the helper
   */
  public static MasterUIAuthorization forMaster(HMaster master) {
    InfoServer infoServer = master.getInfoServer();
    boolean uiAuthenticationInstalled =
      infoServer != null && infoServer.isUIAuthenticationInstalled();
    return new MasterUIAuthorization(master.getConfiguration(), master.getAccessChecker(),
      master.getUserProvider(), uiAuthenticationInstalled);
  }

  /**
   * Returns true when HBase authorization ({@code hbase.security.authorization}) is enabled.
   * @return true when HBase ACLs are enabled
   */
  public boolean isHBaseAuthorizationEnabled() {
    return AccessChecker.isAuthorizationSupported(conf);
  }

  /**
   * Returns true when the current request may modify the Web UI. This is only the Web UI layer;
   * callers that perform HBase operations must also check the HBase permission (for example
   * {@link #requireGlobalAdmin}).
   * <p>
   * When HBase authorization is disabled the Web UI gate is skipped so that clusters without HBase
   * ACLs keep refreshing pages even when the Web UI is not configured for Kerberos.
   * @param request the HTTP request
   * @param context the servlet context (holds the UI administrators ACL)
   * @return true when the request may modify the UI
   */
  public boolean canModifyUI(HttpServletRequest request, ServletContext context) {
    if (conf.getBoolean(LogLevel.MASTER_UI_READONLY_CONF_KEY, false)) {
      return false;
    }
    if (!isHBaseAuthorizationEnabled()) {
      return true;
    }
    // Bind the gate to the filter chain installed at startup: a configuration reload cannot
    // install a new authentication filter, so do not trust the current configuration alone.
    return uiAuthenticationInstalled && InfoServer.canUserModifyUI(request, context, conf);
  }

  /**
   * Checks that the current Web UI user has HBase global ADMIN permission.
   * <p>
   * When HBase authorization is disabled this returns <code>allowed</code> without resolving a
   * user, because there is no HBase ACL to enforce.
   * @param request the HTTP request
   * @param action the action name used for auditing (for example {@code runHbckChore})
   * @return the check result
   */
  public Result requireGlobalAdmin(HttpServletRequest request, String action) {
    if (!isHBaseAuthorizationEnabled()) {
      return Result.allowed();
    }
    if (accessChecker == null) {
      return Result.error(MSG_NO_CHECKER);
    }
    Optional<User> user;
    try {
      user = resolveUser(request);
    } catch (RuntimeException e) {
      return Result.error(MSG_CHECK_ERROR + e.getMessage());
    }
    if (!user.isPresent()) {
      return Result.denied(MSG_NOT_AUTHENTICATED);
    }
    try {
      accessChecker.requirePermission(user.get(), action, null, Permission.Action.ADMIN);
      return Result.allowed();
    } catch (AccessDeniedException e) {
      return Result.denied(MSG_NO_HBASE_ADMIN);
    } catch (IOException e) {
      return Result.error(MSG_CHECK_ERROR + e.getMessage());
    } catch (RuntimeException e) {
      return Result.error(MSG_CHECK_ERROR + e.getMessage());
    }
  }

  /**
   * Maps the current Web UI request to an HBase user, but only when the UI request was
   * authenticated by a trusted Web UI authentication mechanism.
   * @param request the HTTP request
   * @return the HBase user, or empty when the request is not trusted
   */
  Optional<User> resolveUser(HttpServletRequest request) {
    if (userProvider == null || !uiAuthenticationInstalled) {
      return Optional.empty();
    }
    String remoteUser = request.getRemoteUser();
    if (remoteUser == null || remoteUser.trim().isEmpty()) {
      return Optional.empty();
    }
    User user = userProvider.create(UserGroupInformation.createRemoteUser(remoteUser));
    return Optional.ofNullable(user);
  }

  /**
   * Result of an authorization check.
   */
  public static final class Result {

    private final boolean allowed;
    private final boolean error;
    private final String message;

    private Result(boolean allowed, boolean error, String message) {
      this.allowed = allowed;
      this.error = error;
      this.message = message;
    }

    /**
     * Creates an allowed result.
     * @return the result
     */
    public static Result allowed() {
      return new Result(true, false, null);
    }

    /**
     * Creates a denied result.
     * @param message the message to show to the user
     * @return the result
     */
    public static Result denied(String message) {
      return new Result(false, false, message);
    }

    /**
     * Creates an error result.
     * @param message the message to show to the user
     * @return the result
     */
    public static Result error(String message) {
      return new Result(false, true, message);
    }

    /**
     * Returns true when the check passed.
     * @return true when allowed
     */
    public boolean isAllowed() {
      return allowed;
    }

    /**
     * Returns true when the check failed because of an unexpected error.
     * @return true when the check itself failed
     */
    public boolean isError() {
      return error;
    }

    /**
     * Returns the message to show to the user.
     * @return the message, or null when allowed
     */
    public String getMessage() {
      return message;
    }
  }
}
