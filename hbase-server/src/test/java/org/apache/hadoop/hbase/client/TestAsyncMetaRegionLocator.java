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

import static org.apache.hadoop.hbase.client.RegionReplicaTestHelper.testLocator;
import static org.apache.hadoop.hbase.client.trace.hamcrest.SpanDataMatchers.hasEnded;
import static org.apache.hadoop.hbase.client.trace.hamcrest.SpanDataMatchers.hasKind;
import static org.apache.hadoop.hbase.client.trace.hamcrest.SpanDataMatchers.hasName;
import static org.apache.hadoop.hbase.client.trace.hamcrest.SpanDataMatchers.hasParentSpanId;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.hasItem;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.HRegionLocation;
import org.apache.hadoop.hbase.MatcherPredicate;
import org.apache.hadoop.hbase.RegionLocations;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.RegionReplicaTestHelper.Locator;
import org.apache.hadoop.hbase.client.trace.StringTraceRenderer;
import org.apache.hadoop.hbase.ipc.CallTimeoutException;
import org.apache.hadoop.hbase.ipc.FailedServers;
import org.apache.hadoop.hbase.security.User;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.trace.TraceUtil;
import org.hamcrest.Matcher;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.provider.Arguments;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.io.Closeables;

@Tag(MediumTests.TAG)
@Tag(ClientTests.TAG)
@HBaseParameterizedTestTemplate(name = "[{index}]: registry = {0}")
public class TestAsyncMetaRegionLocator {

  private static final Logger LOG = LoggerFactory.getLogger(TestAsyncMetaRegionLocator.class);

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  @RegisterExtension
  private static final OpenTelemetryExtension OTEL_EXT = OpenTelemetryExtension.create();

  private Class<? extends ConnectionRegistry> registryClass;

  private ConnectionRegistry registry;

  private AsyncConnectionImpl conn;

  private AsyncMetaRegionLocator locator;

  public TestAsyncMetaRegionLocator(Class<? extends ConnectionRegistry> registryClass) {
    this.registryClass = registryClass;
  }

  @SuppressWarnings("deprecation")
  public static Stream<Arguments> parameters() {
    return Stream.of(Arguments.of(RpcConnectionRegistry.class), Arguments.of(MasterRegistry.class),
      Arguments.of(ZKConnectionRegistry.class));
  }

  @BeforeAll
  public static void setUpBeforeAll() throws Exception {
    UTIL.startMiniCluster(3);
    HBaseTestingUtil.setReplicas(UTIL.getAdmin(), TableName.META_TABLE_NAME, 3);
    UTIL.waitUntilNoRegionsInTransition();
    try (ConnectionRegistry registry =
      ConnectionRegistryFactory.create(UTIL.getConfiguration(), User.getCurrent())) {
      RegionReplicaTestHelper.waitUntilAllMetaReplicasAreReady(UTIL, registry);
    }
    UTIL.getAdmin().balancerSwitch(false, true);
  }

  @AfterAll
  public static void tearDownAfterAll() throws IOException {
    UTIL.shutdownMiniCluster();
  }

  @BeforeEach
  public void setUp() throws IOException {
    Configuration conf = new Configuration(UTIL.getConfiguration());
    conf.setClass(HConstants.CLIENT_CONNECTION_REGISTRY_IMPL_CONF_KEY, registryClass,
      ConnectionRegistry.class);
    registry = ConnectionRegistryFactory.create(conf, User.getCurrent());
    // Take the cluster id from the master, not the registry, so that the registry still fetches it
    // on the first getMetaRegionLocations call, which the tracing assertions below expect.
    conn = new AsyncConnectionImpl(conf, registry,
      UTIL.getMiniHBaseCluster().getMaster().getClusterId(), null, User.getCurrent());
    locator = new AsyncMetaRegionLocator(conn);
  }

  @AfterEach
  public void tearDown() throws IOException {
    // closing the connection also closes the registry
    Closeables.close(conn, true);
  }

  @TestTemplate
  public void test(TestInfo testInfo) {
    String methodName = testInfo.getTestMethod().get().getName();
    TraceUtil.trace(() -> {
      try {
        testLocator(UTIL, TableName.META_TABLE_NAME, new Locator() {
          @Override
          public void updateCachedLocationOnError(HRegionLocation loc, Throwable error) {
            locator.updateCachedLocationOnError(loc, error);
          }

          @Override
          public RegionLocations getRegionLocations(TableName tableName, int replicaId,
            boolean reload) throws Exception {
            return locator.getRegionLocations(replicaId, reload).get();
          }
        });
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }, methodName);

    Matcher<SpanData> parentSpanMatcher = allOf(hasName(methodName), hasEnded());

    UTIL.waitFor(TimeUnit.SECONDS.toMillis(5),
      new MatcherPredicate<>(OTEL_EXT::getSpans, hasItem(parentSpanMatcher)));
    List<SpanData> spans = OTEL_EXT.getSpans();
    if (LOG.isDebugEnabled()) {
      StringTraceRenderer renderer = new StringTraceRenderer(spans);
      renderer.render(LOG::debug);
    }
    assertThat(spans, hasItem(parentSpanMatcher));
    final SpanData parentSpan =
      spans.stream().filter(parentSpanMatcher::matches).findAny().orElseThrow(AssertionError::new);

    Matcher<SpanData> registryGetMetaRegionLocationsMatcher =
      allOf(hasName(endsWith(registryClass.getSimpleName() + ".getMetaRegionLocations")),
        hasParentSpanId(parentSpan), hasKind(SpanKind.INTERNAL), hasEnded());
    assertThat(spans, hasItem(registryGetMetaRegionLocationsMatcher));

    // RpcConnectionRegistry specific tracing assertions
    if (registry instanceof RpcConnectionRegistry) {
      SpanData registryGetMetaRegionLocationsSpan =
        spans.stream().filter(registryGetMetaRegionLocationsMatcher::matches).findFirst()
          .orElseThrow(AssertionError::new);
      // we need to fetch cluster id at the first time
      Matcher<SpanData> fetchClusterIdMatcher = allOf(
        hasName(endsWith("ConnectionRegistryService/GetConnectionRegistry")),
        hasParentSpanId(registryGetMetaRegionLocationsSpan), hasKind(SpanKind.CLIENT), hasEnded());
      assertThat(spans, hasItem(fetchClusterIdMatcher));
      SpanData fetchClusterIdSpan = spans.stream().filter(fetchClusterIdMatcher::matches)
        .findFirst().orElseThrow(AssertionError::new);
      Matcher<SpanData> clientGetMetaRegionLocationsMatcher =
        allOf(hasName(endsWith("ClientMetaService/GetMetaRegionLocations")),
          hasParentSpanId(fetchClusterIdSpan), hasKind(SpanKind.CLIENT), hasEnded());
      assertThat(spans, hasItem(clientGetMetaRegionLocationsMatcher));
    }
  }

  // A failed server's meta locations are all dropped, while the ones on other servers remain.
  @TestTemplate
  public void testFailedServerClearsAllMetaLocationsForServer() {
    ServerName failedServer = ServerName.valueOf("failed", 1234, 1L);
    HRegionLocation trigger = metaLocation(0, failedServer);
    HRegionLocation sameServer = metaLocation(1, failedServer);
    HRegionLocation otherServer = metaLocation(2, ServerName.valueOf("other", 1234, 1L));
    locator.clearCache();
    locator.addLocationToCache(trigger);
    locator.addLocationToCache(sameServer);
    locator.addLocationToCache(otherServer);
    Throwable error = new CallTimeoutException("failed server");
    conn.getFailedServers().addToFailedServers(failedServer.getAddress(), error);

    locator.updateCachedLocationOnError(trigger, error);

    assertNull(locator.getCacheLocation(trigger));
    assertNull(locator.getCacheLocation(sameServer));
    assertNotNull(locator.getCacheLocation(otherServer));
  }

  @TestTemplate
  public void testFailedServerClearDoesNotDependOnTriggerLocationStillBeingCached() {
    ServerName failedServer = ServerName.valueOf("failed-race", 1234, 1L);
    HRegionLocation trigger = metaLocation(0, failedServer);
    HRegionLocation sameServer = metaLocation(1, failedServer);
    HRegionLocation replacement =
      new HRegionLocation(trigger.getRegion(), ServerName.valueOf("replacement", 1234, 1L), 2L);
    locator.clearCache();
    locator.addLocationToCache(trigger);
    locator.addLocationToCache(sameServer);
    locator.addLocationToCache(replacement);
    Throwable error = new CallTimeoutException("failed server");
    conn.getFailedServers().addToFailedServers(failedServer.getAddress(), error);

    locator.updateCachedLocationOnError(trigger, error);

    assertNotNull(locator.getCacheLocation(replacement));
    assertNull(locator.getCacheLocation(sameServer));
  }

  // A server which is not in FailedServers: only the triggering location is removed.
  @TestTemplate
  public void testHealthyServerUsesRegionOnlyInvalidation() {
    ServerName healthyServer = ServerName.valueOf("healthy", 1234, 1L);
    HRegionLocation trigger = metaLocation(0, healthyServer);
    HRegionLocation sameServer = metaLocation(1, healthyServer);
    locator.clearCache();
    locator.addLocationToCache(trigger);
    locator.addLocationToCache(sameServer);

    locator.updateCachedLocationOnError(trigger, new CallTimeoutException("timeout"));

    assertNull(locator.getCacheLocation(trigger));
    assertNotNull(locator.getCacheLocation(sameServer));
  }

  // The metric is incremented only when a server-wide clear actually removed a location.
  @TestTemplate
  public void testServerClearMetricIncrementsOnlyWhenLocationRemoved() {
    Configuration conf = new Configuration(false);
    MetricsConnection metrics = mock(MetricsConnection.class);
    AsyncConnectionImpl mockConn = mock(AsyncConnectionImpl.class);
    when(mockConn.getConfiguration()).thenReturn(conf);
    when(mockConn.getFailedServers()).thenReturn(new FailedServers(conf));
    when(mockConn.getConnectionMetrics()).thenReturn(Optional.of(metrics));
    AsyncMetaRegionLocator testLocator = new AsyncMetaRegionLocator(mockConn);
    HRegionLocation location = metaLocation(0, ServerName.valueOf("metric", 1234, 1L));
    testLocator.addLocationToCache(location);

    assertTrue(testLocator.removeServerLocationFromCache(location));
    assertFalse(testLocator.removeServerLocationFromCache(location));
    verify(metrics, times(1)).incrMetaCacheNumClearServer();
  }

  private static HRegionLocation metaLocation(int replicaId, ServerName serverName) {
    RegionInfo region =
      RegionReplicaUtil.getRegionInfoForReplica(RegionInfoBuilder.FIRST_META_REGIONINFO, replicaId);
    return new HRegionLocation(region, serverName, 1L);
  }
}
