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
package org.apache.hadoop.hbase.master.replication;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.replication.BaseReplicationEndpoint;
import org.apache.hadoop.hbase.replication.DummyReplicationEndpoint;
import org.apache.hadoop.hbase.replication.ReplicationPeerConfig;
import org.apache.hadoop.hbase.replication.ReplicationPeerStorage;
import org.apache.hadoop.hbase.replication.ReplicationQueueStorage;
import org.apache.hadoop.hbase.replication.WALEntryFilter;
import org.apache.hadoop.hbase.testclassification.MasterTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.wal.WAL;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link ReplicationPeerManager} validates assignability of configured replication
 * endpoint and {@link WALEntryFilter} classes before initializing or instantiating them.
 */
@Tag(MasterTests.TAG)
@Tag(SmallTests.TAG)
public class TestReplicationPeerManagerPluginClassCheck {

  /** Records probe classes whose static initializers have executed. */
  static final Set<String> INITIALIZED = ConcurrentHashMap.newKeySet();

  /** Records probe classes whose constructors have executed. */
  static final Set<String> INSTANTIATED = ConcurrentHashMap.newKeySet();

  public static class NotAnEndpoint {
    static {
      INITIALIZED.add(NotAnEndpoint.class.getName());
    }

    public NotAnEndpoint() {
      INSTANTIATED.add(NotAnEndpoint.class.getName());
    }
  }

  public static class NotAFilter {
    static {
      INITIALIZED.add(NotAFilter.class.getName());
    }

    public NotAFilter() {
      INSTANTIATED.add(NotAFilter.class.getName());
    }
  }

  public static class RecordingFilter implements WALEntryFilter {
    static {
      INITIALIZED.add(RecordingFilter.class.getName());
    }

    public RecordingFilter() {
      INSTANTIATED.add(RecordingFilter.class.getName());
    }

    @Override
    public WAL.Entry filter(WAL.Entry entry) {
      return entry;
    }
  }

  private ReplicationPeerManager manager;

  @BeforeEach
  public void setUp() {
    Configuration conf = HBaseConfiguration.create();
    manager = new ReplicationPeerManager(null, null, mock(ReplicationPeerStorage.class),
      mock(ReplicationQueueStorage.class), new ConcurrentHashMap<>(), conf, "cluster-id", () -> {
      });
  }

  private static ReplicationPeerConfig configWithFilters(String filters) {
    return ReplicationPeerConfig.newBuilder()
      .setReplicationEndpointImpl(DummyReplicationEndpoint.class.getName())
      .putConfiguration(BaseReplicationEndpoint.REPLICATION_WALENTRYFILTER_CONFIG_KEY, filters)
      .build();
  }

  @Test
  public void testEndpointOfWrongTypeIsNotInitialized() {
    String name = NotAnEndpoint.class.getName();
    ReplicationPeerConfig peerConfig = ReplicationPeerConfig.newBuilder()
      .setClusterKey("localhost:2181:/hbase").setReplicationEndpointImpl(name).build();
    DoNotRetryIOException e =
      assertThrows(DoNotRetryIOException.class, () -> manager.preAddPeer("1", peerConfig));
    assertTrue(e.getMessage().contains(name), e.getMessage());
    assertFalse(INITIALIZED.contains(name), "static initializer of " + name + " ran");
    assertFalse(INSTANTIATED.contains(name), name + " was instantiated");
  }

  @Test
  public void testFilterOfWrongTypeIsNotInitializedOrInstantiated() {
    String name = NotAFilter.class.getName();
    ReplicationPeerConfig peerConfig = configWithFilters(name);
    DoNotRetryIOException e =
      assertThrows(DoNotRetryIOException.class, () -> manager.preAddPeer("1", peerConfig));
    assertTrue(e.getMessage().contains(name), e.getMessage());
    assertTrue(e.getMessage().contains(WALEntryFilter.class.getName()), e.getMessage());
    assertFalse(INITIALIZED.contains(name), "static initializer of " + name + " ran");
    assertFalse(INSTANTIATED.contains(name), name + " was instantiated");
  }

  @Test
  public void testFilterOfWrongTypeIsRejectedOnUpdate() {
    String name = NotAFilter.class.getName();
    assertThrows(DoNotRetryIOException.class,
      () -> manager.preUpdatePeerConfig("1", configWithFilters(name)));
    assertFalse(INITIALIZED.contains(name), "static initializer of " + name + " ran");
    assertFalse(INSTANTIATED.contains(name), name + " was instantiated");
  }

  @Test
  public void testMissingFilterClassIsRejected() {
    String name = "org.apache.hadoop.hbase.NoSuchWALEntryFilter";
    DoNotRetryIOException e = assertThrows(DoNotRetryIOException.class,
      () -> manager.preAddPeer("1", configWithFilters(name)));
    assertTrue(e.getMessage().contains(name), e.getMessage());
  }

  @Test
  public void testValidFilterIsStillAccepted() throws Exception {
    String name = RecordingFilter.class.getName();
    manager.preAddPeer("1", configWithFilters(name));
    assertTrue(INSTANTIATED.contains(name), name + " was not instantiated");
  }
}
