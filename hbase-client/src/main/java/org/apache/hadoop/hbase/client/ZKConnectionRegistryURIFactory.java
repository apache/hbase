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

import java.io.IOException;
import java.net.URI;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.security.User;
import org.apache.yetus.audience.InterfaceAudience;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Connection registry creator implementation for creating {@link ZKConnectionRegistry}.
 */
@InterfaceAudience.Private
public class ZKConnectionRegistryURIFactory implements ConnectionRegistryURIFactory {

  private static final Logger LOG = LoggerFactory.getLogger(ZKConnectionRegistryURIFactory.class);

  @Override
  public ConnectionRegistry create(URI uri, Configuration conf, User user) throws IOException {
    assert getScheme().equals(uri.getScheme());
    String znodeParent = getZNodeParent(uri);
    LOG.debug("connect to hbase cluster with zk quorum='{}' and parent='{}'", uri.getAuthority(),
      znodeParent);
    Configuration c = new Configuration(conf);
    c.set(HConstants.CLIENT_ZOOKEEPER_QUORUM, uri.getAuthority());
    c.set(HConstants.ZOOKEEPER_ZNODE_PARENT, znodeParent);
    return new ZKConnectionRegistry(c, user);
  }

  @Override
  public String getScheme() {
    return "hbase+zk";
  }

  @Override
  public void validate(URI uri) throws IOException {
    if (StringUtils.isBlank(uri.getAuthority())) {
      throw new IOException("no zookeeper quorum specified, uri: " + uri);
    }
    // TODO: add more check about the zookeeper quorum
    if (StringUtils.isBlank(getZNodeParent(uri))) {
      throw new IOException("no zookeeper parent path specified, uri: " + uri);
    }
  }

  /**
   * Extracts the ZooKeeper parent znode from the URI path with trailing slashes stripped, yielding
   * an empty string for a null or slash-only path, so child znode names can be appended cleanly.
   */
  private static String getZNodeParent(URI uri) {
    String path = uri.getPath();
    if (path == null) {
      return "";
    }
    return StringUtils.stripEnd(path, "/");
  }
}
