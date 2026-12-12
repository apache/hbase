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
package org.apache.hadoop.hbase.exceptions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import org.apache.hadoop.hbase.NotServingRegionException;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.ServiceException;

@SuppressWarnings("ThrowableInstanceNeverThrown")
@Tag(SmallTests.TAG)
@Tag(ClientTests.TAG)
public class TestClientExceptionsUtil {

  @Test
  public void testFindException() {
    IOException ioe = new IOException("Tesst");
    ServiceException se = new ServiceException(ioe);
    assertEquals(ioe, ClientExceptionsUtil.findException(se));
  }

  /**
   * Verify that RegionOpeningException preserves the cached region location while
   * NotServingRegionException and RegionMovedException trigger cache eviction.
   */
  @Test
  public void testMetaClearingExceptionClassification() {
    RegionOpeningException opening = new RegionOpeningException("opening");
    assertFalse(ClientExceptionsUtil.isMetaClearingException(opening));
    assertFalse(ClientExceptionsUtil.isMetaClearingException(new ServiceException(opening)));
    assertTrue(ClientExceptionsUtil.isMetaClearingException(new NotServingRegionException("nsre")));
    assertTrue(ClientExceptionsUtil.isMetaClearingException(
      new RegionMovedException(ServerName.valueOf("localhost", 16020, 1L), 1L)));
  }
}
