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
import static org.junit.jupiter.api.Assertions.assertSame;

import java.io.IOException;
import java.util.Collections;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RetriesExhaustedException;
import org.apache.hadoop.hbase.client.RetriesExhaustedWithDetailsException;
import org.apache.hadoop.hbase.testclassification.ClientTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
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

  @Test
  public void testUnwrapRetriesExhausted() {
    // One wrapper is removed, and nothing below it
    IOException inner = new IOException("inner");
    IOException remote = new DoNotRetryIOException("remote", inner);
    assertSame(remote, ClientExceptionsUtil
      .unwrapRetriesExhausted(new RetriesExhaustedException("Failed after 1 attempt", remote)));
    // Returned as is: no cause, a detailed exception, and anything else
    RetriesExhaustedException noCause = new RetriesExhaustedException("no cause");
    assertSame(noCause, ClientExceptionsUtil.unwrapRetriesExhausted(noCause));
    RetriesExhaustedWithDetailsException detailed =
      new RetriesExhaustedWithDetailsException(Collections.singletonList(remote),
        Collections.singletonList(new Put(Bytes.toBytes("row"))), Collections.singletonList(""));
    detailed.initCause(remote);
    assertSame(detailed, ClientExceptionsUtil.unwrapRetriesExhausted(detailed));
    assertSame(remote, ClientExceptionsUtil.unwrapRetriesExhausted(remote));
  }
}
