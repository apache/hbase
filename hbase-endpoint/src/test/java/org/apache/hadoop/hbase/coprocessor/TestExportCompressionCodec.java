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
package org.apache.hadoop.hbase.coprocessor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.DoNotRetryIOException;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.testclassification.CoprocessorTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.io.compress.DefaultCodec;
import org.apache.hadoop.io.compress.GzipCodec;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.ClientProtos;
import org.apache.hadoop.hbase.shaded.protobuf.generated.ExportProtos;

/**
 * Verifies that Export validates requested compression codec classes before initialization and
 * rejects unknown or incompatible classes without retries.
 */
@Tag(SmallTests.TAG)
@Tag(CoprocessorTests.TAG)
public class TestExportCompressionCodec {

  static volatile boolean notACodecInitialized = false;

  /** Non-CompressionCodec class used to verify rejection prior to static initialization. */
  public static class NotACodec {
    static {
      notACodecInitialized = true;
    }
  }

  private static ExportProtos.ExportRequest request(String codec) {
    ExportProtos.ExportRequest.Builder builder = ExportProtos.ExportRequest.newBuilder()
      .setScan(ClientProtos.Scan.getDefaultInstance()).setOutputPath("/unused").setCompressed(true);
    if (codec != null) {
      builder.setCompressCodec(codec);
    }
    return builder.build();
  }

  @Test
  public void testCodecOfOtherClassIsNotInitialized() {
    Configuration conf = HBaseConfiguration.create();
    assertThrows(DoNotRetryIOException.class,
      () -> Export.getCompressionCodec(conf, request(NotACodec.class.getName())));
    assertFalse(notACodecInitialized, "The endpoint must not initialize the class");
  }

  @Test
  public void testUnknownCodecIsNotRetried() {
    Configuration conf = HBaseConfiguration.create();
    assertThrows(DoNotRetryIOException.class,
      () -> Export.getCompressionCodec(conf, request("org.example.NoSuchCodec")));
  }

  @Test
  public void testValidCodecs() throws Exception {
    Configuration conf = HBaseConfiguration.create();
    assertEquals(GzipCodec.class,
      Export.getCompressionCodec(conf, request(GzipCodec.class.getName())).getClass());
    assertEquals(DefaultCodec.class, Export.getCompressionCodec(conf, request(null)).getClass());
  }
}
