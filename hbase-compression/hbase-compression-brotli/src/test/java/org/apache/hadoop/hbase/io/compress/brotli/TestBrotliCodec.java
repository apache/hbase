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
package org.apache.hadoop.hbase.io.compress.brotli;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.apache.hadoop.hbase.io.compress.CompressionTestBase;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.io.IOUtils;
import org.apache.hadoop.io.compress.CompressionInputStream;
import org.apache.hadoop.io.compress.CompressionOutputStream;
import org.apache.hadoop.io.compress.Compressor;
import org.apache.hadoop.io.compress.Decompressor;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(SmallTests.TAG)
public class TestBrotliCodec extends CompressionTestBase {

  @Test
  public void testBrotliCodecSmall() throws Exception {
    codecSmallTest(new BrotliCodec());
  }

  @Test
  public void testBrotliCodecSmallOutputBuffer() throws Exception {
    codecSmallOutputBufferTest(new BrotliCodec());
  }

  @Test
  public void testBrotliCodecLarge() throws Exception {
    codecLargeTest(new BrotliCodec(), 1.1); // poor compressability
    codecLargeTest(new BrotliCodec(), 2);
    codecLargeTest(new BrotliCodec(), 10); // very high compressability
  }

  @Test
  public void testBrotliCodecVeryLarge() throws Exception {
    codecVeryLargeTest(new BrotliCodec(), 3); // like text
  }

  @Test
  public void testTruncatedInputThrowsIOException() throws Exception {
    BrotliCodec codec = new BrotliCodec();
    byte[] compressed = compressRaw(codec, testData());
    Decompressor decompressor = codec.createDecompressor();
    decompressor.setInput(compressed, 0, compressed.length / 2);
    byte[] out = new byte[64 * 1024];
    assertThrows(IOException.class, () -> decompressor.decompress(out, 0, out.length));
  }

  @Test
  public void testCorruptBlockThrowsIOException() throws Exception {
    BrotliCodec codec = new BrotliCodec();
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (CompressionOutputStream out = codec.createOutputStream(baos)) {
      out.write(testData());
    }
    byte[] stream = baos.toByteArray();
    // Block framing is a 4 byte uncompressed length then a 4 byte compressed length. Keep the
    // framing intact and damage the Brotli payload, as a bad HFile block would look.
    for (int i = 8 + (stream.length - 8) / 2; i < stream.length; i++) {
      stream[i] = 0;
    }
    byte[] out = new byte[64 * 1024];
    assertThrows(IOException.class, () -> {
      try (CompressionInputStream in =
        codec.createInputStream(new ByteArrayInputStream(stream), codec.createDecompressor())) {
        IOUtils.readFully(in, out, 0, out.length);
      }
    });
  }

  private static byte[] testData() {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; sb.length() < 64 * 1024; i++) {
      sb.append("row-").append(i).append(" family:qualifier value-").append(i * 31).append('\n');
    }
    return sb.substring(0, 64 * 1024).getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] compressRaw(BrotliCodec codec, byte[] data) throws IOException {
    Compressor compressor = codec.createCompressor();
    compressor.setInput(data, 0, data.length);
    compressor.finish();
    byte[] buf = new byte[data.length * 2];
    int len = 0;
    while (!compressor.finished()) {
      len += compressor.compress(buf, len, buf.length - len);
    }
    return Arrays.copyOf(buf, len);
  }
}
