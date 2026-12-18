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
package org.apache.hadoop.hbase.io.hfile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.function.Consumer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.InnerStoreCellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import org.apache.hadoop.hbase.shaded.protobuf.generated.HFileProtos;

/**
 * Verifies validation of HFile trailer compression codec ordinals and load-on-open offsets across
 * protobuf and legacy Writable trailer formats.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestHFileTrailerOffsetsAndCodec {

  private static final HBaseTestingUtil TEST_UTIL = new HBaseTestingUtil();
  private static final int MAX_COMPARATOR_NAME_LENGTH = 128;
  private static final int[] BAD_ORDINALS = { Compression.Algorithm.values().length, -1 };

  private static Configuration conf;
  private static FileSystem fs;
  private static Path rootDir;

  @BeforeAll
  public static void setUp() throws Exception {
    conf = TEST_UTIL.getConfiguration();
    fs = TEST_UTIL.getTestFileSystem();
    rootDir = TEST_UTIL.getDataTestDir("TestHFileTrailerOffsetsAndCodec");
  }

  @Test
  public void testUnknownCompressionCodecOrdinalPB() throws IOException {
    for (int version = HFile.MIN_FORMAT_VERSION; version <= HFile.MAX_FORMAT_VERSION; version++) {
      FixedFileTrailer t =
        new FixedFileTrailer(version, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION);
      for (int ordinal : BAD_ORDINALS) {
        byte[] bytes = serializeTrailerProto(version,
          t.toProtobuf().toBuilder().setCompressionCodec(ordinal).build());
        FixedFileTrailer t2 =
          new FixedFileTrailer(version, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION);
        IOException e = assertThrows(IOException.class,
          () -> t2.deserialize(new DataInputStream(new ByteArrayInputStream(bytes))));
        assertTrue(e.getMessage().contains("Unknown compression codec ordinal " + ordinal),
          e.getMessage());
      }
    }
  }

  @Test
  public void testUnknownCompressionCodecOrdinalWritable() throws IOException {
    // Legacy Writable format applies only to v2 trailers prior to the protobuf minor version.
    int version = 2;
    FixedFileTrailer t = new FixedFileTrailer(version, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM);
    for (int ordinal : BAD_ORDINALS) {
      byte[] bytes = serializeAsWritable(t, ordinal);
      assertEquals(FixedFileTrailer.getTrailerSize(version), bytes.length);
      FixedFileTrailer t2 =
        new FixedFileTrailer(version, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM);
      IOException e = assertThrows(IOException.class,
        () -> t2.deserialize(new DataInputStream(new ByteArrayInputStream(bytes))));
      assertTrue(e.getMessage().contains("Unknown compression codec ordinal " + ordinal),
        e.getMessage());
    }
    // Valid ordinals continue to deserialize normally.
    byte[] bytes = serializeAsWritable(t, Compression.Algorithm.GZ.ordinal());
    FixedFileTrailer t3 = new FixedFileTrailer(version, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM);
    t3.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));
    assertEquals(Compression.Algorithm.GZ, t3.getCompressionCodec());
  }

  @Test
  public void testUnknownCompressionCodecOrdinalInFile(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path src = writeHFile(name, 200);
    byte[] bytes = readFully(src);
    FixedFileTrailer trailer = readTrailer(src, bytes.length);
    int ordinal = Compression.Algorithm.values().length;
    byte[] trailerBytes = serializeTrailerProto(trailer.getMajorVersion(),
      trailer.toProtobuf().toBuilder().setCompressionCodec(ordinal).build());
    System.arraycopy(trailerBytes, 0, bytes, bytes.length - trailerBytes.length,
      trailerBytes.length);
    Path path = writeFile(name + ".corrupt", bytes);
    assertCorrupt(path, "Unknown compression codec ordinal " + ordinal);
  }

  @Test
  public void testValidFilesOpen(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    for (int cells : new int[] { 0, 1, 200 }) {
      Path path = writeHFile(name + "-" + cells, cells);
      try (HFile.Reader reader = HFile.createReader(fs, path, CacheConfig.DISABLED, true, conf)) {
        assertEquals(cells, reader.getEntries());
        HFileScanner scanner = reader.getScanner(conf, false, false);
        int count = 0;
        if (scanner.seekTo()) {
          do {
            count++;
          } while (scanner.next());
        }
        assertEquals(cells, count);
      }
    }
  }

  /**
   * Verifies compatibility with pre-2.0 empty HFiles whose trailers record a load-on-open offset
   * and last data block offset of 0.
   */
  @Test
  public void testEmptyFileWithOlderTrailerOffsetsOpens(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path src = writeHFile(name, 0);
    Path path = rewriteTrailer(src, name + ".old", t -> {
      assertEquals(0, t.getLoadOnOpenDataOffset());
      t.setFirstDataBlockOffset(-1);
      t.setLastDataBlockOffset(0);
    });
    try (HFile.Reader reader = HFile.createReader(fs, path, CacheConfig.DISABLED, true, conf)) {
      assertEquals(0, reader.getEntries());
      HFileScanner scanner = reader.getScanner(conf, false, false);
      assertFalse(scanner.seekTo());
    }
  }

  @Test
  public void testLoadOnOpenOffsetPastEndOfFile(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path path = rewriteTrailer(writeHFile(name, 200), name + ".corrupt",
      t -> t.setLoadOnOpenOffset(Long.MAX_VALUE / 2));
    assertCorrupt(path, "Invalid load-on-open offset " + (Long.MAX_VALUE / 2));
  }

  @Test
  public void testLoadOnOpenOffsetAtTrailer(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path src = writeHFile(name, 200);
    long trailerOffset =
      fs.getFileStatus(src).getLen() - FixedFileTrailer.getTrailerSize(HFile.MAX_FORMAT_VERSION);
    Path path = rewriteTrailer(src, name + ".corrupt", t -> t.setLoadOnOpenOffset(trailerOffset));
    assertCorrupt(path, "Invalid load-on-open offset " + trailerOffset);
  }

  @Test
  public void testNegativeLoadOnOpenOffset(TestInfo testInfo) throws IOException {
    String name = testInfo.getTestMethod().get().getName();
    Path path =
      rewriteTrailer(writeHFile(name, 200), name + ".corrupt", t -> t.setLoadOnOpenOffset(-100));
    assertCorrupt(path, "Invalid load-on-open offset -100");
  }

  private static void assertCorrupt(Path path, String expected) {
    CorruptHFileException e = assertThrows(CorruptHFileException.class,
      () -> HFile.createReader(fs, path, CacheConfig.DISABLED, true, conf).close());
    StringBuilder messages = new StringBuilder();
    for (Throwable t = e; t != null; t = t.getCause()) {
      messages.append(t).append('\n');
    }
    assertTrue(messages.toString().contains(expected), messages.toString());
  }

  private static Path writeHFile(String name, int cells) throws IOException {
    Path path = new Path(rootDir, name);
    HFileContext context = new HFileContextBuilder().withBlockSize(1024).build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, CacheConfig.DISABLED).withPath(fs, path)
      .withFileContext(context).create()) {
      for (int i = 0; i < cells; i++) {
        byte[] row = Bytes.toBytes(String.format("row-%05d", i));
        writer.append(new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), row));
      }
    }
    return path;
  }

  private static Path rewriteTrailer(Path src, String name, Consumer<FixedFileTrailer> change)
    throws IOException {
    byte[] bytes = readFully(src);
    FixedFileTrailer trailer = readTrailer(src, bytes.length);
    change.accept(trailer);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(baos);
    trailer.serialize(out);
    out.flush();
    byte[] trailerBytes = baos.toByteArray();
    System.arraycopy(trailerBytes, 0, bytes, bytes.length - trailerBytes.length,
      trailerBytes.length);
    return writeFile(name, bytes);
  }

  private static FixedFileTrailer readTrailer(Path path, long length) throws IOException {
    try (FSDataInputStream in = fs.open(path)) {
      return FixedFileTrailer.readFromStream(in, length);
    }
  }

  private static byte[] readFully(Path path) throws IOException {
    byte[] bytes = new byte[(int) fs.getFileStatus(path).getLen()];
    try (FSDataInputStream in = fs.open(path)) {
      in.readFully(0, bytes);
    }
    return bytes;
  }

  private static Path writeFile(String name, byte[] bytes) throws IOException {
    Path path = new Path(rootDir, name);
    try (FSDataOutputStream out = fs.create(path, true)) {
      out.write(bytes);
    }
    return path;
  }

  /**
   * Encodes a raw protobuf trailer buffer matching
   * {@link FixedFileTrailer#serialize(DataOutputStream)}.
   */
  private static byte[] serializeTrailerProto(int version, HFileProtos.FileTrailerProto proto)
    throws IOException {
    ByteArrayOutputStream pbBytes = new ByteArrayOutputStream();
    proto.writeDelimitedTo(pbBytes);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    BlockType.TRAILER.write(dos);
    pbBytes.writeTo(dos);
    int padding = FixedFileTrailer.getTrailerSize(version) - BlockType.MAGIC_LENGTH
      - Bytes.SIZEOF_INT - pbBytes.size();
    for (int i = 0; i < padding; i++) {
      dos.write(0);
    }
    dos.writeInt(
      FixedFileTrailer.materializeVersion(version, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION));
    dos.flush();
    byte[] bytes = baos.toByteArray();
    assertEquals(FixedFileTrailer.getTrailerSize(version), bytes.length);
    return bytes;
  }

  /**
   * Encodes a legacy version-2 Writable trailer with the specified compression codec ordinal.
   */
  private static byte[] serializeAsWritable(FixedFileTrailer fft, int compressionCodecOrdinal)
    throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream output = new DataOutputStream(baos);
    BlockType.TRAILER.write(output);
    output.writeLong(fft.getFileInfoOffset());
    output.writeLong(fft.getLoadOnOpenDataOffset());
    output.writeInt(fft.getDataIndexCount());
    output.writeLong(fft.getUncompressedDataIndexSize());
    output.writeInt(fft.getMetaIndexCount());
    output.writeLong(fft.getTotalUncompressedBytes());
    output.writeLong(fft.getEntryCount());
    output.writeInt(compressionCodecOrdinal);
    output.writeInt(fft.getNumDataIndexLevels());
    output.writeLong(fft.getFirstDataBlockOffset());
    output.writeLong(fft.getLastDataBlockOffset());
    Bytes.writeStringFixedSize(output, InnerStoreCellComparator.class.getName(),
      MAX_COMPARATOR_NAME_LENGTH);
    output
      .writeInt(FixedFileTrailer.materializeVersion(fft.getMajorVersion(), fft.getMinorVersion()));
    output.flush();
    return baos.toByteArray();
  }
}
