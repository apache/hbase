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

import static org.apache.hadoop.hbase.io.hfile.FixedFileTrailer.createComparator;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.InnerStoreCellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.MetaCellComparator;
import org.apache.hadoop.hbase.regionserver.BloomType;
import org.apache.hadoop.hbase.regionserver.HStoreFile;
import org.apache.hadoop.hbase.regionserver.StoreFileInfo;
import org.apache.hadoop.hbase.testclassification.IOTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.BloomFilterFactory;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Hash;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.HFileProtos;

/**
 * Verifies that {@link FixedFileTrailer} resolves recognized current and legacy HBase comparator
 * names and rejects unknown class names without loading or initializing them.
 */
@Tag(IOTests.TAG)
@Tag(SmallTests.TAG)
public class TestFixedFileTrailerComparatorName {

  private static final int MAX_COMPARATOR_NAME_LENGTH = 128;

  private static final int BLOOM_FILE_CELLS = 100;

  private static final AtomicInteger NOT_A_COMPARATOR_INITIALIZED = new AtomicInteger();
  private static final AtomicInteger NOT_A_COMPARATOR_CONSTRUCTED = new AtomicInteger();

  /**
   * Non-comparator class used to verify that invalid trailer comparator names are rejected without
   * triggering static initialization or instantiation.
   */
  public static final class NotAComparator {
    static {
      NOT_A_COMPARATOR_INITIALIZED.incrementAndGet();
    }

    public NotAComparator() {
      NOT_A_COMPARATOR_CONSTRUCTED.incrementAndGet();
    }
  }

  /**
   * A cell comparator that is not one of the comparators recognized in HFile metadata.
   */
  public static final class UnlistedComparator extends CellComparatorImpl {
  }

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();

  @Test
  public void testKnownComparatorNames() throws IOException {
    // Legacy 1.x comparator names
    assertEquals(InnerStoreCellComparator.class,
      createComparator("org.apache.hadoop.hbase.KeyValue$KeyComparator").getClass());
    assertEquals(MetaCellComparator.class,
      createComparator("org.apache.hadoop.hbase.KeyValue$MetaKeyComparator").getClass());
    // Current release comparator names
    assertEquals(InnerStoreCellComparator.class,
      createComparator(InnerStoreCellComparator.class.getName()).getClass());
    assertEquals(MetaCellComparator.class,
      createComparator(MetaCellComparator.class.getName()).getClass());
    assertEquals(CellComparatorImpl.class,
      createComparator(CellComparatorImpl.class.getName()).getClass());

    // Verify PB and Writable trailer round-trip normalization to canonical comparator names.
    String inner = InnerStoreCellComparator.class.getName();
    String meta = MetaCellComparator.class.getName();
    String[][] names = { { "org.apache.hadoop.hbase.KeyValue$KeyComparator", inner },
      { "org.apache.hadoop.hbase.KeyValue$MetaKeyComparator", meta },
      { "org.apache.hadoop.hbase.KeyValue$KVComparator", inner },
      { "org.apache.hadoop.hbase.KeyValue$MetaComparator", meta },
      { "org.apache.hadoop.hbase.CellComparator", inner },
      { "org.apache.hadoop.hbase.CellComparator$MetaCellComparator", meta },
      { "org.apache.hadoop.hbase.CellComparatorImpl$MetaCellComparator", meta }, { inner, inner },
      { meta, meta }, { CellComparatorImpl.class.getName(), CellComparatorImpl.class.getName() } };
    for (String[] pair : names) {
      FixedFileTrailer pb =
        deserialize(serializeAsPB(3, pair[0]), 3, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION);
      assertEquals(pair[1], pb.getComparatorClassName());
      FixedFileTrailer writable =
        deserialize(serializeAsWritable(pair[0]), 2, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM);
      assertEquals(pair[1], writable.getComparatorClassName());
    }
  }

  @Test
  public void testUnknownComparatorName() throws IOException {
    // Referencing the class literal avoids triggering static initialization.
    String name = NotAComparator.class.getName();
    IOException e = assertThrows(IOException.class, () -> createComparator(name));
    assertTrue(e.getMessage().contains(name), e.getMessage());
    e = assertThrows(IOException.class, () -> createComparator("java.lang.String"));
    assertTrue(e.getMessage().contains("java.lang.String"), e.getMessage());
    e = assertThrows(IOException.class, () -> createComparator(""));

    for (int version = HFile.MIN_FORMAT_VERSION; version <= HFile.MAX_FORMAT_VERSION; version++) {
      byte[] pbBytes = serializeAsPB(version, name);
      int v = version;
      e = assertThrows(IOException.class,
        () -> deserialize(pbBytes, v, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION));
      assertTrue(e.getMessage().contains(name), e.getMessage());
    }

    byte[] writableBytes = serializeAsWritable(name);
    e = assertThrows(IOException.class,
      () -> deserialize(writableBytes, 2, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM));
    assertTrue(e.getMessage().contains(name), e.getMessage());

    assertEquals(0, NOT_A_COMPARATOR_INITIALIZED.get());
    assertEquals(0, NOT_A_COMPARATOR_CONSTRUCTED.get());
  }

  @Test
  public void testOpenFileWithUnknownComparatorName() throws IOException {
    Configuration conf = UTIL.getConfiguration();
    FileSystem fs = FileSystem.getLocal(conf);
    Path dir = new Path(UTIL.getDataTestDir(), "testOpenFileWithUnknownComparatorName");
    Path path = new Path(dir, "hfile");
    CacheConfig cacheConf = CacheConfig.DISABLED;
    HFileContext context = new HFileContextBuilder().withBlockSize(1024).build();
    try (HFile.Writer writer = HFile.getWriterFactory(conf, cacheConf).withPath(fs, path)
      .withFileContext(context).create()) {
      for (int i = 0; i < 100; i++) {
        byte[] row = Bytes.toBytes(String.format("row%05d", i));
        writer.append(new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), row));
      }
    }
    // Confirm the unmodified HFile opens cleanly before corrupting its trailer.
    HFile.createReader(fs, path, conf).close();

    byte[] bytes;
    long fileSize = fs.getFileStatus(path).getLen();
    FixedFileTrailer trailer;
    try (FSDataInputStream in = fs.open(path)) {
      bytes = new byte[(int) fileSize];
      in.readFully(0, bytes);
      trailer = FixedFileTrailer.readFromStream(in, fileSize);
    }
    String name = NotAComparator.class.getName();
    byte[] trailerBytes =
      serializeTrailerProto(trailer.getMajorVersion(), trailer.getMinorVersion(),
        trailer.toProtobuf().toBuilder().setComparatorClassName(name).build());
    System.arraycopy(trailerBytes, 0, bytes, bytes.length - trailerBytes.length,
      trailerBytes.length);
    try (FSDataOutputStream out = fs.create(path, true)) {
      out.write(bytes);
    }

    CorruptHFileException e =
      assertThrows(CorruptHFileException.class, () -> HFile.createReader(fs, path, conf));
    Throwable cause = e;
    boolean named = false;
    while (cause != null) {
      if (cause.getMessage() != null && cause.getMessage().contains(name)) {
        named = true;
        break;
      }
      cause = cause.getCause();
    }
    assertTrue(named, "No exception in the chain names " + name);
    assertSame(IOException.class, cause.getClass());
    assertEquals(0, NOT_A_COMPARATOR_INITIALIZED.get());
    assertEquals(0, NOT_A_COMPARATOR_CONSTRUCTED.get());
    fs.delete(dir, true);
  }

  @Test
  public void testOpenStoreFileWithKnownBloomComparatorName() throws IOException {
    Path path = writeFileWithBloomFilter("testOpenStoreFileWithKnownBloomComparatorName",
      CellComparatorImpl.COMPARATOR);
    Configuration conf = UTIL.getConfiguration();
    FileSystem fs = FileSystem.getLocal(conf);
    try (HFile.Reader reader = HFile.createReader(fs, path, conf)) {
      DataInput meta = reader.getGeneralBloomFilterMetadata();
      assertNotNull(meta);
      assertNotNull(BloomFilterFactory.createFromMeta(meta, reader));
    }
    HStoreFile sf = new HStoreFile(StoreFileInfo.createStoreFileInfoForHFile(conf, fs, path, true),
      BloomType.ROWCOL, new CacheConfig(conf));
    sf.initReader();
    try {
      assertNotNull(sf.getReader().getGeneralBloomFilter());
      assertEquals(BLOOM_FILE_CELLS, sf.getReader().getEntries());
    } finally {
      sf.closeStoreFile(true);
    }
    fs.delete(path.getParent(), true);
  }

  @Test
  public void testOpenStoreFileWithUnknownBloomComparatorName() throws IOException {
    Path path = writeFileWithBloomFilter("testOpenStoreFileWithUnknownBloomComparatorName",
      new UnlistedComparator());
    String name = UnlistedComparator.class.getName();
    Configuration conf = UTIL.getConfiguration();
    FileSystem fs = FileSystem.getLocal(conf);
    // The name in the Bloom filter metadata is not accepted.
    try (HFile.Reader reader = HFile.createReader(fs, path, conf)) {
      DataInput meta = reader.getGeneralBloomFilterMetadata();
      assertNotNull(meta);
      IOException e =
        assertThrows(IOException.class, () -> BloomFilterFactory.createFromMeta(meta, reader));
      assertTrue(e.getMessage().contains(name), e.getMessage());
    }
    // The store file opens and is read without the Bloom filter.
    HStoreFile sf = new HStoreFile(StoreFileInfo.createStoreFileInfoForHFile(conf, fs, path, true),
      BloomType.ROWCOL, new CacheConfig(conf));
    sf.initReader();
    try {
      assertNull(sf.getReader().getGeneralBloomFilter());
      assertEquals(BLOOM_FILE_CELLS, sf.getReader().getEntries());
    } finally {
      sf.closeStoreFile(true);
    }
    fs.delete(path.getParent(), true);
  }

  /**
   * Writes a store file with a ROWCOL Bloom filter whose metadata names the class of the given
   * comparator.
   */
  private static Path writeFileWithBloomFilter(String testName, CellComparator bloomComparator)
    throws IOException {
    Configuration conf = UTIL.getConfiguration();
    FileSystem fs = FileSystem.getLocal(conf);
    // The file name must be a valid store file name.
    Path path = new Path(new Path(UTIL.getDataTestDir(), testName), "0123456789abcdef");
    HFileContext context = new HFileContextBuilder().withBlockSize(1024).build();
    CompoundBloomFilterWriter bloomWriter = new CompoundBloomFilterWriter(4096, 0.01f,
      Hash.MURMUR_HASH, 7, false, bloomComparator, BloomType.ROWCOL);
    try (HFile.Writer writer = HFile.getWriterFactory(conf, CacheConfig.DISABLED).withPath(fs, path)
      .withFileContext(context).create()) {
      writer.addInlineBlockWriter(bloomWriter);
      KeyValue last = null;
      for (int i = 0; i < BLOOM_FILE_CELLS; i++) {
        byte[] row = Bytes.toBytes(String.format("row%05d", i));
        last = new KeyValue(row, Bytes.toBytes("f"), Bytes.toBytes("q"), row);
        bloomWriter.append(last);
        writer.append(last);
      }
      writer.addGeneralBloomFilter(bloomWriter);
      writer.appendFileInfo(HStoreFile.BLOOM_FILTER_TYPE_KEY,
        Bytes.toBytes(BloomType.ROWCOL.toString()));
      writer.appendFileInfo(HStoreFile.LAST_BLOOM_KEY, last.getKey());
    }
    return path;
  }

  private static FixedFileTrailer deserialize(byte[] bytes, int majorVersion, int minorVersion)
    throws IOException {
    FixedFileTrailer t = new FixedFileTrailer(majorVersion, minorVersion);
    t.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));
    return t;
  }

  /** Encodes a protobuf trailer with the specified major version and comparator name. */
  private static byte[] serializeAsPB(int majorVersion, String comparatorClassName)
    throws IOException {
    FixedFileTrailer t =
      new FixedFileTrailer(majorVersion, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION);
    return serializeTrailerProto(majorVersion, HFileReaderImpl.PBUF_TRAILER_MINOR_VERSION,
      t.toProtobuf().toBuilder().setComparatorClassName(comparatorClassName).build());
  }

  /**
   * Encodes a raw trailer buffer matching {@link FixedFileTrailer#serialize(DataOutputStream)}.
   */
  private static byte[] serializeTrailerProto(int majorVersion, int minorVersion,
    HFileProtos.FileTrailerProto proto) throws IOException {
    ByteArrayOutputStream pbBytes = new ByteArrayOutputStream();
    proto.writeDelimitedTo(pbBytes);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(baos);
    BlockType.TRAILER.write(dos);
    pbBytes.writeTo(dos);
    int padding = FixedFileTrailer.getTrailerSize(majorVersion) - BlockType.MAGIC_LENGTH
      - Bytes.SIZEOF_INT - pbBytes.size();
    for (int i = 0; i < padding; i++) {
      dos.write(0);
    }
    dos.writeInt(FixedFileTrailer.materializeVersion(majorVersion, minorVersion));
    dos.flush();
    byte[] bytes = baos.toByteArray();
    assertEquals(FixedFileTrailer.getTrailerSize(majorVersion), bytes.length);
    return bytes;
  }

  /**
   * Encodes a legacy version-2 Writable trailer matching
   * {@link FixedFileTrailer#deserializeFromWritable(java.io.DataInput)}.
   */
  private static byte[] serializeAsWritable(String comparatorClassName) throws IOException {
    FixedFileTrailer fft = new FixedFileTrailer(2, HFileReaderImpl.MINOR_VERSION_NO_CHECKSUM);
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
    output.writeInt(fft.getCompressionCodec().ordinal());
    output.writeInt(fft.getNumDataIndexLevels());
    output.writeLong(fft.getFirstDataBlockOffset());
    output.writeLong(fft.getLastDataBlockOffset());
    Bytes.writeStringFixedSize(output, comparatorClassName, MAX_COMPARATOR_NAME_LENGTH);
    output
      .writeInt(FixedFileTrailer.materializeVersion(fft.getMajorVersion(), fft.getMinorVersion()));
    output.flush();
    byte[] bytes = baos.toByteArray();
    assertEquals(FixedFileTrailer.getTrailerSize(2), bytes.length);
    return bytes;
  }
}
