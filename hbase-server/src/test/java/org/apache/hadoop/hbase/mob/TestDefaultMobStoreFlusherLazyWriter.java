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
package org.apache.hadoop.hbase.mob;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseParameterizedTestTemplate;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TagUtil;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.io.compress.Compression;
import org.apache.hadoop.hbase.monitoring.MonitoredTask;
import org.apache.hadoop.hbase.regionserver.HMobStore;
import org.apache.hadoop.hbase.regionserver.InternalScanner;
import org.apache.hadoop.hbase.regionserver.MemStoreSnapshot;
import org.apache.hadoop.hbase.regionserver.ScannerContext;
import org.apache.hadoop.hbase.regionserver.StoreEngine;
import org.apache.hadoop.hbase.regionserver.StoreFileWriter;
import org.apache.hadoop.hbase.regionserver.TimeRangeTracker;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.provider.Arguments;
import org.mockito.ArgumentCaptor;

@Tag(SmallTests.TAG)
@HBaseParameterizedTestTemplate(name = "{index}: writeToTmp={0}")
public class TestDefaultMobStoreFlusherLazyWriter {
  private final boolean writeToTmp;

  public TestDefaultMobStoreFlusherLazyWriter(boolean writeToTmp) {
    this.writeToTmp = writeToTmp;
  }

  public static Stream<Arguments> parameters() {
    return Stream.of(false, true).map(Arguments::of);
  }

  @TestTemplate
  public void testFlushWithoutMobCellsDoesNotCreateMobWriter() throws Exception {
    HMobStore store = newStore();
    IOException creationFailure = new IOException("MOB writer creation should not be needed");
    when(store.createWriterInTmp(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean())).thenThrow(creationFailure);
    when(store.createWriter(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean(), any())).thenThrow(creationFailure);

    ExtendedCell small = cell("a", "ab");
    ExtendedCell atThreshold = cell("b", "abc");
    ExtendedCell reference =
      MobUtils.createMobRefCell(cell("c", "abcd"), Bytes.toBytes("existing-mob-file"),
        TagUtil.fromList(Collections.singletonList(MobConstants.MOB_REF_TAG)));
    ExtendedCell delete = new KeyValue(Bytes.toBytes("d"), Bytes.toBytes("family"),
      Bytes.toBytes("q"), 1L, KeyValue.Type.Delete, Bytes.toBytes("abcd"));
    StoreFileWriter writer = mock(StoreFileWriter.class);

    new DefaultMobStoreFlusher(configuration(), store).performMobFlush(snapshot(), 1L,
      scanner(small, atThreshold, reference, delete), writer, mock(MonitoredTask.class), null,
      path -> {
      });

    verify(writer).append(small);
    verify(writer).append(atThreshold);
    verify(writer).append(reference);
    verify(writer).append(delete);
  }

  @TestTemplate
  public void testScannerFailureBeforeMobWriterCreation() throws Exception {
    HMobStore store = newStore();
    IOException creationFailure = new IOException("MOB writer creation should not be needed");
    when(store.createWriterInTmp(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean())).thenThrow(creationFailure);
    when(store.createWriter(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean(), any())).thenThrow(creationFailure);
    IOException failure = new IOException("scanner failure");
    InternalScanner scanner = new InternalScanner() {
      @Override
      public boolean next(List<Cell> result, ScannerContext context)
        throws IOException {
        throw failure;
      }

      @Override
      public void close() {
      }
    };

    IOException actual = assertThrows(IOException.class,
      () -> new DefaultMobStoreFlusher(configuration(), store).performMobFlush(snapshot(), 1L,
        scanner, mock(StoreFileWriter.class), mock(MonitoredTask.class), null, path -> {
        }));
    assertSame(failure, actual);
  }

  @TestTemplate
  public void testMixedCellsUseOneMobWriter() throws Exception {
    HMobStore store = newStore();
    StoreFileWriter mobWriter = mobWriter(store);
    StoreFileWriter writer = mock(StoreFileWriter.class);
    ExtendedCell small = cell("a", "abc");
    ExtendedCell large1 = cell("b", "abcd");
    ExtendedCell large2 = cell("c", "abcde");

    new DefaultMobStoreFlusher(configuration(), store).performMobFlush(snapshot(), 1L,
      scanner(small, large1, large2), writer, mock(MonitoredTask.class), null, path -> {
      });

    verify(mobWriter).append(large1);
    verify(mobWriter).append(large2);
    verify(mobWriter).appendMetadata(1L, false, 2L);
    verify(mobWriter).close();
    verify(store).commitFile(any(Path.class), any(Path.class));
    if (writeToTmp) {
      verify(store, times(1)).createWriterInTmp(any(Date.class), anyLong(),
        any(Compression.Algorithm.class), any(byte[].class), anyBoolean());
    } else {
      verify(store, times(1)).createWriter(any(Date.class), anyLong(),
        any(Compression.Algorithm.class), any(byte[].class), anyBoolean(), any());
    }
    ArgumentCaptor<ExtendedCell> written = ArgumentCaptor.forClass(ExtendedCell.class);
    verify(writer, times(3)).append(written.capture());
    assertSame(small, written.getAllValues().get(0));
    for (ExtendedCell reference : written.getAllValues().subList(1, 3)) {
      assertTrue(MobUtils.isMobReferenceCell(reference));
      assertEquals("mob-file", MobUtils.getMobFileName(reference));
    }
  }

  @TestTemplate
  public void testMobWriterClosedOnAppendFailure() throws Exception {
    HMobStore store = newStore();
    StoreFileWriter mobWriter = mobWriter(store);
    ExtendedCell large = cell("a", "abcd");
    IOException failure = new IOException("MOB append failure");
    doThrow(failure).when(mobWriter).append(large);

    IOException actual = assertThrows(IOException.class,
      () -> new DefaultMobStoreFlusher(configuration(), store).performMobFlush(snapshot(), 1L,
        scanner(large), mock(StoreFileWriter.class), mock(MonitoredTask.class), null, path -> {
        }));

    assertSame(failure, actual);
    verify(mobWriter).close();
  }

  @TestTemplate
  public void testMobWriterCreationFailureIsPropagated() throws Exception {
    HMobStore store = newStore();
    IOException failure = new IOException("MOB writer creation failure");
    when(store.createWriterInTmp(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean())).thenThrow(failure);
    when(store.createWriter(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean(), any())).thenThrow(failure);

    IOException actual = assertThrows(IOException.class,
      () -> new DefaultMobStoreFlusher(configuration(), store).performMobFlush(snapshot(), 1L,
        scanner(cell("a", "abcd")), mock(StoreFileWriter.class), mock(MonitoredTask.class), null,
        path -> {
        }));

    assertSame(failure, actual);
  }

  private StoreFileWriter mobWriter(HMobStore store) throws IOException {
    StoreFileWriter writer = mock(StoreFileWriter.class);
    when(writer.getPath()).thenReturn(new Path("mob-file"));
    when(store.getRefCellTags())
      .thenReturn(TagUtil.fromList(Collections.singletonList(MobConstants.MOB_REF_TAG)));
    when(store.createWriterInTmp(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean())).thenReturn(writer);
    when(store.createWriter(any(Date.class), anyLong(), any(Compression.Algorithm.class),
      any(byte[].class), anyBoolean(), any())).thenReturn(writer);
    return writer;
  }

  private InternalScanner scanner(ExtendedCell... cells) {
    return new InternalScanner() {
      @Override
      public boolean next(List<Cell> result, ScannerContext context) {
        Collections.addAll(result, cells);
        return false;
      }

      @Override
      public void close() {
      }
    };
  }

  private HMobStore newStore() throws IOException {
    HMobStore store = mock(HMobStore.class);
    ColumnFamilyDescriptor family = mock(ColumnFamilyDescriptor.class);
    FileSystem fs = mock(FileSystem.class);
    RegionInfo region = mock(RegionInfo.class);
    StoreEngine<?, ?, ?, ?> engine = mock(StoreEngine.class);
    when(store.getColumnFamilyDescriptor()).thenReturn(family);
    when(family.getMobThreshold()).thenReturn(3L);
    when(family.getCompressionType()).thenReturn(Compression.Algorithm.NONE);
    when(store.getTableName()).thenReturn(TableName.valueOf("test"));
    when(store.getColumnFamilyName()).thenReturn("family");
    when(store.getFileSystem()).thenReturn(fs);
    when(fs.exists(any())).thenReturn(true);
    when(store.getRegionInfo()).thenReturn(region);
    when(region.getStartKey()).thenReturn(HConstants.EMPTY_START_ROW);
    doReturn(engine).when(store).getStoreEngine();
    when(engine.requireWritingToTmpDirFirst()).thenReturn(writeToTmp);
    return store;
  }

  private Configuration configuration() {
    Configuration conf = new Configuration(false);
    conf.set(HConstants.HBASE_DIR, "file:/hbase");
    return conf;
  }

  private MemStoreSnapshot snapshot() {
    MemStoreSnapshot snapshot = mock(MemStoreSnapshot.class);
    when(snapshot.getCellsCount()).thenReturn(2);
    when(snapshot.getTimeRangeTracker())
      .thenReturn(TimeRangeTracker.create(TimeRangeTracker.Type.NON_SYNC, 1, 1));
    return snapshot;
  }

  private ExtendedCell cell(String row, String value) {
    return new KeyValue(Bytes.toBytes(row), Bytes.toBytes("family"), Bytes.toBytes("q"),
      Bytes.toBytes(value));
  }
}
