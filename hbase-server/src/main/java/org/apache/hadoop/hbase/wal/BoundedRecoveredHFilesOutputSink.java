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
package org.apache.hadoop.hbase.wal;

import static org.apache.hadoop.hbase.TableName.META_TABLE_NAME;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.MetaCellComparator;
import org.apache.hadoop.hbase.PrivateCellUtil;
import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.io.hfile.CacheConfig;
import org.apache.hadoop.hbase.io.hfile.HFileContext;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.regionserver.CellSet;
import org.apache.hadoop.hbase.regionserver.StoreFileWriter;
import org.apache.hadoop.hbase.regionserver.StoreUtils;
import org.apache.hadoop.hbase.util.Addressing;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.CommonFSUtils;
import org.apache.hadoop.hbase.util.FSUtils;
import org.apache.hadoop.hbase.wal.EntryBuffers.RegionEntryBuffer;
import org.apache.hadoop.hbase.wal.WAL.Entry;
import org.apache.yetus.audience.InterfaceAudience;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A WALSplitter sink that outputs {@link org.apache.hadoop.hbase.io.hfile.HFile}s. Runs with a
 * bounded number of HFile writers at any one time rather than let the count run up.
 * @see BoundedRecoveredEditsOutputSink for a sink implementation that writes intermediate
 *      recovered.edits files.
 */
@InterfaceAudience.Private
public class BoundedRecoveredHFilesOutputSink extends OutputSink {
  private static final Logger LOG = LoggerFactory.getLogger(BoundedRecoveredHFilesOutputSink.class);
  private static final int MAX_RENAME_RETRY_COUNT = 5;

  private final WALSplitter walSplitter;

  // Since the splitting process may create multiple output files, we need a map
  // to track the output count of each region.
  private ConcurrentMap<String, Long> regionEditsWrittenMap = new ConcurrentHashMap<>();
  // Need a counter to track the opening writers.
  private final AtomicInteger openingWritersNum = new AtomicInteger(0);

  public BoundedRecoveredHFilesOutputSink(WALSplitter walSplitter,
    WALSplitter.PipelineController controller, EntryBuffers entryBuffers, int numWriters) {
    super(controller, entryBuffers, numWriters);
    this.walSplitter = walSplitter;
  }

  @Override
  void append(RegionEntryBuffer buffer) throws IOException {
    Map<String, CellSet<ExtendedCell>> familyCells = new HashMap<>();
    Map<String, Long> familySeqIds = new HashMap<>();
    boolean isMetaTable = buffer.tableName.equals(META_TABLE_NAME);
    // First iterate all Cells to find which column families are present and to stamp Cell with
    // sequence id.
    for (WAL.Entry entry : buffer.entryBuffer) {
      long seqId = entry.getKey().getSequenceId();
      List<Cell> cells = entry.getEdit().getCells();
      for (Cell cell : cells) {
        if (CellUtil.matchingFamily(cell, WALEdit.METAFAMILY)) {
          continue;
        }
        // only ExtendedCell can set sequence id, so it is safe to cast it to ExtendedCell later.
        PrivateCellUtil.setSequenceId(cell, seqId);
        String familyName = Bytes.toString(CellUtil.cloneFamily(cell));
        // comparator need to be specified for meta
        familyCells
          .computeIfAbsent(familyName,
            key -> new CellSet<>(
              isMetaTable ? MetaCellComparator.META_COMPARATOR : CellComparatorImpl.COMPARATOR))
          .add((ExtendedCell) cell);
        familySeqIds.compute(familyName, (k, v) -> v == null ? seqId : Math.max(v, seqId));
      }
    }

    // Create a new hfile writer for each column family, write edits then close writer.
    String regionName = Bytes.toString(buffer.encodedRegionName);
    Path regionDir = FSUtils.getRegionDirFromTableDir(
      CommonFSUtils.getTableDir(walSplitter.rootDir, buffer.tableName), regionName);
    // Write to a temp directory first, then rename to recovered.hfiles/ after the writer is
    // closed. This prevents a partial hfile from being picked up by region open if the process
    // crashes mid-write. The WAL file name and worker name are included in the temp dir path to
    // isolate each splitting session, so concurrent workers splitting the same WAL won't interfere.
    String walFileName = walSplitter.getFileBeingSplit().getPath().getName();
    String workerNameComponent = getWorkerNameComponent();
    for (Map.Entry<String, CellSet<ExtendedCell>> cellsEntry : familyCells.entrySet()) {
      String familyName = cellsEntry.getKey();

      Path tempDir = WALSplitUtil.getRecoveredHFilesTmpDir(regionDir, familyName, walFileName,
        workerNameComponent);
      // The session dir is owned by this worker for this WAL; remove any leftovers from a previous
      // failed split attempt before writing fresh files.
      if (walSplitter.rootFS.exists(tempDir) && !walSplitter.rootFS.delete(tempDir, true)) {
        LOG.warn("Failed to delete stale temp dir {}", tempDir);
      }
      if (!walSplitter.rootFS.mkdirs(tempDir)) {
        throw new IOException("Failed to create temp dir for recovered hfiles: " + tempDir);
      }

      StoreFileWriter writer = createRecoveredHFileWriter(tempDir, isMetaTable);
      LOG.trace("Created {}", writer.getPath());
      openingWritersNum.incrementAndGet();
      Path tempFilePath;
      try {
        for (ExtendedCell cell : cellsEntry.getValue()) {
          writer.append(cell);
        }
        // Append the max seqid to hfile, used when recovery.
        writer.appendMetadata(familySeqIds.get(familyName), false);
        tempFilePath = writer.getPath();
      } finally {
        try {
          writer.close();
        } finally {
          openingWritersNum.decrementAndGet();
        }
      }

      // The writer is closed, so the hfile is complete. Rename it into recovered.hfiles/ only now,
      // so a crash before this point leaves the partial file in the temp dir, not the final dir.
      Path finalPath = WALSplitUtil.getCompletedRecoveredHFilePath(regionDir, familyName,
        tempFilePath.getName());
      Path finalDir = finalPath.getParent();
      try {
        boolean renamed = false;
        for (int i = 0; i < MAX_RENAME_RETRY_COUNT && !renamed; i++) {
          // The recovered.hfiles dir may have been removed concurrently by a region open that
          // already replayed an earlier split result, so (re)create it before each attempt.
          if (!walSplitter.rootFS.exists(finalDir) && !walSplitter.rootFS.mkdirs(finalDir)) {
            throw new IOException("Failed to create final dir for recovered hfiles: " + finalDir);
          }
          renamed = walSplitter.rootFS.rename(tempFilePath, finalPath);
        }
        if (!renamed) {
          throw new IOException("Failed to rename recovered hfile from " + tempFilePath + " to "
            + finalPath + " in " + MAX_RENAME_RETRY_COUNT + " retries");
        }
      } finally {
        // Delete only our own temp file, then the session dir if empty. Never delete the session
        // dir recursively here: a concurrent splitter of the same WAL may still be writing.
        if (!walSplitter.rootFS.delete(tempFilePath, false)) {
          LOG.debug("Temp recovered hfile {} already renamed or absent", tempFilePath);
        }
        if (!walSplitter.rootFS.delete(tempDir, false)) {
          LOG.debug("Temp dir {} not empty or already removed", tempDir);
        }
      }
      LOG.debug("Renamed recovered hfile {} to {}", tempFilePath, finalPath);
      regionEditsWrittenMap.compute(Bytes.toString(buffer.encodedRegionName),
        (k, v) -> v == null ? buffer.entryBuffer.size() : v + buffer.entryBuffer.size());
      splits.add(finalPath);
    }
  }

  @Override
  public List<Path> close() throws IOException {
    boolean isSuccessful = true;
    try {
      isSuccessful = finishWriterThreads();
    } finally {
      isSuccessful &= writeRemainingEntryBuffers();
    }
    return isSuccessful ? splits : null;
  }

  /**
   * Write out the remaining RegionEntryBuffers and close the writers.
   * @return true when there is no error.
   */
  private boolean writeRemainingEntryBuffers() throws IOException {
    for (EntryBuffers.RegionEntryBuffer buffer : entryBuffers.buffers.values()) {
      closeCompletionService.submit(() -> {
        append(buffer);
        return null;
      });
    }
    boolean progressFailed = false;
    try {
      for (int i = 0, n = entryBuffers.buffers.size(); i < n; i++) {
        Future<Void> future = closeCompletionService.take();
        future.get();
        if (!progressFailed && reporter != null && !reporter.progress()) {
          progressFailed = true;
        }
      }
    } catch (InterruptedException e) {
      IOException iie = new InterruptedIOException();
      iie.initCause(e);
      throw iie;
    } catch (ExecutionException e) {
      throw new IOException(e.getCause());
    } finally {
      closeThreadPool.shutdownNow();
    }
    return !progressFailed;
  }

  @Override
  public Map<String, Long> getOutputCounts() {
    return regionEditsWrittenMap;
  }

  @Override
  public int getNumberOfRecoveredRegions() {
    return regionEditsWrittenMap.size();
  }

  @Override
  int getNumOpenWriters() {
    return openingWritersNum.get();
  }

  @Override
  boolean keepRegionEvent(Entry entry) {
    return false;
  }

  private String getWorkerNameComponent() {
    if (walSplitter.rsServices == null) {
      return "";
    }
    return URLEncoder.encode(
      walSplitter.rsServices.getServerName().toShortString()
        .replace(Addressing.HOSTNAME_PORT_SEPARATOR, ServerName.SERVERNAME_SEPARATOR),
      StandardCharsets.UTF_8);
  }

  /**
   * @param outputDir the directory to write the HFile to (temp or final)
   * @return Returns a base HFile without compressions or encodings; good enough for recovery given
   *         hfile has metadata on how it was written.
   */
  private StoreFileWriter createRecoveredHFileWriter(Path outputDir, boolean isMetaTable)
    throws IOException {
    StoreFileWriter.Builder writerBuilder =
      new StoreFileWriter.Builder(walSplitter.conf, CacheConfig.DISABLED, walSplitter.rootFS)
        .withOutputDir(outputDir);
    HFileContext hFileContext =
      new HFileContextBuilder().withChecksumType(StoreUtils.getChecksumType(walSplitter.conf))
        .withBytesPerCheckSum(StoreUtils.getBytesPerChecksum(walSplitter.conf)).withCellComparator(
          isMetaTable ? MetaCellComparator.META_COMPARATOR : CellComparatorImpl.COMPARATOR)
        .build();
    return writerBuilder.withFileContext(hFileContext).build();
  }
}
