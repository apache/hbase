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
package org.apache.hadoop.hbase.regionserver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.CellComparatorImpl;
import org.apache.hadoop.hbase.ExtendedCell;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.HBaseTestingUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.MemoryCompactionPolicy;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptor;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.io.hfile.BlockCompressedSizePredicator;
import org.apache.hadoop.hbase.io.hfile.HFile;
import org.apache.hadoop.hbase.io.hfile.HFileContextBuilder;
import org.apache.hadoop.hbase.io.hfile.PreviousBlockCompressionRatePredicator;
import org.apache.hadoop.hbase.mob.DefaultMobStoreCompactor;
import org.apache.hadoop.hbase.mob.MobStoreEngine;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionConfiguration;
import org.apache.hadoop.hbase.regionserver.compactions.CompactionWindowFactory;
import org.apache.hadoop.hbase.regionserver.compactions.Compactor;
import org.apache.hadoop.hbase.regionserver.compactions.CustomCellTieringValueProvider;
import org.apache.hadoop.hbase.regionserver.compactions.CustomTieredCompactor;
import org.apache.hadoop.hbase.regionserver.compactions.DateTieredCompactionPolicy;
import org.apache.hadoop.hbase.regionserver.compactions.DateTieredCompactor;
import org.apache.hadoop.hbase.regionserver.compactions.RatioBasedCompactionPolicy;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTracker;
import org.apache.hadoop.hbase.regionserver.storefiletracker.StoreFileTrackerFactory;
import org.apache.hadoop.hbase.regionserver.throttle.CompactionThroughputControllerFactory;
import org.apache.hadoop.hbase.regionserver.throttle.PressureAwareCompactionThroughputController;
import org.apache.hadoop.hbase.testclassification.MediumTests;
import org.apache.hadoop.hbase.testclassification.RegionServerTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * Verifies that region and store extension points validate pluggable class assignability before
 * static initialization or construction, using incompatible probe classes to detect premature
 * initialization while ensuring valid implementations still load.
 */
@Tag(RegionServerTests.TAG)
@Tag(MediumTests.TAG)
public class TestPluggableClassTypeCheck {

  private static final HBaseTestingUtil UTIL = new HBaseTestingUtil();
  private static final byte[] FAMILY = Bytes.toBytes("f");

  /** Probe classes whose static initializer executed. */
  static final Set<String> INITIALIZED = ConcurrentHashMap.newKeySet();
  /** Probe classes whose constructor executed. */
  static final Set<String> CONSTRUCTED = ConcurrentHashMap.newKeySet();

  public static class MemStoreLABProbe {
    static {
      INITIALIZED.add(MemStoreLABProbe.class.getName());
    }

    public MemStoreLABProbe(Configuration conf) {
      CONSTRUCTED.add(MemStoreLABProbe.class.getName());
    }
  }

  public static class StoreEngineProbe {
    static {
      INITIALIZED.add(StoreEngineProbe.class.getName());
    }

    public StoreEngineProbe() {
      CONSTRUCTED.add(StoreEngineProbe.class.getName());
    }
  }

  public static class CompactorProbe {
    static {
      INITIALIZED.add(CompactorProbe.class.getName());
    }

    public CompactorProbe(Configuration conf, HStore store) {
      CONSTRUCTED.add(CompactorProbe.class.getName());
    }
  }

  public static class MobCompactorProbe {
    static {
      INITIALIZED.add(MobCompactorProbe.class.getName());
    }

    public MobCompactorProbe(Configuration conf, HStore store) {
      CONSTRUCTED.add(MobCompactorProbe.class.getName());
    }
  }

  public static class CompactionPolicyProbe {
    static {
      INITIALIZED.add(CompactionPolicyProbe.class.getName());
    }

    public CompactionPolicyProbe(Configuration conf, StoreConfigInformation info) {
      CONSTRUCTED.add(CompactionPolicyProbe.class.getName());
    }
  }

  public static class DateTieredPolicyProbe {
    static {
      INITIALIZED.add(DateTieredPolicyProbe.class.getName());
    }

    public DateTieredPolicyProbe(Configuration conf, StoreConfigInformation info) {
      CONSTRUCTED.add(DateTieredPolicyProbe.class.getName());
    }
  }

  public static class StoreFlusherProbe {
    static {
      INITIALIZED.add(StoreFlusherProbe.class.getName());
    }

    public StoreFlusherProbe(Configuration conf, HStore store) {
      CONSTRUCTED.add(StoreFlusherProbe.class.getName());
    }
  }

  public static class WindowPolicyProbe {
    static {
      INITIALIZED.add(WindowPolicyProbe.class.getName());
    }

    public WindowPolicyProbe(Configuration conf, StoreConfigInformation info) {
      CONSTRUCTED.add(WindowPolicyProbe.class.getName());
    }
  }

  public static class WindowFactoryProbe {
    static {
      INITIALIZED.add(WindowFactoryProbe.class.getName());
    }

    public WindowFactoryProbe(CompactionConfiguration comConf) {
      CONSTRUCTED.add(WindowFactoryProbe.class.getName());
    }
  }

  public static class TieringValueProviderProbe {
    static {
      INITIALIZED.add(TieringValueProviderProbe.class.getName());
    }

    public TieringValueProviderProbe() {
      CONSTRUCTED.add(TieringValueProviderProbe.class.getName());
    }
  }

  public static class SplitPolicyProbe {
    static {
      INITIALIZED.add(SplitPolicyProbe.class.getName());
    }

    public SplitPolicyProbe() {
      CONSTRUCTED.add(SplitPolicyProbe.class.getName());
    }
  }

  public static class FlushPolicyProbe {
    static {
      INITIALIZED.add(FlushPolicyProbe.class.getName());
    }

    public FlushPolicyProbe() {
      CONSTRUCTED.add(FlushPolicyProbe.class.getName());
    }
  }

  public static class ThroughputControllerProbe {
    static {
      INITIALIZED.add(ThroughputControllerProbe.class.getName());
    }

    public ThroughputControllerProbe() {
      CONSTRUCTED.add(ThroughputControllerProbe.class.getName());
    }
  }

  public static class TrackerProbe {
    static {
      INITIALIZED.add(TrackerProbe.class.getName());
    }

    public TrackerProbe() {
      CONSTRUCTED.add(TrackerProbe.class.getName());
    }
  }

  public static class MigrationTrackerProbe {
    static {
      INITIALIZED.add(MigrationTrackerProbe.class.getName());
    }

    public MigrationTrackerProbe(Configuration conf, boolean isPrimaryReplica, StoreContext ctx) {
      CONSTRUCTED.add(MigrationTrackerProbe.class.getName());
    }
  }

  public static class PredicatorProbe {
    static {
      INITIALIZED.add(PredicatorProbe.class.getName());
    }

    public PredicatorProbe() {
      CONSTRUCTED.add(PredicatorProbe.class.getName());
    }
  }

  public static class MemStoreProbe {
    static {
      INITIALIZED.add(MemStoreProbe.class.getName());
    }

    public MemStoreProbe(Configuration conf, CellComparator c,
      RegionServicesForStores regionServices) {
      CONSTRUCTED.add(MemStoreProbe.class.getName());
    }
  }

  public static class CompactingMemStoreProbe {
    static {
      INITIALIZED.add(CompactingMemStoreProbe.class.getName());
    }

    public CompactingMemStoreProbe(Configuration conf, CellComparator c, HStore store,
      RegionServicesForStores regionServices, MemoryCompactionPolicy compactionPolicy) {
      CONSTRUCTED.add(CompactingMemStoreProbe.class.getName());
    }
  }

  /** Valid {@link MemStore} implementation for testing {@link HStore#MEMSTORE_CLASS_NAME}. */
  public static class TestMemStore extends DefaultMemStore {
    public TestMemStore(Configuration conf, CellComparator c,
      RegionServicesForStores regionServices) {
      super(conf, c, regionServices);
    }
  }

  /** Valid {@link CustomTieredCompactor.TieringValueProvider} implementation. */
  public static class TestTieringValueProvider
    implements CustomTieredCompactor.TieringValueProvider {
    @Override
    public void init(Configuration conf) {
    }

    @Override
    public long getTieringValue(ExtendedCell cell) {
      return Long.MAX_VALUE;
    }
  }

  /** Exposes compactor creation on {@link MobStoreEngine} for direct testing. */
  static class TestMobStoreEngine extends MobStoreEngine {
    Compactor<?> createCompactorForTest(Configuration conf, HStore store) throws IOException {
      createCompactor(conf, store);
      return getCompactor();
    }
  }

  @AfterAll
  public static void tearDown() {
    UTIL.cleanupTestDir();
  }

  private static void assertNotRun(Class<?> probe) {
    assertFalse(INITIALIZED.contains(probe.getName()),
      "static initializer of " + probe.getName() + " ran");
    assertFalse(CONSTRUCTED.contains(probe.getName()),
      "constructor of " + probe.getName() + " ran");
  }

  /**
   * Verifies that the root cause is an {@link IllegalArgumentException} naming the configuration
   * key, offending class, and expected type.
   */
  private static void assertTypeError(Throwable t, String key, Class<?> probe, Class<?> expected) {
    Throwable cause = t;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertInstanceOf(IllegalArgumentException.class, cause, () -> "unexpected cause " + t);
    String message = cause.getMessage();
    assertTrue(message.contains(key), message);
    assertTrue(message.contains(probe.getName()), message);
    assertTrue(message.contains(expected.getName()), message);
  }

  private static <T extends HStore> T mockStore(Class<T> storeClass, Configuration conf) {
    HRegion region = Mockito.mock(HRegion.class);
    T store = Mockito.mock(storeClass);
    store.conf = conf;
    Mockito.when(store.getRegionInfo()).thenReturn(RegionInfoBuilder.FIRST_META_REGIONINFO);
    Mockito.when(store.getHRegion()).thenReturn(region);
    return store;
  }

  private static HStore mockStore(Configuration conf) {
    return mockStore(HStore.class, conf);
  }

  private static HMobStore mockMobStore(Configuration conf) {
    HMobStore store = mockStore(HMobStore.class, conf);
    ColumnFamilyDescriptor family =
      ColumnFamilyDescriptorBuilder.newBuilder(FAMILY).setMobEnabled(true).build();
    Mockito.when(store.getColumnFamilyDescriptor()).thenReturn(family);
    return store;
  }

  private static StoreEngine<?, ?, ?, ?> createStoreEngine(Configuration conf) throws IOException {
    return StoreEngine.create(mockStore(conf), conf, CellComparatorImpl.COMPARATOR);
  }

  @Test
  public void testMemStoreLAB() {
    Configuration conf = HBaseConfiguration.create();
    conf.setBoolean(MemStoreLAB.USEMSLAB_KEY, true);
    conf.set(MemStoreLAB.MSLAB_CLASS_NAME, MemStoreLABProbe.class.getName());
    IllegalArgumentException e =
      assertThrows(IllegalArgumentException.class, () -> MemStoreLAB.newInstance(conf));
    assertTypeError(e, MemStoreLAB.MSLAB_CLASS_NAME, MemStoreLABProbe.class, MemStoreLAB.class);
    assertNotRun(MemStoreLABProbe.class);
  }

  @Test
  public void testStoreEngine() {
    Configuration conf = HBaseConfiguration.create();
    conf.set(StoreEngine.STORE_ENGINE_CLASS_KEY, StoreEngineProbe.class.getName());
    IOException e = assertThrows(IOException.class, () -> createStoreEngine(conf));
    assertTypeError(e, StoreEngine.STORE_ENGINE_CLASS_KEY, StoreEngineProbe.class,
      StoreEngine.class);
    assertNotRun(StoreEngineProbe.class);
  }

  @Test
  public void testDefaultStoreEngineComponents() {
    Configuration conf = HBaseConfiguration.create();
    conf.set(DefaultStoreEngine.DEFAULT_COMPACTOR_CLASS_KEY, CompactorProbe.class.getName());
    IOException e = assertThrows(IOException.class, () -> createStoreEngine(conf));
    assertTypeError(e, DefaultStoreEngine.DEFAULT_COMPACTOR_CLASS_KEY, CompactorProbe.class,
      Compactor.class);
    assertNotRun(CompactorProbe.class);

    Configuration conf2 = HBaseConfiguration.create();
    conf2.set(DefaultStoreEngine.DEFAULT_COMPACTION_POLICY_CLASS_KEY,
      CompactionPolicyProbe.class.getName());
    e = assertThrows(IOException.class, () -> createStoreEngine(conf2));
    assertTypeError(e, DefaultStoreEngine.DEFAULT_COMPACTION_POLICY_CLASS_KEY,
      CompactionPolicyProbe.class, RatioBasedCompactionPolicy.class);
    assertNotRun(CompactionPolicyProbe.class);

    Configuration conf3 = HBaseConfiguration.create();
    conf3.set(DefaultStoreEngine.DEFAULT_STORE_FLUSHER_CLASS_KEY,
      StoreFlusherProbe.class.getName());
    e = assertThrows(IOException.class, () -> createStoreEngine(conf3));
    assertTypeError(e, DefaultStoreEngine.DEFAULT_STORE_FLUSHER_CLASS_KEY, StoreFlusherProbe.class,
      StoreFlusher.class);
    assertNotRun(StoreFlusherProbe.class);
  }

  @Test
  public void testDefaultStoreEngineAcceptsAnyCompactor() throws IOException {
    // DefaultStoreEngine only requires the base Compactor type during creation, not
    // DefaultCompactor specifically.
    Configuration conf = HBaseConfiguration.create();
    conf.set(DefaultStoreEngine.DEFAULT_COMPACTOR_CLASS_KEY, DateTieredCompactor.class.getName());
    StoreEngine<?, ?, ?, ?> se = createStoreEngine(conf);
    assertInstanceOf(DefaultStoreEngine.class, se);
    assertInstanceOf(DateTieredCompactor.class, se.getCompactor());
  }

  @Test
  public void testMobStoreEngineCompactor() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.set(MobStoreEngine.MOB_COMPACTOR_CLASS_KEY, MobCompactorProbe.class.getName());
    IOException e = assertThrows(IOException.class,
      () -> new TestMobStoreEngine().createCompactorForTest(conf, mockMobStore(conf)));
    assertTypeError(e, MobStoreEngine.MOB_COMPACTOR_CLASS_KEY, MobCompactorProbe.class,
      Compactor.class);
    assertNotRun(MobCompactorProbe.class);

    Configuration conf2 = HBaseConfiguration.create();
    assertInstanceOf(DefaultMobStoreCompactor.class,
      new TestMobStoreEngine().createCompactorForTest(conf2, mockMobStore(conf2)));

    Configuration conf3 = HBaseConfiguration.create();
    conf3.set(MobStoreEngine.MOB_COMPACTOR_CLASS_KEY, DateTieredCompactor.class.getName());
    assertInstanceOf(DateTieredCompactor.class,
      new TestMobStoreEngine().createCompactorForTest(conf3, mockMobStore(conf3)));
  }

  @Test
  public void testDateTieredStoreEngine() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.set(StoreEngine.STORE_ENGINE_CLASS_KEY, DateTieredStoreEngine.class.getName());
    conf.set(DefaultStoreEngine.DEFAULT_COMPACTION_POLICY_CLASS_KEY,
      DateTieredPolicyProbe.class.getName());
    IOException e = assertThrows(IOException.class, () -> createStoreEngine(conf));
    assertTypeError(e, DefaultStoreEngine.DEFAULT_COMPACTION_POLICY_CLASS_KEY,
      DateTieredPolicyProbe.class, DateTieredCompactionPolicy.class);
    assertNotRun(DateTieredPolicyProbe.class);

    Configuration conf2 = HBaseConfiguration.create();
    conf2.set(StoreEngine.STORE_ENGINE_CLASS_KEY, DateTieredStoreEngine.class.getName());
    StoreEngine<?, ?, ?, ?> se = createStoreEngine(conf2);
    assertInstanceOf(DateTieredStoreEngine.class, se);
    assertInstanceOf(DateTieredCompactionPolicy.class, se.getCompactionPolicy());
  }

  @Test
  public void testDateTieredCompactionPolicy() {
    StoreConfigInformation info = Mockito.mock(StoreConfigInformation.class);
    Mockito.when(info.getRegionInfo()).thenReturn(RegionInfoBuilder.FIRST_META_REGIONINFO);
    Configuration conf = HBaseConfiguration.create();
    conf.set(CompactionConfiguration.COMPACTION_POLICY_CLASS_FOR_DATE_TIERED_WINDOWS_KEY,
      WindowPolicyProbe.class.getName());
    IOException e =
      assertThrows(IOException.class, () -> new DateTieredCompactionPolicy(conf, info));
    assertTypeError(e, CompactionConfiguration.COMPACTION_POLICY_CLASS_FOR_DATE_TIERED_WINDOWS_KEY,
      WindowPolicyProbe.class, RatioBasedCompactionPolicy.class);
    assertNotRun(WindowPolicyProbe.class);

    Configuration conf2 = HBaseConfiguration.create();
    conf2.set(CompactionConfiguration.DATE_TIERED_COMPACTION_WINDOW_FACTORY_CLASS_KEY,
      WindowFactoryProbe.class.getName());
    e = assertThrows(IOException.class, () -> new DateTieredCompactionPolicy(conf2, info));
    assertTypeError(e, CompactionConfiguration.DATE_TIERED_COMPACTION_WINDOW_FACTORY_CLASS_KEY,
      WindowFactoryProbe.class, CompactionWindowFactory.class);
    assertNotRun(WindowFactoryProbe.class);
  }

  @Test
  public void testCustomTieredStoreEngine() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    conf.set(StoreEngine.STORE_ENGINE_CLASS_KEY, CustomTieredStoreEngine.class.getName());
    conf.set(CustomTieredCompactor.TIERING_VALUE_PROVIDER,
      TieringValueProviderProbe.class.getName());
    IOException e = assertThrows(IOException.class, () -> createStoreEngine(conf));
    assertTypeError(e, CustomTieredCompactor.TIERING_VALUE_PROVIDER,
      TieringValueProviderProbe.class, CustomTieredCompactor.TieringValueProvider.class);
    assertNotRun(TieringValueProviderProbe.class);

    Configuration conf2 = HBaseConfiguration.create();
    conf2.set(StoreEngine.STORE_ENGINE_CLASS_KEY, CustomTieredStoreEngine.class.getName());
    conf2.set(CustomCellTieringValueProvider.TIERING_CELL_QUALIFIER, "q");
    StoreEngine<?, ?, ?, ?> se = createStoreEngine(conf2);
    assertInstanceOf(CustomTieredCompactor.class, se.getCompactor());

    Configuration conf3 = HBaseConfiguration.create();
    conf3.set(StoreEngine.STORE_ENGINE_CLASS_KEY, CustomTieredStoreEngine.class.getName());
    conf3.set(CustomTieredCompactor.TIERING_VALUE_PROVIDER,
      TestTieringValueProvider.class.getName());
    se = createStoreEngine(conf3);
    assertInstanceOf(CustomTieredCompactor.class, se.getCompactor());
  }

  @Test
  public void testRegionSplitPolicy() {
    TableDescriptor td = TableDescriptorBuilder.newBuilder(TableName.valueOf("t"))
      .setRegionSplitPolicyClassName(SplitPolicyProbe.class.getName()).build();
    IOException e = assertThrows(IOException.class,
      () -> RegionSplitPolicy.getSplitPolicyClass(td, HBaseConfiguration.create()));
    assertTypeError(e, TableDescriptorBuilder.SPLIT_POLICY, SplitPolicyProbe.class,
      RegionSplitPolicy.class);
    assertNotRun(SplitPolicyProbe.class);

    Configuration conf = HBaseConfiguration.create();
    conf.set(HConstants.HBASE_REGION_SPLIT_POLICY_KEY, SplitPolicyProbe.class.getName());
    TableDescriptor td2 = TableDescriptorBuilder.newBuilder(TableName.valueOf("t")).build();
    e = assertThrows(IOException.class, () -> RegionSplitPolicy.getSplitPolicyClass(td2, conf));
    assertTypeError(e, HConstants.HBASE_REGION_SPLIT_POLICY_KEY, SplitPolicyProbe.class,
      RegionSplitPolicy.class);
    assertNotRun(SplitPolicyProbe.class);
  }

  @Test
  public void testFlushPolicyFallsBackToDefault() throws IOException {
    TableDescriptor td = TableDescriptorBuilder.newBuilder(TableName.valueOf("t"))
      .setFlushPolicyClassName(FlushPolicyProbe.class.getName()).build();
    // Invalid flush policies should fall back to the default without initializing the class.
    assertSame(FlushAllLargeStoresPolicy.class,
      FlushPolicyFactory.getFlushPolicyClass(td, HBaseConfiguration.create()));
    assertNotRun(FlushPolicyProbe.class);
  }

  @Test
  public void testCompactionThroughputControllerFallsBackToDefault() {
    Configuration conf = HBaseConfiguration.create();
    conf.set(CompactionThroughputControllerFactory.HBASE_THROUGHPUT_CONTROLLER_KEY,
      ThroughputControllerProbe.class.getName());
    // Invalid throughput controllers should fall back to the default without initializing.
    assertEquals(PressureAwareCompactionThroughputController.class,
      CompactionThroughputControllerFactory.getThroughputControllerClass(conf));
    assertNotRun(ThroughputControllerProbe.class);
  }

  @Test
  public void testStoreFileTracker() {
    Configuration conf = HBaseConfiguration.create();
    conf.set(StoreFileTrackerFactory.TRACKER_IMPL, TrackerProbe.class.getName());
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> StoreFileTrackerFactory.getTrackerClass(conf));
    assertTypeError(e, StoreFileTrackerFactory.TRACKER_IMPL, TrackerProbe.class,
      StoreFileTracker.class);
    assertNotRun(TrackerProbe.class);

    e = assertThrows(IllegalArgumentException.class,
      () -> StoreFileTrackerFactory.getTrackerClass(TrackerProbe.class.getName()));
    assertTypeError(e, StoreFileTrackerFactory.TRACKER_IMPL, TrackerProbe.class,
      StoreFileTracker.class);
    assertNotRun(TrackerProbe.class);
  }

  @Test
  public void testMigrationStoreFileTracker() {
    // MigrationStoreFileTracker is package private, so its config keys are referenced directly.
    String srcKey = "hbase.store.file-tracker.migration.src.impl";
    String dstKey = "hbase.store.file-tracker.migration.dst.impl";
    Configuration conf = HBaseConfiguration.create();
    conf.set(StoreFileTrackerFactory.TRACKER_IMPL,
      StoreFileTrackerFactory.Trackers.MIGRATION.name());
    conf.set(srcKey, MigrationTrackerProbe.class.getName());
    conf.set(dstKey, StoreFileTrackerFactory.Trackers.FILE.name());
    RuntimeException e =
      assertThrows(RuntimeException.class, () -> StoreFileTrackerFactory.create(conf, true, null));
    // Validation checks against StoreFileTrackerBase, whose name includes StoreFileTracker.
    assertTypeError(e, srcKey, MigrationTrackerProbe.class, StoreFileTracker.class);
    assertNotRun(MigrationTrackerProbe.class);
  }

  @Test
  public void testBlockCompressedSizePredicator() throws IOException {
    Configuration conf = HBaseConfiguration.create();
    FileSystem fs = FileSystem.getLocal(conf);
    Path dir = UTIL.getDataTestDir("testBlockCompressedSizePredicator");
    conf.set(BlockCompressedSizePredicator.BLOCK_COMPRESSED_SIZE_PREDICATOR,
      PredicatorProbe.class.getName());
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> HFile.getWriterFactoryNoCache(conf).withPath(fs, new Path(dir, "probe"))
        .withFileContext(new HFileContextBuilder().build()).create());
    assertTypeError(e, BlockCompressedSizePredicator.BLOCK_COMPRESSED_SIZE_PREDICATOR,
      PredicatorProbe.class, BlockCompressedSizePredicator.class);
    assertNotRun(PredicatorProbe.class);

    conf.set(BlockCompressedSizePredicator.BLOCK_COMPRESSED_SIZE_PREDICATOR,
      PreviousBlockCompressionRatePredicator.class.getName());
    HFile.getWriterFactoryNoCache(conf).withPath(fs, new Path(dir, "expected"))
      .withFileContext(new HFileContextBuilder().build()).create().close();
  }

  private static HRegion openRegion(String name, ColumnFamilyDescriptor family) throws IOException {
    TableDescriptor td =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setColumnFamily(family).build();
    RegionInfo ri = RegionInfoBuilder.newBuilder(td.getTableName()).build();
    HRegion region = HBaseTestingUtil.createRegionAndWAL(ri, UTIL.getDataTestDir(name),
      UTIL.getConfiguration(), td, false);
    try {
      region.initialize();
    } catch (IOException | RuntimeException e) {
      region.getWAL().close();
      throw e;
    }
    return region;
  }

  @Test
  public void testMemStoreClass() throws IOException {
    // HStore resolves the memstore class from the merged store and CF configuration.
    ColumnFamilyDescriptor family = ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
      .setInMemoryCompaction(MemoryCompactionPolicy.NONE)
      .setConfiguration(HStore.MEMSTORE_CLASS_NAME, MemStoreProbe.class.getName()).build();
    IOException e = assertThrows(IOException.class, () -> openRegion("testMemStoreClass", family));
    assertTypeError(e, HStore.MEMSTORE_CLASS_NAME, MemStoreProbe.class, MemStore.class);
    assertNotRun(MemStoreProbe.class);

    ColumnFamilyDescriptor family2 = ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
      .setInMemoryCompaction(MemoryCompactionPolicy.BASIC)
      .setConfiguration(HStore.MEMSTORE_CLASS_NAME, CompactingMemStoreProbe.class.getName())
      .build();
    e = assertThrows(IOException.class, () -> openRegion("testMemStoreClass2", family2));
    assertTypeError(e, HStore.MEMSTORE_CLASS_NAME, CompactingMemStoreProbe.class,
      CompactingMemStore.class);
    assertNotRun(CompactingMemStoreProbe.class);

    ColumnFamilyDescriptor family3 = ColumnFamilyDescriptorBuilder.newBuilder(FAMILY)
      .setInMemoryCompaction(MemoryCompactionPolicy.NONE)
      .setConfiguration(HStore.MEMSTORE_CLASS_NAME, TestMemStore.class.getName()).build();
    HRegion region = openRegion("testMemStoreClass3", family3);
    try {
      assertInstanceOf(TestMemStore.class, region.getStore(FAMILY).memstore);
    } finally {
      HBaseTestingUtil.closeRegionAndWAL(region);
    }
  }
}
