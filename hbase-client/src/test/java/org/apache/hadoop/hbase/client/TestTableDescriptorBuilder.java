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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.util.regex.Pattern;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.exceptions.HBaseException;
import org.apache.hadoop.hbase.rsgroup.RSGroupInfo;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.BuilderStyleTest;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Test setting values in the descriptor.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestTableDescriptorBuilder {

  private static final Logger LOG = LoggerFactory.getLogger(TestTableDescriptorBuilder.class);

  public String name;

  @org.junit.jupiter.api.BeforeEach
  public void setupTestName(TestInfo testInfo) {
    name = testInfo.getTestMethod().get().getName();
  }

  @Test
  public void testAddCoprocessorTwice() throws IOException {
    String cpName = "a.b.c.d";
    assertThrows(IOException.class, () -> TableDescriptorBuilder
      .newBuilder(TableName.META_TABLE_NAME).setCoprocessor(cpName).setCoprocessor(cpName).build());
  }

  @Test
  public void testPb() throws DeserializationException, IOException {
    final int v = 123;
    TableDescriptor htd =
      TableDescriptorBuilder.newBuilder(TableName.META_TABLE_NAME).setMaxFileSize(v)
        .setDurability(Durability.ASYNC_WAL).setReadOnly(true).setRegionReplication(2).build();

    byte[] bytes = TableDescriptorBuilder.toByteArray(htd);
    TableDescriptor deserializedHtd = TableDescriptorBuilder.parseFrom(bytes);
    assertEquals(htd, deserializedHtd);
    assertEquals(v, deserializedHtd.getMaxFileSize());
    assertTrue(deserializedHtd.isReadOnly());
    assertEquals(Durability.ASYNC_WAL, deserializedHtd.getDurability());
    assertEquals(2, deserializedHtd.getRegionReplication());
  }

  /**
   * Test cps in the table description.
   * @throws Exception if setting a coprocessor fails
   */
  @Test
  public void testGetSetRemoveCP() throws Exception {
    // simple CP
    String className = "org.apache.hadoop.hbase.coprocessor.SimpleRegionObserver";
    TableDescriptor desc =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setCoprocessor(className) // add
                                                                                           // and
                                                                                           // check
                                                                                           // that
                                                                                           // it is
                                                                                           // present
        .build();
    assertTrue(desc.hasCoprocessor(className));
    desc = TableDescriptorBuilder.newBuilder(desc).removeCoprocessor(className) // remove it and
                                                                                // check that it is
                                                                                // gone
      .build();
    assertFalse(desc.hasCoprocessor(className));
  }

  /**
   * Test cps in the table description.
   * @throws Exception if setting a coprocessor fails
   */
  @Test
  public void testSetListRemoveCP() throws Exception {
    TableDescriptor desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).build();
    // Check that any coprocessor is present.
    assertTrue(desc.getCoprocessorDescriptors().isEmpty());

    // simple CP
    String className1 = "org.apache.hadoop.hbase.coprocessor.SimpleRegionObserver";
    String className2 = "org.apache.hadoop.hbase.coprocessor.SampleRegionWALObserver";
    // Add the 1 coprocessor and check if present.
    desc = TableDescriptorBuilder.newBuilder(desc).setCoprocessor(className1).build();
    assertTrue(desc.getCoprocessorDescriptors().size() == 1);
    assertTrue(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className1)));
    // Add the 2nd coprocessor and check if present.
    // remove it and check that it is gone
    desc = TableDescriptorBuilder.newBuilder(desc)

      .setCoprocessor(className2).build();
    assertTrue(desc.getCoprocessorDescriptors().size() == 2);
    assertTrue(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className2)));
    // Remove one and check
    desc = TableDescriptorBuilder.newBuilder(desc)

      .removeCoprocessor(className1).build();
    assertTrue(desc.getCoprocessorDescriptors().size() == 1);
    assertFalse(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className1)));
    assertTrue(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className2)));
    // Remove the last and check
    desc = TableDescriptorBuilder.newBuilder(desc)

      .removeCoprocessor(className2).build();
    assertTrue(desc.getCoprocessorDescriptors().isEmpty());
    assertFalse(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className1)));
    assertFalse(desc.getCoprocessorDescriptors().stream().map(CoprocessorDescriptor::getClassName)
      .anyMatch(name -> name.equals(className2)));
  }

  /**
   * Test removing cps in the table description that does not exist
   * @throws Exception if removing a coprocessor fails other than IllegalArgumentException
   */
  @Test
  public void testRemoveNonExistingCoprocessor() throws Exception {
    String className = "org.apache.hadoop.hbase.coprocessor.SimpleRegionObserver";
    TableDescriptor desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).build();
    assertFalse(desc.hasCoprocessor(className));
    assertThrows(IllegalArgumentException.class,
      () -> TableDescriptorBuilder.newBuilder(desc).removeCoprocessor(className).build());
  }

  /**
   * Test that we add and remove strings from settings properly.
   */
  @Test
  public void testRemoveString() {
    byte[] key = Bytes.toBytes("Some");
    byte[] value = Bytes.toBytes("value");
    TableDescriptor desc =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setValue(key, value).build();
    assertTrue(Bytes.equals(value, desc.getValue(key)));
    desc = TableDescriptorBuilder.newBuilder(desc).removeValue(key).build();
    assertTrue(desc.getValue(key) == null);
  }

  String[] legalTableNames = { "foo", "with-dash_under.dot", "_under_start_ok",
    "with-dash.with_underscore", "02-01-2012.my_table_01-02", "xyz._mytable_", "9_9_0.table_02",
    "dot1.dot2.table", "new.-mytable", "with-dash.with.dot", "legal..t2", "legal..legal.t2",
    "trailingdots..", "trailing.dots...", "ns:mytable", "ns:_mytable_", "ns:my_table_01-02" };
  String[] illegalTableNames = { ".dot_start_illegal", "-dash_start_illegal", "spaces not ok",
    "-dash-.start_illegal", "new.table with space", "01 .table", "ns:-illegaldash",
    "new:.illegaldot", "new:illegalcolon1:", "new:illegalcolon1:2" };

  @Test
  public void testLegalTableNames() {
    for (String tn : legalTableNames) {
      TableName.isLegalFullyQualifiedTableName(Bytes.toBytes(tn));
    }
  }

  @Test
  public void testIllegalTableNames() {
    for (String tn : illegalTableNames) {
      try {
        TableName.isLegalFullyQualifiedTableName(Bytes.toBytes(tn));
        fail("invalid tablename " + tn + " should have failed");
      } catch (Exception e) {
        // expected
      }
    }
  }

  @Test
  public void testLegalTableNamesRegex() {
    for (String tn : legalTableNames) {
      TableName tName = TableName.valueOf(tn);
      assertTrue(Pattern.matches(TableName.VALID_USER_TABLE_REGEX, tName.getNameAsString()),
        "Testing: '" + tn + "'");
    }
  }

  @Test
  public void testIllegalTableNamesRegex() {
    for (String tn : illegalTableNames) {
      LOG.info("Testing: '" + tn + "'");
      assertFalse(Pattern.matches(TableName.VALID_USER_TABLE_REGEX, tn));
    }
  }

  /**
   * Test default value handling for maxFileSize
   */
  @Test
  public void testGetMaxFileSize() {
    TableDescriptor desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).build();
    assertEquals(-1, desc.getMaxFileSize());
    desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setMaxFileSize(1111L).build();
    assertEquals(1111L, desc.getMaxFileSize());
  }

  @Test
  public void testSetMaxFileSize() throws HBaseException {
    TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(TableName.valueOf(name));

    String maxFileSize = "1073741824";
    builder.setMaxFileSize(maxFileSize);
    assertEquals(1073741824, builder.build().getMaxFileSize());

    maxFileSize = "1GB";
    builder.setMaxFileSize(maxFileSize);
    assertEquals(1073741824, builder.build().getMaxFileSize());

    maxFileSize = "10GB 25MB";
    builder.setMaxFileSize(maxFileSize);
    assertEquals(10763632640L, builder.build().getMaxFileSize());

    // ignore case
    maxFileSize = "10GB 512mb 512KB 512b";
    builder.setMaxFileSize(maxFileSize);
    assertEquals(11274813952L, builder.build().getMaxFileSize());

    maxFileSize = "10737942528 B (10GB 512KB)";
    builder.setMaxFileSize(maxFileSize);
    assertEquals(10737942528L, builder.build().getMaxFileSize());
  }

  /**
   * Test default value handling for memStoreFlushSize
   */
  @Test
  public void testGetMemStoreFlushSize() {
    TableDescriptor desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).build();
    assertEquals(-1, desc.getMemStoreFlushSize());
    desc = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setMemStoreFlushSize(1111L)
      .build();
    assertEquals(1111L, desc.getMemStoreFlushSize());
  }

  @Test
  public void testSetMemStoreFlushSize() throws HBaseException {
    TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(TableName.valueOf(name));

    String memstoreFlushSize = "1073741824";
    builder.setMemStoreFlushSize(memstoreFlushSize);
    assertEquals(1073741824, builder.build().getMemStoreFlushSize());

    memstoreFlushSize = "1GB";
    builder.setMemStoreFlushSize(memstoreFlushSize);
    assertEquals(1073741824, builder.build().getMemStoreFlushSize());

    memstoreFlushSize = "10GB 25MB";
    builder.setMemStoreFlushSize(memstoreFlushSize);
    assertEquals(10763632640L, builder.build().getMemStoreFlushSize());

    // ignore case
    memstoreFlushSize = "10GB 512mb 512KB 512b";
    builder.setMemStoreFlushSize(memstoreFlushSize);
    assertEquals(11274813952L, builder.build().getMemStoreFlushSize());

    memstoreFlushSize = "10737942528 B (10GB 512KB)";
    builder.setMemStoreFlushSize(memstoreFlushSize);
    assertEquals(10737942528L, builder.build().getMemStoreFlushSize());
  }

  @Test
  public void testClassMethodsAreBuilderStyle() {
    BuilderStyleTest.assertClassesAreBuilderStyle(TableDescriptorBuilder.class);
  }

  @Test
  public void testModifyFamily() {
    byte[] familyName = Bytes.toBytes("cf");
    ColumnFamilyDescriptor hcd = ColumnFamilyDescriptorBuilder.newBuilder(familyName)
      .setBlocksize(1000).setDFSReplication((short) 3).build();
    TableDescriptor htd =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setColumnFamily(hcd).build();

    assertEquals(1000, htd.getColumnFamily(familyName).getBlocksize());
    assertEquals(3, htd.getColumnFamily(familyName).getDFSReplication());
    hcd = ColumnFamilyDescriptorBuilder.newBuilder(familyName).setBlocksize(2000)
      .setDFSReplication((short) 1).build();
    htd = TableDescriptorBuilder.newBuilder(htd).modifyColumnFamily(hcd).build();
    assertEquals(2000, htd.getColumnFamily(familyName).getBlocksize());
    assertEquals(1, htd.getColumnFamily(familyName).getDFSReplication());
  }

  @Test
  public void testModifyInexistentFamily() {
    byte[] familyName = Bytes.toBytes("cf");
    assertThrows(IllegalArgumentException.class,
      () -> TableDescriptorBuilder.newBuilder(TableName.valueOf(name))
        .modifyColumnFamily(ColumnFamilyDescriptorBuilder.of(familyName)).build());
  }

  @Test
  public void testAddDuplicateFamilies() {
    byte[] familyName = Bytes.toBytes("cf");
    ColumnFamilyDescriptor hcd =
      ColumnFamilyDescriptorBuilder.newBuilder(familyName).setBlocksize(1000).build();
    TableDescriptor htd =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setColumnFamily(hcd).build();
    assertEquals(1000, htd.getColumnFamily(familyName).getBlocksize());
    hcd = ColumnFamilyDescriptorBuilder.newBuilder(familyName).setBlocksize(2000).build();
    // add duplicate column
    ColumnFamilyDescriptor finalHcd = hcd;
    assertThrows(IllegalArgumentException.class,
      () -> TableDescriptorBuilder.newBuilder(htd).setColumnFamily(finalHcd).build());
  }

  @Test
  public void testPriority() {
    TableDescriptor htd =
      TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).setPriority(42).build();
    assertEquals(42, htd.getPriority());
  }

  @Test
  public void testStringCustomizedValues() throws HBaseException {
    byte[] familyName = Bytes.toBytes("cf");
    ColumnFamilyDescriptor hcd =
      ColumnFamilyDescriptorBuilder.newBuilder(familyName).setBlocksize(131072).build();
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(TableName.valueOf(name))
      .setColumnFamily(hcd).setDurability(Durability.ASYNC_WAL).build();

    assertEquals(
      "'testStringCustomizedValues', " + "{TABLE_ATTRIBUTES => {DURABILITY => 'ASYNC_WAL'}}, "
        + "{NAME => 'cf', BLOCKSIZE => '131072 B (128KB)'}",
      htd.toStringCustomizedValues());

    htd = TableDescriptorBuilder.newBuilder(htd).setMaxFileSize("10737942528")
      .setMemStoreFlushSize("256MB").setErasureCodingPolicy("RS-6-3-1024k").build();
    assertEquals(
      "'testStringCustomizedValues', " + "{TABLE_ATTRIBUTES => {DURABILITY => 'ASYNC_WAL', "
        + "ERASURE_CODING_POLICY => 'RS-6-3-1024k', MAX_FILESIZE => '10737942528 B (10GB 512KB)', "
        + "MEMSTORE_FLUSHSIZE => '268435456 B (256MB)'}}, "
        + "{NAME => 'cf', BLOCKSIZE => '131072 B (128KB)'}",
      htd.toStringCustomizedValues());
  }

  @Test
  public void testRowCacheEnabled() {
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(TableName.valueOf(name)).build();
    assertNull(htd.getRowCacheEnabled());
    assertFalse(htd.toStringCustomizedValues().contains("ROW_CACHE_ENABLED"));

    // An explicit false is shown as a table attribute, because it overrides the global
    // configuration that applies when the value is absent
    htd = TableDescriptorBuilder.newBuilder(htd).setRowCacheEnabled(false).build();
    assertEquals(false, htd.getRowCacheEnabled());
    assertTrue(htd.toStringCustomizedValues()
      .contains("{TABLE_ATTRIBUTES => {ROW_CACHE_ENABLED => 'false'}}"));
  }

  @Test
  public void testGetSetRegionServerGroup() {
    String groupName = name;
    TableDescriptor htd = TableDescriptorBuilder.newBuilder(TableName.valueOf(name))
      .setRegionServerGroup(groupName).build();
    assertEquals(htd.getValue(RSGroupInfo.TABLE_DESC_PROP_GROUP), groupName);
    htd = TableDescriptorBuilder.newBuilder(htd).setRegionServerGroup(null).build();
    assertNull(htd.getValue(RSGroupInfo.TABLE_DESC_PROP_GROUP));
  }

  @Test
  public void testSetEmptyValue() {
    TableDescriptorBuilder builder = TableDescriptorBuilder.newBuilder(TableName.valueOf(name));
    String testValue = "TestValue";
    // test setValue
    builder.setValue(testValue, "2");
    assertEquals("2", builder.build().getValue(testValue));
    builder.setValue(testValue, "");
    assertNull(builder.build().getValue(Bytes.toBytes(testValue)));

    // test setFlushPolicyClassName
    builder.setFlushPolicyClassName("class");
    assertEquals("class", builder.build().getFlushPolicyClassName());
    builder.setFlushPolicyClassName("");
    assertNull(builder.build().getFlushPolicyClassName());
  }
}
