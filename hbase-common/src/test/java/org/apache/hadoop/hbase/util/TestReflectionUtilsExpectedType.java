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
package org.apache.hadoop.hbase.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CompoundConfiguration;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.conf.ConfigKey;
import org.apache.hadoop.hbase.io.crypto.CipherProvider;
import org.apache.hadoop.hbase.io.crypto.Encryption;
import org.apache.hadoop.hbase.io.crypto.KeyProvider;
import org.apache.hadoop.hbase.testclassification.MiscTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link ReflectionUtils} classloading helpers, {@link ConfigKey}, and
 * {@link Encryption} validate assignability before triggering static initialization or
 * construction, using incompatible probe classes that record any initialization side effects.
 */
@Tag(MiscTests.TAG)
@Tag(SmallTests.TAG)
public class TestReflectionUtilsExpectedType {

  /** Probe classes whose static initializer executed. */
  static final Set<String> INITIALIZED = ConcurrentHashMap.newKeySet();
  /** Probe classes whose constructor executed. */
  static final Set<String> CONSTRUCTED = ConcurrentHashMap.newKeySet();

  /** Target interface expected by the tests. Intentionally unimplemented by probe classes. */
  public interface Expected {
  }

  /** Valid implementation of {@link Expected}. */
  public static class ExpectedImpl implements Expected {
    static {
      INITIALIZED.add(ExpectedImpl.class.getName());
    }

    public ExpectedImpl() {
      CONSTRUCTED.add(ExpectedImpl.class.getName());
    }
  }

  public static class CtorProbe {
    static {
      INITIALIZED.add(CtorProbe.class.getName());
    }

    public CtorProbe() {
      CONSTRUCTED.add(CtorProbe.class.getName());
    }
  }

  public static class LoadProbe {
    static {
      INITIALIZED.add(LoadProbe.class.getName());
    }

    public LoadProbe() {
      CONSTRUCTED.add(LoadProbe.class.getName());
    }
  }

  public static class ConfProbe {
    static {
      INITIALIZED.add(ConfProbe.class.getName());
    }

    public ConfProbe() {
      CONSTRUCTED.add(ConfProbe.class.getName());
    }
  }

  public static class ConfigKeyProbe {
    static {
      INITIALIZED.add(ConfigKeyProbe.class.getName());
    }

    public ConfigKeyProbe() {
      CONSTRUCTED.add(ConfigKeyProbe.class.getName());
    }
  }

  public static class CipherProviderProbe {
    static {
      INITIALIZED.add(CipherProviderProbe.class.getName());
    }

    public CipherProviderProbe() {
      CONSTRUCTED.add(CipherProviderProbe.class.getName());
    }
  }

  public static class KeyProviderProbe {
    static {
      INITIALIZED.add(KeyProviderProbe.class.getName());
    }

    public KeyProviderProbe() {
      CONSTRUCTED.add(KeyProviderProbe.class.getName());
    }
  }

  private static void assertNotRun(Class<?> probe) {
    assertFalse(INITIALIZED.contains(probe.getName()),
      "static initializer of " + probe.getName() + " ran");
    assertFalse(CONSTRUCTED.contains(probe.getName()),
      "constructor of " + probe.getName() + " ran");
  }

  private static void assertMessage(Throwable t, String key, Class<?> probe, Class<?> expected) {
    String message = t.getMessage();
    assertTrue(message.contains(key), message);
    assertTrue(message.contains(probe.getName()), message);
    assertTrue(message.contains(expected.getName()), message);
  }

  @Test
  public void testInstantiateWithCustomCtorRejectsWrongType() {
    String key = "test.ctor.class";
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ReflectionUtils.instantiateWithCustomCtor(key, CtorProbe.class.getName(),
        Expected.class, new Class<?>[0], new Object[0]));
    assertMessage(e, key, CtorProbe.class, Expected.class);
    assertNotRun(CtorProbe.class);
  }

  @Test
  public void testInstantiateWithCustomCtorAcceptsExpectedType() {
    Expected instance = ReflectionUtils.instantiateWithCustomCtor("test.ctor.class",
      ExpectedImpl.class.getName(), Expected.class, new Class<?>[0], new Object[0]);
    assertEquals(ExpectedImpl.class, instance.getClass());
    assertTrue(CONSTRUCTED.contains(ExpectedImpl.class.getName()));
  }

  @Test
  public void testInstantiateWithCustomCtorUnknownClass() {
    assertThrows(UnsupportedOperationException.class,
      () -> ReflectionUtils.instantiateWithCustomCtor("test.ctor.class", "no.such.Clazz",
        Expected.class, new Class<?>[0], new Object[0]));
  }

  @Test
  public void testLoadClassRejectsWrongType() {
    String key = "test.load.class";
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ReflectionUtils
      .loadClass(key, LoadProbe.class.getName(), Expected.class, getClass().getClassLoader()));
    assertMessage(e, key, LoadProbe.class, Expected.class);
    assertNotRun(LoadProbe.class);
    assertThrows(ClassNotFoundException.class, () -> ReflectionUtils.loadClass(key, "no.such.Clazz",
      Expected.class, getClass().getClassLoader()));
  }

  @Test
  public void testGetConfiguredClass() {
    String key = "test.conf.class";
    Configuration conf = new Configuration(false);
    assertSame(ExpectedImpl.class,
      ReflectionUtils.getConfiguredClass(conf, key, ExpectedImpl.class, Expected.class));

    conf.set(key, " " + ExpectedImpl.class.getName() + " ");
    assertSame(ExpectedImpl.class,
      ReflectionUtils.getConfiguredClass(conf, key, null, Expected.class));

    conf.set(key, ConfProbe.class.getName());
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
      () -> ReflectionUtils.getConfiguredClass(conf, key, ExpectedImpl.class, Expected.class));
    assertMessage(e, key, ConfProbe.class, Expected.class);
    assertNotRun(ConfProbe.class);

    // CompoundConfiguration (used for region and store configs) enforces the same type check.
    Configuration compound = new CompoundConfiguration().add(conf);
    assertThrows(IllegalArgumentException.class,
      () -> ReflectionUtils.getConfiguredClass(compound, key, ExpectedImpl.class, Expected.class));
    assertNotRun(ConfProbe.class);

    conf.set(key, "no.such.Clazz");
    assertThrows(RuntimeException.class,
      () -> ReflectionUtils.getConfiguredClass(conf, key, ExpectedImpl.class, Expected.class));
  }

  /** Class loader that records every class name requested for loading. */
  private static final class RecordingClassLoader extends ClassLoader {
    final Set<String> requested = ConcurrentHashMap.newKeySet();

    RecordingClassLoader(ClassLoader parent) {
      super(parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      requested.add(name);
      return super.loadClass(name, resolve);
    }
  }

  @Test
  public void testGetConfiguredClassLoaderOfCompoundConfiguration() {
    // Match CompoundConfiguration#getClassByName by delegating to the highest priority
    // Configuration's class loader.
    String key = "test.compound.class";
    ClassLoader parent = getClass().getClassLoader();
    RecordingClassLoader baseLoader = new RecordingClassLoader(parent);
    RecordingClassLoader ownLoader = new RecordingClassLoader(parent);
    Configuration base = new Configuration(false);
    base.setClassLoader(baseLoader);
    CompoundConfiguration compound = new CompoundConfiguration();
    compound.setClassLoader(ownLoader);
    compound.add(base).addStringMap(Collections.singletonMap(key, ExpectedImpl.class.getName()));
    assertSame(baseLoader, compound.getClassByNameClassLoader());
    assertSame(ExpectedImpl.class,
      ReflectionUtils.getConfiguredClass(compound, key, null, Expected.class));
    assertTrue(baseLoader.requested.contains(ExpectedImpl.class.getName()));
    assertFalse(ownLoader.requested.contains(ExpectedImpl.class.getName()));

    // Calling set() installs a mutable backing Configuration that takes highest priority.
    ClassLoader saved = Thread.currentThread().getContextClassLoader();
    RecordingClassLoader contextLoader = new RecordingClassLoader(parent);
    Thread.currentThread().setContextClassLoader(contextLoader);
    try {
      compound.set("test.compound.other", "value");
    } finally {
      Thread.currentThread().setContextClassLoader(saved);
    }
    assertSame(contextLoader, compound.getClassByNameClassLoader());

    // A map only CompoundConfiguration has no backing Configuration class loader and fails with
    // ClassNotFoundException, matching Configuration#getClass.
    CompoundConfiguration mapsOnly = new CompoundConfiguration()
      .addStringMap(Collections.singletonMap(key, ExpectedImpl.class.getName()));
    assertNull(mapsOnly.getClassByNameClassLoader());
    RuntimeException e = assertThrows(RuntimeException.class,
      () -> ReflectionUtils.getConfiguredClass(mapsOnly, key, null, Expected.class));
    assertInstanceOf(ClassNotFoundException.class, e.getCause());
    e = assertThrows(RuntimeException.class, () -> mapsOnly.getClass(key, null, Expected.class));
    Throwable cause = e;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertInstanceOf(ClassNotFoundException.class, cause);
  }

  @Test
  public void testConfigKeyClassValidation() {
    String key = "test.configkey.class." + getClass().getName();
    ConfigKey.CLASS(key, Expected.class);
    Configuration conf = new Configuration(false);
    conf.set(key, ConfigKeyProbe.class.getName());
    assertThrows(IllegalArgumentException.class, () -> ConfigKey.validate(conf));
    assertNotRun(ConfigKeyProbe.class);
  }

  @Test
  public void testCipherProviderType() {
    Configuration conf = new Configuration(false);
    conf.set(HConstants.CRYPTO_CIPHERPROVIDER_CONF_KEY, CipherProviderProbe.class.getName());
    RuntimeException e =
      assertThrows(RuntimeException.class, () -> Encryption.getCipherProvider(conf));
    assertMessage(e.getCause(), HConstants.CRYPTO_CIPHERPROVIDER_CONF_KEY,
      CipherProviderProbe.class, CipherProvider.class);
    assertNotRun(CipherProviderProbe.class);
  }

  @Test
  public void testKeyProviderType() {
    Configuration conf = new Configuration(false);
    conf.set(HConstants.CRYPTO_KEYPROVIDER_CONF_KEY, KeyProviderProbe.class.getName());
    RuntimeException e =
      assertThrows(RuntimeException.class, () -> Encryption.getKeyProvider(conf));
    assertMessage(e.getCause(), HConstants.CRYPTO_KEYPROVIDER_CONF_KEY, KeyProviderProbe.class,
      KeyProvider.class);
    assertNotRun(KeyProviderProbe.class);
  }
}
