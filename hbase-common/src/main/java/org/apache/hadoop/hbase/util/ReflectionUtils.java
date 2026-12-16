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

import edu.umd.cs.findbugs.annotations.NonNull;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.UnsupportedEncodingException;
import java.lang.invoke.CallSite;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.Charset;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CompoundConfiguration;
import org.apache.yetus.audience.InterfaceAudience;
import org.slf4j.Logger;

@InterfaceAudience.Private
public class ReflectionUtils {
  @SuppressWarnings({ "unchecked", "TypeParameterUnusedInFormals" })
  public static <T> T instantiateWithCustomCtor(String className, Class<?>[] ctorArgTypes,
    Object[] ctorArgs) {
    try {
      Class<? extends T> resultType = (Class<? extends T>) Class.forName(className);
      Constructor<? extends T> ctor = resultType.getDeclaredConstructor(ctorArgTypes);
      return instantiate(className, ctor, ctorArgs);
    } catch (ClassNotFoundException e) {
      throw new UnsupportedOperationException("Unable to find " + className, e);
    } catch (NoSuchMethodException e) {
      throw new UnsupportedOperationException(
        "Unable to find suitable constructor for class " + className, e);
    }
  }

  /**
   * Instantiates the named class using a constructor matching {@code ctorArgTypes} after verifying
   * assignability to {@code expectedType} without initializing the class, preventing static
   * initializers and constructors from running for incompatible types.
   * @param key          configuration key or attribute naming the class, used in error messages
   *                     (may be {@code null})
   * @param className    fully qualified class name
   * @param expectedType required superclass or interface
   * @param ctorArgTypes constructor parameter types
   * @param ctorArgs     constructor arguments
   * @throws UnsupportedOperationException if the class or constructor cannot be found or invoked
   * @throws IllegalArgumentException      if the loaded class is not assignable to
   *                                       {@code expectedType}
   */
  public static <T> T instantiateWithCustomCtor(String key, String className, Class<T> expectedType,
    Class<?>[] ctorArgTypes, Object[] ctorArgs) {
    Class<? extends T> resultType;
    try {
      resultType = loadClass(key, className, expectedType, ReflectionUtils.class.getClassLoader());
    } catch (ClassNotFoundException e) {
      throw new UnsupportedOperationException("Unable to find " + className, e);
    }
    try {
      Constructor<? extends T> ctor = resultType.getDeclaredConstructor(ctorArgTypes);
      return instantiate(className, ctor, ctorArgs);
    } catch (NoSuchMethodException e) {
      throw new UnsupportedOperationException(
        "Unable to find suitable constructor for class " + className, e);
    }
  }

  /**
   * Loads {@code className} without running static initializers and verifies that it is assignable
   * to {@code expectedType}, deferring class initialization until first active use.
   * @param key          configuration key or attribute naming the class, used in error messages
   *                     (may be {@code null})
   * @param className    fully qualified class name
   * @param expectedType required superclass or interface
   * @param classLoader  class loader used to resolve {@code className}
   * @return the validated class narrowed to {@code expectedType}
   * @throws ClassNotFoundException   if the class cannot be found
   * @throws IllegalArgumentException if the loaded class is not assignable to {@code expectedType}
   */
  public static <T> Class<? extends T> loadClass(String key, String className,
    Class<T> expectedType, ClassLoader classLoader) throws ClassNotFoundException {
    return checkClass(key, Class.forName(className, false, classLoader), expectedType);
  }

  /**
   * Verifies that {@code clazz} is assignable to {@code expectedType} without triggering class
   * initialization.
   * @param key          configuration key or attribute naming the class, used in error messages
   *                     (may be {@code null})
   * @param clazz        class to validate
   * @param expectedType required superclass or interface
   * @return {@code clazz} narrowed to {@code expectedType}
   * @throws IllegalArgumentException if {@code clazz} is not assignable to {@code expectedType}
   */
  public static <T> Class<? extends T> checkClass(String key, Class<?> clazz,
    Class<T> expectedType) {
    if (!expectedType.isAssignableFrom(clazz)) {
      throw new IllegalArgumentException(
        "Class " + clazz.getName() + (key != null ? " configured by '" + key + "'" : "")
          + " is not a subtype of " + expectedType.getName());
    }
    return clazz.asSubclass(expectedType);
  }

  /**
   * Resolves the class configured under {@code key}, behaving like
   * {@link Configuration#getClass(String, Class, Class)} while validating assignability to
   * {@code expectedType} before class initialization. Uses the highest priority configuration's
   * class loader for a {@link CompoundConfiguration} (see
   * {@link CompoundConfiguration#getClassByNameClassLoader()}) and {@code conf.getClassLoader()}
   * otherwise.
   * @param conf         configuration source
   * @param key          configuration key
   * @param defaultValue class returned when {@code key} is unset
   * @param expectedType required superclass or interface
   * @return the configured class, or {@code defaultValue} if {@code key} is unset
   * @throws RuntimeException         if the configured class cannot be found
   * @throws IllegalArgumentException if the loaded class is not assignable to {@code expectedType}
   */
  public static <T> Class<? extends T> getConfiguredClass(Configuration conf, String key,
    Class<? extends T> defaultValue, Class<T> expectedType) {
    String className = conf.getTrimmed(key);
    if (className == null) {
      return defaultValue;
    }
    ClassLoader classLoader = conf instanceof CompoundConfiguration
      ? ((CompoundConfiguration) conf).getClassByNameClassLoader()
      : conf.getClassLoader();
    try {
      if (classLoader == null) {
        throw new ClassNotFoundException(className);
      }
      return loadClass(key, className, expectedType, classLoader);
    } catch (ClassNotFoundException e) {
      throw new RuntimeException(e);
    }
  }

  public static <T> T instantiate(final String className, Constructor<T> ctor, Object... ctorArgs) {
    try {
      ctor.setAccessible(true);
      return ctor.newInstance(ctorArgs);
    } catch (IllegalAccessException e) {
      throw new UnsupportedOperationException("Unable to access specified class " + className, e);
    } catch (InstantiationException e) {
      throw new UnsupportedOperationException("Unable to instantiate specified class " + className,
        e);
    } catch (InvocationTargetException e) {
      throw new UnsupportedOperationException("Constructor threw an exception for " + className, e);
    }
  }

  @SuppressWarnings({ "unchecked", "TypeParameterUnusedInFormals" })
  public static <T> T newInstance(String className, Object... params) {
    Class<T> type;
    try {
      type = (Class<T>) getClassLoader().loadClass(className);
    } catch (ClassNotFoundException | ClassCastException e) {
      throw new UnsupportedOperationException("Unable to load specified class " + className, e);
    }
    return instantiate(type.getName(), findConstructor(type, params), params);
  }

  public static ClassLoader getClassLoader() {
    ClassLoader cl = Thread.currentThread().getContextClassLoader();
    if (cl == null) {
      cl = ReflectionUtils.class.getClassLoader();
    }
    if (cl == null) {
      cl = ClassLoader.getSystemClassLoader();
    }
    if (cl == null) {
      throw new RuntimeException("A ClassLoader could not be found");
    }
    return cl;
  }

  public static <T> T newInstance(Class<T> type, Object... params) {
    return instantiate(type.getName(), findConstructor(type, params), params);
  }

  @SuppressWarnings("unchecked")
  public static <T> Constructor<T> findConstructor(Class<T> type, Object... paramTypes) {
    Constructor<T>[] constructors = (Constructor<T>[]) type.getDeclaredConstructors();
    for (Constructor<T> ctor : constructors) {
      Class<?>[] ctorParamTypes = ctor.getParameterTypes();
      if (ctorParamTypes.length != paramTypes.length) {
        continue;
      }

      boolean match = true;
      for (int i = 0; i < ctorParamTypes.length && match; ++i) {
        if (paramTypes[i] == null) {
          match = !ctorParamTypes[i].isPrimitive();
        } else {
          Class<?> paramType = paramTypes[i].getClass();
          match = !ctorParamTypes[i].isPrimitive()
            ? ctorParamTypes[i].isAssignableFrom(paramType)
            : ((int.class.equals(ctorParamTypes[i]) && Integer.class.equals(paramType))
              || (long.class.equals(ctorParamTypes[i]) && Long.class.equals(paramType))
              || (double.class.equals(ctorParamTypes[i]) && Double.class.equals(paramType))
              || (char.class.equals(ctorParamTypes[i]) && Character.class.equals(paramType))
              || (short.class.equals(ctorParamTypes[i]) && Short.class.equals(paramType))
              || (boolean.class.equals(ctorParamTypes[i]) && Boolean.class.equals(paramType))
              || (byte.class.equals(ctorParamTypes[i]) && Byte.class.equals(paramType)));
        }
      }

      if (match) {
        return ctor;
      }
    }
    throw new UnsupportedOperationException(
      "Unable to find suitable constructor for class " + type.getName());
  }

  /* synchronized on ReflectionUtils.class */
  private static long previousLogTime = 0;
  private static final ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();

  /**
   * Log the current thread stacks at INFO level.
   * @param log         the logger that logs the stack trace
   * @param title       a descriptive title for the call stacks
   * @param minInterval the minimum time from the last
   */
  public static void logThreadInfo(Logger log, String title, long minInterval) {
    boolean dumpStack = false;
    if (log.isInfoEnabled()) {
      synchronized (ReflectionUtils.class) {
        long now = EnvironmentEdgeManager.currentTime();
        if (now - previousLogTime >= minInterval * 1000) {
          previousLogTime = now;
          dumpStack = true;
        }
      }
      if (dumpStack) {
        try {
          ByteArrayOutputStream buffer = new ByteArrayOutputStream();
          printThreadInfo(new PrintStream(buffer, false, "UTF-8"), title);
          log.info(buffer.toString(Charset.defaultCharset().name()));
        } catch (UnsupportedEncodingException ignored) {
          log.warn(
            "Could not write thread info about '" + title + "' due to a string encoding issue.");
        }
      }
    }
  }

  /**
   * Print all of the thread's information and stack traces.
   * @param stream the stream to
   * @param title  a string title for the stack trace
   */
  static void printThreadInfo(PrintStream stream, String title) {
    final int STACK_DEPTH = 20;
    boolean contention = threadBean.isThreadContentionMonitoringEnabled();
    long[] threadIds = threadBean.getAllThreadIds();
    stream.println("Process Thread Dump: " + title);
    stream.println(threadIds.length + " active threads");
    for (long tid : threadIds) {
      ThreadInfo info = threadBean.getThreadInfo(tid, STACK_DEPTH);
      if (info == null) {
        stream.println("  Inactive");
        continue;
      }
      stream.println("Thread " + getTaskName(info.getThreadId(), info.getThreadName()) + ":");
      Thread.State state = info.getThreadState();
      stream.println("  State: " + state);
      stream.println("  Blocked count: " + info.getBlockedCount());
      stream.println("  Waited count: " + info.getWaitedCount());
      if (contention) {
        stream.println("  Blocked time: " + info.getBlockedTime());
        stream.println("  Waited time: " + info.getWaitedTime());
      }
      if (state == Thread.State.WAITING) {
        stream.println("  Waiting on " + info.getLockName());
      } else if (state == Thread.State.BLOCKED) {
        stream.println("  Blocked on " + info.getLockName());
        stream
          .println("  Blocked by " + getTaskName(info.getLockOwnerId(), info.getLockOwnerName()));
      }
      stream.println("  Stack:");
      for (StackTraceElement frame : info.getStackTrace()) {
        stream.println("    " + frame.toString());
      }
    }
    stream.flush();
  }

  private static String getTaskName(long id, String name) {
    if (name == null) {
      return Long.toString(id);
    }
    return id + " (" + name + ")";
  }

  /**
   * Creates a Function which can be called to performantly execute a reflected static method. The
   * creation of the Function itself may not be fast, but executing that method thereafter should be
   * much faster than {@link #invokeMethod(Object, String, Object...)}.
   * @param lookupClazz      the class to find the static method in
   * @param methodName       the method name
   * @param argumentClazz    the type of the argument
   * @param returnValueClass the type of the return value
   * @return a function which when called executes the requested static method.
   * @throws Throwable exception types from the underlying reflection
   */
  public static <I, R> Function<I, R> getOneArgStaticMethodAsFunction(Class<?> lookupClazz,
    String methodName, Class<I> argumentClazz, Class<R> returnValueClass) throws Throwable {
    MethodHandles.Lookup lookup = MethodHandles.lookup();
    MethodHandle methodHandle = lookup.findStatic(lookupClazz, methodName,
      MethodType.methodType(returnValueClass, argumentClazz));
    CallSite site =
      LambdaMetafactory.metafactory(lookup, "apply", MethodType.methodType(Function.class),
        methodHandle.type().generic(), methodHandle, methodHandle.type());

    return (Function<I, R>) site.getTarget().invokeExact();

  }

  /**
   * Get and invoke the target method from the given object with given parameters
   * @param obj        the object to get and invoke method from
   * @param methodName the name of the method to invoke
   * @param params     the parameters for the method to invoke
   * @return the return value of the method invocation
   */
  @NonNull
  public static Object invokeMethod(Object obj, String methodName, Object... params) {
    Method m;
    try {
      m = obj.getClass().getMethod(methodName, getParameterTypes(params));
      m.setAccessible(true);
      return m.invoke(obj, params);
    } catch (NoSuchMethodException e) {
      throw new UnsupportedOperationException("Cannot find specified method " + methodName, e);
    } catch (IllegalAccessException e) {
      throw new UnsupportedOperationException("Unable to access specified method " + methodName, e);
    } catch (IllegalArgumentException e) {
      throw new UnsupportedOperationException("Illegal arguments supplied for method " + methodName,
        e);
    } catch (InvocationTargetException e) {
      throw new UnsupportedOperationException("Method threw an exception for " + methodName, e);
    }
  }

  private static Class<?>[] getParameterTypes(Object[] params) {
    Class<?>[] parameterTypes = new Class<?>[params.length];
    for (int i = 0; i < params.length; i++) {
      parameterTypes[i] = params[i].getClass();
    }
    return parameterTypes;
  }

  public static Field getModifiersField() throws IllegalAccessException, NoSuchFieldException {
    // this is copied from https://github.com/powermock/powermock/pull/1010/files to work around
    // JDK 12+
    Field modifiersField = null;
    try {
      modifiersField = Field.class.getDeclaredField("modifiers");
    } catch (NoSuchFieldException e) {
      try {
        Method getDeclaredFields0 =
          Class.class.getDeclaredMethod("getDeclaredFields0", boolean.class);
        boolean accessibleBeforeSet = getDeclaredFields0.isAccessible();
        getDeclaredFields0.setAccessible(true);
        Field[] fields = (Field[]) getDeclaredFields0.invoke(Field.class, false);
        getDeclaredFields0.setAccessible(accessibleBeforeSet);
        for (Field field : fields) {
          if ("modifiers".equals(field.getName())) {
            modifiersField = field;
            break;
          }
        }
        if (modifiersField == null) {
          throw e;
        }
      } catch (NoSuchMethodException ex) {
        e.addSuppressed(ex);
        throw e;
      } catch (InvocationTargetException ex) {
        e.addSuppressed(ex);
        throw e;
      }
    }
    return modifiersField;
  }

}
