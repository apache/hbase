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
package org.apache.hadoop.hbase.security.visibility;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.testclassification.SecurityTests;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Verifies escaping, length truncation, and count capping in
 * {@link VisibilityUtils#labelsForLogging(List)}.
 */
@Tag(SecurityTests.TAG)
@Tag(SmallTests.TAG)
public class TestVisibilityLabelsForLogging {

  @Test
  public void testEmptyAndNull() {
    assertEquals("[]", VisibilityUtils.labelsForLogging(null));
    assertEquals("[]", VisibilityUtils.labelsForLogging(Collections.emptyList()));
  }

  @Test
  public void testPlainLabels() {
    assertEquals("[secret, topsecret]",
      VisibilityUtils.labelsForLogging(Arrays.asList("secret", "topsecret")));
  }

  @Test
  public void testLineBreaksAreEscaped() {
    String rendered = VisibilityUtils.labelsForLogging(Arrays.asList("a\nb", "c\r\nd"));
    assertFalse(rendered.contains("\n"));
    assertFalse(rendered.contains("\r"));
    assertEquals("[a\\x0Ab, c\\x0D\\x0Ad]", rendered);
  }

  @Test
  public void testLongLabelIsTruncated() {
    String label = StringUtils.repeat('x', VisibilityUtils.MAX_LABEL_LENGTH_TO_LOG * 100);
    String rendered = VisibilityUtils.labelsForLogging(Collections.singletonList(label));
    assertEquals("[" + StringUtils.repeat('x', VisibilityUtils.MAX_LABEL_LENGTH_TO_LOG) + "...]",
      rendered);
  }

  @Test
  public void testLabelCountIsCapped() {
    int extra = 1000;
    List<String> labels = new ArrayList<>();
    for (int i = 0; i < VisibilityUtils.MAX_LABELS_TO_LOG + extra; i++) {
      labels.add("label" + i);
    }
    String rendered = VisibilityUtils.labelsForLogging(labels);
    assertTrue(rendered.contains("label" + (VisibilityUtils.MAX_LABELS_TO_LOG - 1)), rendered);
    assertFalse(rendered.contains("label" + VisibilityUtils.MAX_LABELS_TO_LOG), rendered);
    assertTrue(rendered.endsWith(", ... (" + extra + " more)]"), rendered);
  }
}
