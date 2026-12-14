<%--
/**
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
--%>
<%@ page contentType="text/html;charset=UTF-8"
         import="org.apache.hadoop.util.StringUtils.TraditionalBinaryPrefix" %>
<%@ page import="org.apache.hadoop.hbase.regionserver.RowCache" %>

<%-- Template for rendering the Row Cache tab in RegionServer Status page. --%>

<%
  RowCache rowCache = (RowCache) request.getAttribute("rowCache");
  if (rowCache == null || !rowCache.isEnabled()) { %>
<p>Row cache is disabled. Set row.cache.size to a value greater than 0 to enable it.</p>
<% } else {
    long hitCount = rowCache.getHitCount();
    long missCount = rowCache.getMissCount();
    long requestCount = hitCount + missCount;
%>
<table class="table table-striped">
  <tr>
    <th>Attribute</th>
    <th>Value</th>
    <th>Description</th>
  </tr>
  <tr>
    <td>Size</td>
    <td><%= TraditionalBinaryPrefix.long2String(rowCache.getSize(), "B", 1) %></td>
    <td>Current size of row cache in use</td>
  </tr>
  <tr>
    <td>Free</td>
    <td><%= TraditionalBinaryPrefix.long2String(rowCache.getMaxSize() - rowCache.getSize(), "B", 1) %></td>
    <td>The total free memory currently available to store more cache entries</td>
  </tr>
  <tr>
    <td>Count</td>
    <td><%= String.format("%,d", rowCache.getCount()) %></td>
    <td>The number of rows in row cache</td>
  </tr>
  <tr>
    <td>Evicted Rows</td>
    <td><%= String.format("%,d", rowCache.getEvictedRowCount()) %></td>
    <td>The number of rows evicted because the row cache was full</td>
  </tr>
  <tr>
    <td>Invalidated Rows</td>
    <td><%= String.format("%,d", rowCache.getInvalidatedRowCount()) %></td>
    <td>The number of rows removed by mutations of the rows, by closing their regions or because their cells expired</td>
  </tr>
  <tr>
    <td>Too Large Rows</td>
    <td><%= String.format("%,d", rowCache.getTooLargeRowCount()) %></td>
    <td>The number of rows not cached because they were larger than <%= TraditionalBinaryPrefix.long2String(rowCache.getMaxRowSize(), "B", 1) %>,
      <%= new java.text.DecimalFormat("0.##").format(100.0 / RowCache.MAX_ROW_SIZE_DIVISOR) %>% of the
      <%= TraditionalBinaryPrefix.long2String(rowCache.getMaxSize(), "B", 1) %> row cache</td>
  </tr>
  <tr>
    <td>Hits</td>
    <td><%= String.format("%,d", hitCount) %></td>
    <td>The number of requests that were cache hits</td>
  </tr>
  <tr>
    <td>Misses</td>
    <td><%= String.format("%,d", missCount) %></td>
    <td>The number of requests that were cache misses</td>
  </tr>
  <tr>
    <td>Uncacheable Gets</td>
    <td><%= String.format("%,d", rowCache.getUncacheableGetCount()) %></td>
    <td>The number of Gets not served by the row cache because of their conditions, such as a filter or a subset of the columns, although their tables enable the row cache</td>
  </tr>
  <tr>
    <td>All Time Hit Ratio</td>
    <td><%= requestCount == 0 ? "-" : String.format("%,.2f%%", hitCount * 100.0 / requestCount) %></td>
    <td>Hit Count divided by total requests count</td>
  </tr>
</table>
<p>Row cache is a separate cache distinct from block cache.</p>
<% } %>
