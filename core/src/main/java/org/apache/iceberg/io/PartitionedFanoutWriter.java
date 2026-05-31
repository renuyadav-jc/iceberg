/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.io;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

public abstract class PartitionedFanoutWriter<T> extends BaseTaskWriter<T> {
  private final Map<PartitionKey, RollingFileWriter> writers;
  private final int maxOpenPartitionWriters;

  protected PartitionedFanoutWriter(
      PartitionSpec spec,
      FileFormat format,
      FileAppenderFactory<T> appenderFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize) {
    this(spec, format, appenderFactory, fileFactory, io, targetFileSize, 0);
  }

  /**
   * @param maxOpenPartitionWriters maximum open partition writers; {@code 0} or negative means
   *     unlimited (same as legacy behavior)
   */
  protected PartitionedFanoutWriter(
      PartitionSpec spec,
      FileFormat format,
      FileAppenderFactory<T> appenderFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      int maxOpenPartitionWriters) {
    super(spec, format, appenderFactory, fileFactory, io, targetFileSize);
    int maxOpen = Math.max(0, maxOpenPartitionWriters);
    this.maxOpenPartitionWriters = maxOpen;
    this.writers =
        maxOpen > 0 ? new LinkedHashMap<>(16, 0.75f, true) : Maps.newHashMap();
  }

  /**
   * Create a PartitionKey from the values in row.
   *
   * <p>Any PartitionKey returned by this method can be reused by the implementation.
   *
   * @param row a data row
   */
  protected abstract PartitionKey partition(T row);

  @Override
  public void write(T row) throws IOException {
    PartitionKey partitionKey = partition(row);

    RollingFileWriter writer = writers.get(partitionKey);
    if (writer == null) {
      while (maxOpenPartitionWriters > 0 && writers.size() >= maxOpenPartitionWriters) {
        evictLeastRecentlyUsedWriter();
      }
      // NOTICE: we need to copy a new partition key here, in case of messing up the keys in
      // writers.
      PartitionKey copiedKey = partitionKey.copy();
      writer = new RollingFileWriter(copiedKey);
      writers.put(copiedKey, writer);
    }

    writer.write(row);
  }

  private void evictLeastRecentlyUsedWriter() throws IOException {
    Iterator<Map.Entry<PartitionKey, RollingFileWriter>> it = writers.entrySet().iterator();
    Preconditions.checkState(it.hasNext(), "Expected a non-empty writers map");
    Map.Entry<PartitionKey, RollingFileWriter> eldest = it.next();
    eldest.getValue().close();
    it.remove();
  }

  @Override
  public void close() throws IOException {
    if (!writers.isEmpty()) {
      // Snapshot values: access-order LinkedHashMap + keySet iteration + get(key) can throw
      // ConcurrentModificationException because get records access and invalidates iterators.
      for (RollingFileWriter writer : new ArrayList<>(writers.values())) {
        writer.close();
      }
      writers.clear();
    }
  }
}
