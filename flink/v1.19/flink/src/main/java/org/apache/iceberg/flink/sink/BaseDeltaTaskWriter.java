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
package org.apache.iceberg.flink.sink;

import java.io.IOException;
import java.util.Set;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.deletes.DeleteGranularity;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.flink.RowDataWrapper;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.ClusteredPositionDeleteWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.FileAppenderFactory;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * Base delta task writer for Flink that uses position deletes only.
 * This writer tracks inserted rows and uses position deletes to handle updates and deletes.
 * 
 * IMPORTANT: For DELETE/UPDATE operations, the input rows MUST include metadata columns:
 * - FILE_PATH (MetadataColumns.FILE_PATH.name())
 * - ROW_POSITION (MetadataColumns.ROW_POSITION.name())
 * 
 * These columns should be added during the scan/read phase before rows reach this writer.
 */
abstract class BaseDeltaTaskWriter extends BaseTaskWriter<RowData> {

  private final Schema schema;
  private final RowDataWrapper wrapper;
  private final boolean upsert;
  private final int filePathOrdinal;
  private final int rowPositionOrdinal;

  BaseDeltaTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileAppenderFactory<RowData> appenderFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      Schema schema,
      RowType flinkSchema,
      Set<Integer> equalityFieldIds,
      boolean upsert) {
    super(spec, format, appenderFactory, fileFactory, io, targetFileSize);
    this.schema = schema;
    this.wrapper = new RowDataWrapper(flinkSchema, schema.asStruct());
    this.upsert = upsert;
    
    // Find the ordinals for metadata columns in the Flink schema
    this.filePathOrdinal = findFieldOrdinal(flinkSchema, MetadataColumns.FILE_PATH.name());
    this.rowPositionOrdinal = findFieldOrdinal(flinkSchema, MetadataColumns.ROW_POSITION.name());
  }
  
  private int findFieldOrdinal(RowType rowType, String fieldName) {
    for (int i = 0; i < rowType.getFieldCount(); i++) {
      if (rowType.getFieldNames().get(i).equals(fieldName)) {
        return i;
      }
    }
    return -1; // Not found
  }

  abstract RowDataPositionDeltaWriter route(RowData row);

  RowDataWrapper wrapper() {
    return wrapper;
  }

  @Override
  public void write(RowData row) throws IOException {
    RowDataPositionDeltaWriter writer = route(row);

    switch (row.getRowKind()) {
      case INSERT:
      case UPDATE_AFTER:
        // For position deletes, we need file path and position metadata
        // In a real implementation, this would come from row metadata
        writer.write(row);
        break;

      case UPDATE_BEFORE:
        if (upsert) {
          break; // UPDATE_BEFORE is not necessary for UPSERT
        }
        // For position delete, we need the file path and position
        // This would typically come from metadata columns
        writer.delete(row);
        break;
        
      case DELETE:
        writer.delete(row);
        break;

      default:
        throw new UnsupportedOperationException("Unknown row kind: " + row.getRowKind());
    }
  }

  /**
   * Position-only delta writer that uses position deletes instead of equality deletes.
   */
  protected class RowDataPositionDeltaWriter implements java.io.Closeable {
    private final PartitionKey partitionKey;
    private final RollingFileWriter dataWriter;
    private final ClusteredPositionDeleteWriter<RowData> posDeleteWriter;
    private final PositionDelete<RowData> positionDelete;

    RowDataPositionDeltaWriter(PartitionKey partition) {
      this.partitionKey = partition;
      this.dataWriter = new RollingFileWriter(partition);
      this.posDeleteWriter =
          new ClusteredPositionDeleteWriter<>(
              appenderFactory,
              fileFactory,
              io(),
              targetFileSize(),
              DeleteGranularity.FILE);
      this.positionDelete = PositionDelete.create();
    }

    public void write(RowData row) throws IOException {
      dataWriter.write(row);
    }

    /**
     * Write a position delete for the given row.
     * Extracts file path and position from metadata columns in the row.
     */
    public void delete(RowData row) throws IOException {
      // Extract metadata columns from the row
      if (filePathOrdinal < 0 || rowPositionOrdinal < 0) {
        throw new UnsupportedOperationException(
            "Position delete requires file path and position metadata columns. "
            + "Rows must include " + MetadataColumns.FILE_PATH.name() + " and "
            + MetadataColumns.ROW_POSITION.name() + " columns in the schema. "
            + "These should be added during the scan phase.");
      }
      
      // Extract file path and position from row
      String filePath = row.getString(filePathOrdinal).toString();
      long position = row.getLong(rowPositionOrdinal);
      
      // Create position delete (with null row data for lightweight delete)
      positionDelete.set(filePath, position, null);
      
      // Write the position delete
      posDeleteWriter.write(positionDelete, spec(), partitionKey);
    }

    @Override
    public void close() throws IOException {
      try {
        if (dataWriter != null) {
          dataWriter.close();
        }
        
        if (posDeleteWriter != null) {
          posDeleteWriter.close();
          DeleteWriteResult result = posDeleteWriter.result();
          completedDeleteFiles.addAll(result.deleteFiles());
          referencedDataFiles.addAll(result.referencedDataFiles());
        }
      } catch (IOException | RuntimeException e) {
        setFailure(e);
        throw e;
      }
    }
  }
}
