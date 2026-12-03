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
package org.apache.iceberg.spark.actions;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.spark.SparkWriteOptions;
import org.apache.iceberg.spark.TestBase;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Proof of concept: a row-level DELETE planned before a compaction can still commit after the
 * compaction, by translating its deletion vector through the {@code _row_id} values that the
 * rewrite preserved. No compaction map and no table metadata beyond v3 row lineage are used.
 */
class TestRowLineageDeleteTranslation extends TestBase {

  private static final HadoopTables TABLES = new HadoopTables(new Configuration());
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), optional(2, "data", Types.StringType.get()));
  private static final int NUM_FILES = 4;
  private static final int ROWS_PER_FILE = 25_000;

  enum Strategy {
    BINPACK,
    BINPACK_SORTED_TABLE,
    SORT,
    ZORDER
  }

  @TempDir private File tableDir;
  private String tableLocation;

  @BeforeAll
  static void disableAdaptiveExecution() {
    spark.conf().set(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false");
  }

  @BeforeEach
  void setupTableLocation() {
    this.tableLocation = tableDir.toURI().toString();
  }

  @ParameterizedTest
  @EnumSource(Strategy.class)
  void deleteCommitsAfterConcurrentCompaction(Strategy strategy) throws IOException {
    Table table =
        TABLES.create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"),
            tableLocation);
    spark
        .range(0, (long) NUM_FILES * ROWS_PER_FILE)
        .selectExpr("id", "md5(cast(id as string)) as data")
        .repartition(NUM_FILES)
        .sortWithinPartitions("id")
        .write()
        .format("iceberg")
        .mode("append")
        .option(SparkWriteOptions.USE_TABLE_DISTRIBUTION_AND_ORDERING, "false")
        .save(tableLocation);
    table.refresh();

    DataFile target = Lists.newArrayList(table.currentSnapshot().addedDataFiles(table.io())).get(0);

    // an earlier delete, so the compaction drops some rows of the target file
    List<Long> earlierPositions = positions(snapshotRows(table, target, "id % 11 = 0"));
    commitDeletes(table, target, earlierPositions, table.currentSnapshot().snapshotId());
    table.refresh();

    // the DML plans against this snapshot and deletes rows of the target file
    Snapshot dmlStart = table.currentSnapshot();
    List<Row> victims = snapshotRows(table, target, "id % 7 = 0");
    Set<Long> deletedIds = victims.stream().map(row -> row.getLong(2)).collect(Collectors.toSet());
    Set<Long> deletedRowIds =
        victims.stream().map(row -> row.getLong(1)).collect(Collectors.toSet());
    Map<Long, Long> rowIdsBefore = rowIdsById(table);
    RowDelta staleDelete =
        rowDelta(table, target.location(), positions(victims), dmlStart.snapshotId());

    // a concurrent compaction commits first
    long totalBytes =
        Lists.newArrayList(table.newScan().planFiles()).stream()
            .mapToLong(task -> task.file().fileSizeInBytes())
            .sum();
    RewriteDataFiles rewrite =
        SparkActions.get(spark)
            .rewriteDataFiles(table)
            .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
            .option(RewriteDataFiles.TARGET_FILE_SIZE_BYTES, String.valueOf(totalBytes / 4));
    switch (strategy) {
      case BINPACK -> rewrite.binPack();
      case BINPACK_SORTED_TABLE -> {
        table.replaceSortOrder().asc("data").commit();
        rewrite.binPack();
      }
      case SORT -> rewrite.sort(SortOrder.builderFor(SCHEMA).asc("data").build());
      case ZORDER -> rewrite.zOrder("data", "id");
    }

    rewrite.execute();
    table.refresh();
    Snapshot replace = table.currentSnapshot();
    assertThat(replace.operation()).isEqualTo(DataOperations.REPLACE);

    // today the DML loses
    assertThatThrownBy(staleDelete::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    // translate by _row_id and commit against the replace snapshot
    long startNanos = System.nanoTime();
    Snapshot found = findReplace(table, target.location(), dmlStart.snapshotId());
    assertThat(found.snapshotId()).isEqualTo(replace.snapshotId());
    List<String> outputs =
        Lists.newArrayList(found.addedDataFiles(table.io())).stream()
            .map(ContentFile::location)
            .collect(Collectors.toList());
    List<Row> landed =
        spark
            .read()
            .format("iceberg")
            .option(SparkReadOptions.VERSION_AS_OF, String.valueOf(found.snapshotId()))
            .load(tableLocation)
            .where(col("_file").isin(outputs.toArray()))
            .select("_file", "_pos", "_row_id")
            .where(col("_row_id").isin(deletedRowIds.toArray()))
            .collectAsList();
    assertThat(landed)
        .as("Every deleted row must be found exactly once in the outputs")
        .hasSize(deletedRowIds.size());

    Map<String, List<Long>> positionsByOutput = Maps.newHashMap();
    for (Row row : landed) {
      positionsByOutput
          .computeIfAbsent(row.getString(0), file -> Lists.newArrayList())
          .add(row.getLong(1));
    }

    RowDelta translated = table.newRowDelta();
    for (Map.Entry<String, List<Long>> entry : positionsByOutput.entrySet()) {
      writeDV(table, entry.getKey(), entry.getValue()).forEach(translated::addDeletes);
    }

    translated
        .validateFromSnapshot(found.snapshotId())
        .validateDataFilesExist(positionsByOutput.keySet())
        .validateDeletedFiles()
        .validateNoConflictingDeleteFiles()
        .validateNoConflictingDataFiles()
        .commit();
    long translationMillis = (System.nanoTime() - startNanos) / 1_000_000;

    // the result equals running the DELETE without the compaction
    table.refresh();
    Map<Long, Long> rowIdsAfter = rowIdsById(table);
    Map<Long, Long> expected = Maps.newHashMap(rowIdsBefore);
    deletedIds.forEach(expected::remove);
    assertThat(rowIdsAfter).isEqualTo(expected);

    System.out.printf(
        "%s: deleted %d rows of 1 source file; they landed in %d of %d outputs;"
            + " source file needs %d position runs; translation + commit %d ms;"
            + " _row_id bounds on outputs: %s%n",
        strategy,
        deletedRowIds.size(),
        positionsByOutput.size(),
        outputs.size(),
        positionRuns(table, found, target, dmlStart),
        translationMillis,
        hasRowIdBounds(table, found));
  }

  private Snapshot findReplace(Table table, String file, long dmlStartSnapshotId) {
    for (Snapshot snapshot :
        SnapshotUtil.ancestorsBetween(
            table, table.currentSnapshot().snapshotId(), dmlStartSnapshotId)) {
      if (DataOperations.REPLACE.equals(snapshot.operation())) {
        for (DataFile removed : snapshot.removedDataFiles(table.io())) {
          if (removed.location().equals(file)) {
            return snapshot;
          }
        }
      }
    }

    throw new IllegalStateException("No replace snapshot removed " + file);
  }

  /**
   * Counts the contiguous (source position, output position) runs needed to map the live rows of
   * the source file, which is the size an order-preserving compaction map would have.
   */
  private long positionRuns(Table table, Snapshot replace, DataFile source, Snapshot dmlStart) {
    List<Row> sourceRows =
        spark
            .read()
            .format("iceberg")
            .option(SparkReadOptions.VERSION_AS_OF, String.valueOf(dmlStart.snapshotId()))
            .load(tableLocation)
            .where(col("_file").equalTo(source.location()))
            .select("_pos", "_row_id")
            .orderBy("_pos")
            .collectAsList();
    Map<Long, Row> outputByRowId = Maps.newHashMap();
    for (Row row :
        spark
            .read()
            .format("iceberg")
            .option(SparkReadOptions.VERSION_AS_OF, String.valueOf(replace.snapshotId()))
            .load(tableLocation)
            .select("_row_id", "_file", "_pos")
            .collectAsList()) {
      outputByRowId.put(row.getLong(0), row);
    }

    // rows already deleted in the source are skipped, as a map can use the source DV for gaps
    long runs = 0;
    String lastFile = null;
    long lastOutputPos = -2;
    for (Row row : sourceRows) {
      Row output = outputByRowId.get(row.getLong(1));
      boolean continues =
          output.getString(1).equals(lastFile) && output.getLong(2) == lastOutputPos + 1;
      if (!continues) {
        runs += 1;
      }

      lastFile = output.getString(1);
      lastOutputPos = output.getLong(2);
    }

    return runs;
  }

  private boolean hasRowIdBounds(Table table, Snapshot replace) {
    for (DataFile file : replace.addedDataFiles(table.io())) {
      if (file.lowerBounds() == null
          || !file.lowerBounds().containsKey(MetadataColumns.ROW_ID.fieldId())) {
        return false;
      }
    }

    return true;
  }

  private List<Row> snapshotRows(Table table, DataFile file, String filter) {
    return spark
        .read()
        .format("iceberg")
        .option(
            SparkReadOptions.VERSION_AS_OF, String.valueOf(table.currentSnapshot().snapshotId()))
        .load(tableLocation)
        .where(col("_file").equalTo(file.location()))
        .where(filter)
        .select("_pos", "_row_id", "id")
        .collectAsList();
  }

  private Map<Long, Long> rowIdsById(Table table) {
    Dataset<Row> rows = spark.read().format("iceberg").load(tableLocation).select("id", "_row_id");
    Map<Long, Long> result = Maps.newHashMap();
    for (Row row : rows.collectAsList()) {
      result.put(row.getLong(0), row.getLong(1));
    }

    return result;
  }

  private static List<Long> positions(List<Row> rows) {
    return rows.stream().map(row -> row.getLong(0)).collect(Collectors.toList());
  }

  private void commitDeletes(Table table, DataFile file, List<Long> positions, long startSnapshotId)
      throws IOException {
    rowDelta(table, file.location(), positions, startSnapshotId).commit();
  }

  private RowDelta rowDelta(Table table, String file, List<Long> positions, long startSnapshotId)
      throws IOException {
    RowDelta rowDelta = table.newRowDelta();
    writeDV(table, file, positions).forEach(rowDelta::addDeletes);
    Set<String> referenced = Sets.newHashSet(file);
    return rowDelta
        .validateFromSnapshot(startSnapshotId)
        .validateDataFilesExist(referenced)
        .validateDeletedFiles()
        .validateNoConflictingDeleteFiles()
        .validateNoConflictingDataFiles();
  }

  private List<DeleteFile> writeDV(Table table, String file, List<Long> positions)
      throws IOException {
    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, System.nanoTime()).format(FileFormat.PUFFIN).build();
    DVFileWriter writer = new BaseDVFileWriter(fileFactory, path -> null);
    try (DVFileWriter closeableWriter = writer) {
      for (long position : positions) {
        closeableWriter.delete(file, position, table.spec(), null);
      }
    }

    return writer.result().deleteFiles();
  }
}
