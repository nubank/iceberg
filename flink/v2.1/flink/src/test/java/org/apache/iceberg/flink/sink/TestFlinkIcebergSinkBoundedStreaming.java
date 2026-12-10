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
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.legacy.RichParallelSourceFunction;
import org.apache.flink.types.Row;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.MiniFlinkClusterExtension;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Reproduces data loss in {@link IcebergFilesCommitter} when a bounded source runs in streaming
 * mode with checkpoints and its subtasks finish at different times.
 *
 * <p>A writer whose input ends flushes its pending files under {@link
 * IcebergStreamWriter#END_INPUT_CHECKPOINT_ID} (Long.MAX_VALUE). The committer stores them in
 * {@code dataFilesPerCheckpoint} under that key on the next checkpoint, but only commits entries up
 * to the completed checkpoint id, so they stay pending. When another writer finishes later, its
 * files are stored under the same key and replace the earlier ones, which are never committed.
 */
public class TestFlinkIcebergSinkBoundedStreaming extends TestFlinkIcebergSinkBase {

  private static final int PARALLELISM = 3;
  private static final int ROWS_PER_SUBTASK = 10;

  // Checkpoints that have to complete between two subtasks finishing, so that the files of the
  // earlier subtask are already stored under Long.MAX_VALUE when the next one finishes.
  private static final int CHECKPOINTS_BETWEEN_FINISHES = 2;

  // Number of source subtasks that have emitted their rows and returned. Shared across subtasks
  // because the mini cluster runs them in the same JVM.
  private static final AtomicInteger FINISHED_SUBTASKS = new AtomicInteger(0);

  @BeforeEach
  public void before() throws IOException {
    FINISHED_SUBTASKS.set(0);

    this.table =
        CATALOG_EXTENSION
            .catalog()
            .createTable(
                TestFixtures.TABLE_IDENTIFIER,
                SimpleDataUtil.SCHEMA,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name()));

    Configuration config =
        new Configuration(MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    // Default since Flink 1.15, set explicitly because the bug needs checkpoints after the first
    // subtask finishes.
    config.set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, true);

    this.env =
        StreamExecutionEnvironment.getExecutionEnvironment(config)
            .enableCheckpointing(100)
            .setParallelism(PARALLELISM)
            .setMaxParallelism(PARALLELISM);
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

    this.tableLoader = CATALOG_EXTENSION.tableLoader();
  }

  @Test
  public void testSubtasksFinishingAtDifferentTimesCommitAllRows() throws Exception {
    DataStream<Row> dataStream =
        env.addSource(new StaggeredFinishSource(), ROW_TYPE_INFO).setParallelism(PARALLELISM);

    FlinkSink.forRow(dataStream, SimpleDataUtil.FLINK_SCHEMA)
        .table(table)
        .tableLoader(tableLoader)
        .writeParallelism(PARALLELISM)
        .distributionMode(DistributionMode.NONE)
        .append();

    env.execute("Test Iceberg sink with subtasks finishing at different times");

    List<Row> expected = Lists.newArrayList();
    for (int subtask = 0; subtask < PARALLELISM; subtask++) {
      expected.addAll(rowsOf(subtask));
    }

    SimpleDataUtil.assertTableRows(table, convertToRowData(expected));
  }

  private static List<Row> rowsOf(int subtask) {
    List<Row> rows = Lists.newArrayList();
    for (int i = 0; i < ROWS_PER_SUBTASK; i++) {
      rows.add(Row.of(subtask, "subtask-" + subtask + "-row-" + i));
    }

    return rows;
  }

  /**
   * A bounded source whose subtasks finish one at a time, in subtask order, with {@link
   * #CHECKPOINTS_BETWEEN_FINISHES} completed checkpoints between two finishes. Each subtask emits
   * all of its rows right before finishing, so no checkpoint covers them and its writer flushes
   * them under Long.MAX_VALUE.
   */
  private static class StaggeredFinishSource extends RichParallelSourceFunction<Row>
      implements CheckpointListener {

    private final AtomicInteger completedCheckpoints = new AtomicInteger(0);
    private volatile boolean running = true;

    @Override
    public void run(SourceContext<Row> ctx) throws Exception {
      int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();

      // Wait for every earlier subtask to finish.
      while (running && FINISHED_SUBTASKS.get() < subtask) {
        Thread.sleep(10);
      }

      // Then let checkpoints complete, so the committer moves the earlier subtask's files into its
      // checkpoint state under Long.MAX_VALUE.
      if (subtask > 0) {
        int checkpointToAwait = completedCheckpoints.get() + CHECKPOINTS_BETWEEN_FINISHES;
        while (running && completedCheckpoints.get() < checkpointToAwait) {
          Thread.sleep(10);
        }
      }

      synchronized (ctx.getCheckpointLock()) {
        for (Row row : rowsOf(subtask)) {
          ctx.collect(row);
        }
      }

      FINISHED_SUBTASKS.incrementAndGet();
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      completedCheckpoints.incrementAndGet();
    }

    @Override
    public void cancel() {
      running = false;
    }
  }
}
