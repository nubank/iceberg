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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.legacy.RichParallelSourceFunction;
import org.apache.flink.types.Row;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Parameter;
import org.apache.iceberg.ParameterizedTestExtension;
import org.apache.iceberg.Parameters;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.MiniFlinkClusterExtension;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Checks that {@link IcebergSink} commits the data of every writer when a bounded source runs in
 * streaming mode with checkpoints and its subtasks finish at different times.
 *
 * <p>This is the scenario in which {@link FlinkSink} loses data: its {@link IcebergFilesCommitter}
 * keeps the files of a writer that reached end of input under END_INPUT_CHECKPOINT_ID
 * (Long.MAX_VALUE), and a writer that finishes later, after a checkpoint, replaces them. {@link
 * IcebergSink} collects the results of all writers in {@link IcebergWriteAggregator} and attaches
 * them to the next checkpoint, so it should not lose any of them.
 */
@ExtendWith(ParameterizedTestExtension.class)
public class TestIcebergSinkBoundedStreaming extends TestFlinkIcebergSinkBase {

  private static final int PARALLELISM = 3;
  private static final int ROWS_PER_SUBTASK = 10;

  // Checkpoints that have to complete between two subtasks finishing. With FlinkSink, this is what
  // lets a later subtask replace the files of an earlier one.
  private static final int CHECKPOINTS_BETWEEN_FINISHES = 2;

  // Number of source subtasks that have emitted their rows and returned. Shared across subtasks
  // because the mini cluster runs them in the same JVM.
  private static final AtomicInteger FINISHED_SUBTASKS = new AtomicInteger(0);
  private static final AtomicInteger INJECTED_FAILURES = new AtomicInteger(0);

  // Subtasks that have already emitted their rows. On restore, Flink restarts the finished
  // subtasks of an operator that is not fully finished, with empty state. A split based source
  // (FLIP-27) does not read finished splits again because the enumerator keeps track of them. This
  // set plays that role, so that a restarted subtask does not emit its rows twice.
  private static final Set<Integer> EMITTED_SUBTASKS = ConcurrentHashMap.newKeySet();

  @Parameter(index = 0)
  private boolean unalignedCheckpoints;

  @Parameters(name = "unalignedCheckpoints = {0}")
  public static Object[][] parameters() {
    return new Object[][] {{false}, {true}};
  }

  @BeforeEach
  public void before() throws IOException {
    FINISHED_SUBTASKS.set(0);
    INJECTED_FAILURES.set(0);
    EMITTED_SUBTASKS.clear();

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
    // Default since Flink 1.15, set explicitly because the scenario needs checkpoints after the
    // first subtask finishes.
    config.set(CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, true);
    config.set(CheckpointingOptions.ENABLE_UNALIGNED, unalignedCheckpoints);
    // Allow one restart for the failover test.
    config.set(
        RestartStrategyOptions.RESTART_STRATEGY,
        RestartStrategyOptions.RestartStrategyType.FIXED_DELAY.getMainValue());
    config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
    config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);

    this.env =
        StreamExecutionEnvironment.getExecutionEnvironment(config)
            .enableCheckpointing(100)
            .setParallelism(PARALLELISM)
            .setMaxParallelism(PARALLELISM);
    env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

    this.tableLoader = CATALOG_EXTENSION.tableLoader();
  }

  @TestTemplate
  public void testSubtasksFinishingAtDifferentTimesCommitAllRows() throws Exception {
    runJob(false);

    assertAllRowsCommittedOnce();
  }

  /**
   * The last subtask fails once after the earlier subtasks have finished and their files were
   * checkpointed. The job restores from the latest checkpoint, the finished subtasks do not run
   * again, and every row must be committed exactly once.
   */
  @TestTemplate
  public void testFailoverAfterSubtasksFinished() throws Exception {
    runJob(true);

    assertThat(INJECTED_FAILURES).as("The job must have restarted once").hasValue(1);
    assertAllRowsCommittedOnce();
  }

  private void runJob(boolean failLastSubtaskOnce) throws Exception {
    DataStream<Row> dataStream =
        env.addSource(new StaggeredFinishSource(failLastSubtaskOnce), ROW_TYPE_INFO)
            .setParallelism(PARALLELISM);

    IcebergSink.forRow(dataStream, SimpleDataUtil.FLINK_SCHEMA)
        .table(table)
        .tableLoader(tableLoader)
        .writeParallelism(PARALLELISM)
        .distributionMode(DistributionMode.NONE)
        .append();

    env.execute("Test Iceberg sink with subtasks finishing at different times");
  }

  private void assertAllRowsCommittedOnce() throws IOException {
    List<Row> expected = Lists.newArrayList();
    for (int subtask = 0; subtask < PARALLELISM; subtask++) {
      expected.addAll(rowsOf(subtask));
    }

    SimpleDataUtil.assertTableRows(table, convertToRowData(expected));
    // assertTableRows compares sets of rows, so check the count to catch duplicates.
    table.refresh();
    assertThat(table.currentSnapshot().summary())
        .containsEntry(SnapshotSummary.TOTAL_RECORDS_PROP, String.valueOf(expected.size()));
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
   * all of its rows right before finishing, so no checkpoint covers them and its writer only
   * flushes them at end of input. Optionally, the last subtask fails once instead of emitting its
   * rows.
   */
  private static class StaggeredFinishSource extends RichParallelSourceFunction<Row>
      implements CheckpointListener {

    private final boolean failLastSubtaskOnce;
    private final AtomicInteger completedCheckpoints = new AtomicInteger(0);
    private volatile boolean running = true;

    StaggeredFinishSource(boolean failLastSubtaskOnce) {
      this.failLastSubtaskOnce = failLastSubtaskOnce;
    }

    @Override
    public void run(SourceContext<Row> ctx) throws Exception {
      int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
      if (EMITTED_SUBTASKS.contains(subtask)) {
        return;
      }

      // Wait for every earlier subtask to finish.
      while (running && FINISHED_SUBTASKS.get() < subtask) {
        Thread.sleep(10);
      }

      // Then let checkpoints complete after the earlier subtask finished.
      if (subtask > 0) {
        int checkpointToAwait = completedCheckpoints.get() + CHECKPOINTS_BETWEEN_FINISHES;
        while (running && completedCheckpoints.get() < checkpointToAwait) {
          Thread.sleep(10);
        }
      }

      if (failLastSubtaskOnce
          && subtask == PARALLELISM - 1
          && getRuntimeContext().getTaskInfo().getAttemptNumber() == 0) {
        INJECTED_FAILURES.incrementAndGet();
        throw new RuntimeException("Injected failure after the other subtasks finished");
      }

      synchronized (ctx.getCheckpointLock()) {
        for (Row row : rowsOf(subtask)) {
          ctx.collect(row);
        }
      }

      EMITTED_SUBTASKS.add(subtask);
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
