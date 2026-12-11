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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
 * End-to-end reproduction on a MiniCluster: a bounded source in streaming mode where one source
 * subtask finishes early while another keeps running across checkpoints.
 *
 * <p>The writer chained to the early subtask flushes its last files with END_INPUT_CHECKPOINT_ID
 * (Long.MAX_VALUE). A checkpoint then moves them into the committer's dataFilesPerCheckpoint under
 * that key, but does not commit them (MAX_VALUE is never "up to" a real checkpoint). When the
 * second writer finishes, its files are put under the same key and replace the first writer's
 * files.
 *
 * <p>The late writer does not need to have any data. IcebergStreamWriter#endInput() always emits a
 * FlinkWriteResult under END_INPUT_CHECKPOINT_ID, which is empty if the writer has no new rows (for
 * example, because its rows were already flushed and committed with an earlier checkpoint). The
 * committer writes a manifest for that empty result and puts it under the same key, which also
 * replaces the early writer's files. A fix must merge into the pending END_INPUT_CHECKPOINT_ID
 * entry, not only handle the case where both writers have data.
 *
 * <p>Race window of the workaround (execution.checkpointing.checkpoints-after-tasks-finish =
 * false): Flink then does not trigger checkpoints after the JobManager knows that a task is
 * FINISHED. But a checkpoint that is triggered while the JobManager still sees the early task as
 * RUNNING (between the task's end of input and the FINISHED state update) can still complete. Its
 * barrier reaches the committer after the early writer's END_INPUT_CHECKPOINT_ID result, so that
 * result is moved into dataFilesPerCheckpoint and is not committed. All later checkpoints are
 * refused ("Some tasks of the job have already finished and checkpointing with finished tasks is
 * not enabled"), but the late writer's endInput() still replaces the pending entry. This was seen
 * in this test when subtask 0 finished at job start, at the same time as the first checkpoint
 * trigger. To test the workaround without that race, subtask 0 finishes only after a checkpoint has
 * completed, and MIN_PAUSE_BETWEEN_CHECKPOINTS delays the next trigger. In production the window is
 * short (milliseconds per finishing task), but it is not zero, so the workaround reduces the risk
 * but does not remove it.
 */
public class TestFlinkIcebergSinkEarlyFinishedSubtasks extends TestFlinkIcebergSinkBase {

  private static final int PARALLELISM = 2;
  private static final AtomicBoolean EARLY_SUBTASK_FINISHED = new AtomicBoolean(false);
  // Checkpoints that subtask 1 saw complete after subtask 0 had finished.
  private static final AtomicInteger CHECKPOINTS_AFTER_EARLY_FINISH = new AtomicInteger(0);

  @BeforeEach
  public void before() {
    EARLY_SUBTASK_FINISHED.set(false);
    CHECKPOINTS_AFTER_EARLY_FINISH.set(0);

    this.table =
        CATALOG_EXTENSION
            .catalog()
            .createTable(
                TestFixtures.TABLE_IDENTIFIER,
                SimpleDataUtil.SCHEMA,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name()));

    this.tableLoader = CATALOG_EXTENSION.tableLoader();
  }

  /** Default Flink behavior (since 1.15): checkpoints continue after some tasks finish. */
  @Test
  public void testDataOfEarlyFinishedSubtaskIsCommitted() throws Exception {
    runJob(true, TimeUnit.SECONDS.toMillis(30));

    assertThat(CHECKPOINTS_AFTER_EARLY_FINISH.get())
        .as("A checkpoint must happen between the two subtasks finishing")
        .isGreaterThanOrEqualTo(2);
    // Fails today: only "subtask-1" is in the table.
    assertBothRowsCommitted();
  }

  /**
   * Workaround: with checkpoints-after-tasks-finish disabled, Flink takes no checkpoint once the
   * first task has finished. Both MAX_VALUE results stay in the committer's buffer for the same key
   * and are committed together in endInput(), so no data is lost.
   */
  @Test
  public void testDataOfEarlyFinishedSubtaskIsCommittedWithoutCheckpointsAfterTasksFinish()
      throws Exception {
    // Subtask 1 keeps running for 2 s (20 checkpoint intervals) after subtask 0 has finished.
    runJob(false, TimeUnit.SECONDS.toMillis(2));

    assertBothRowsCommitted();
    assertThat(CHECKPOINTS_AFTER_EARLY_FINISH.get())
        .as("No checkpoint must happen after a task has finished")
        .isZero();
  }

  private void runJob(boolean checkpointsAfterTasksFinish, long checkpointWaitMs) throws Exception {
    Configuration config =
        new Configuration(MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    config.set(
        CheckpointingOptions.ENABLE_CHECKPOINTS_AFTER_TASKS_FINISH, checkpointsAfterTasksFinish);
    // Subtask 0 finishes right after a checkpoint completes. The pause makes sure that no new
    // checkpoint is triggered while subtask 0 is finishing, so the JobManager knows the task is
    // FINISHED before the next trigger attempt.
    config.set(CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS, Duration.ofMillis(500));

    this.env =
        StreamExecutionEnvironment.getExecutionEnvironment(config)
            .enableCheckpointing(100)
            .setParallelism(PARALLELISM)
            .setMaxParallelism(PARALLELISM);

    DataStream<Row> dataStream =
        env.addSource(new UnevenlyFinishingSource(checkpointWaitMs), ROW_TYPE_INFO)
            .setParallelism(PARALLELISM);

    // Same parallelism and DistributionMode.NONE: the writer is chained to the source.
    FlinkSink.forRow(dataStream, SimpleDataUtil.FLINK_SCHEMA)
        .table(table)
        .tableLoader(tableLoader)
        .writeParallelism(PARALLELISM)
        .distributionMode(DistributionMode.NONE)
        .append();

    env.execute("Test early finished subtasks");
  }

  private void assertBothRowsCommitted() throws Exception {
    List<Row> expected = Lists.newArrayList(Row.of(0, "subtask-0"), Row.of(1, "subtask-1"));
    SimpleDataUtil.assertTableRows(table, convertToRowData(expected));
  }

  /**
   * Subtask 0 waits for the first completed checkpoint, then emits one row and finishes. Subtask 1
   * emits one row, then waits until two checkpoints complete after subtask 0 has finished (or until
   * checkpointWaitMs passes), and then finishes.
   */
  private static class UnevenlyFinishingSource extends RichParallelSourceFunction<Row>
      implements CheckpointListener {

    private static final long MAX_WAIT_FOR_EARLY_FINISH_MS = TimeUnit.SECONDS.toMillis(30);

    private final long checkpointWaitMs;
    private final AtomicInteger completedCheckpoints = new AtomicInteger(0);
    private volatile boolean running = true;

    UnevenlyFinishingSource(long checkpointWaitMs) {
      this.checkpointWaitMs = checkpointWaitMs;
    }

    @Override
    public void run(SourceContext<Row> ctx) throws Exception {
      int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
      long earlyFinishDeadline = System.currentTimeMillis() + MAX_WAIT_FOR_EARLY_FINISH_MS;

      if (subtask == 0) {
        // Do not finish while the first checkpoint is being triggered: that race would put a
        // checkpoint between the two END_INPUT flushes even with checkpoints-after-tasks-finish
        // disabled.
        while (running
            && completedCheckpoints.get() < 1
            && System.currentTimeMillis() < earlyFinishDeadline) {
          Thread.sleep(1);
        }

        synchronized (ctx.getCheckpointLock()) {
          ctx.collect(Row.of(subtask, "subtask-" + subtask));
        }

        EARLY_SUBTASK_FINISHED.set(true);
        return;
      }

      synchronized (ctx.getCheckpointLock()) {
        ctx.collect(Row.of(subtask, "subtask-" + subtask));
      }

      while (running
          && !EARLY_SUBTASK_FINISHED.get()
          && System.currentTimeMillis() < earlyFinishDeadline) {
        Thread.sleep(10);
      }

      int base = completedCheckpoints.get();
      long checkpointDeadline = System.currentTimeMillis() + checkpointWaitMs;
      while (running
          && completedCheckpoints.get() < base + 2
          && System.currentTimeMillis() < checkpointDeadline) {
        Thread.sleep(10);
      }

      CHECKPOINTS_AFTER_EARLY_FINISH.set(completedCheckpoints.get() - base);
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
