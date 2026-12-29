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
 *
 * Modified by Datazip Inc. in 2026
 */

package io.olake.fusion.optimizing.plan;

import io.olake.fusion.FusionTable;
import io.olake.fusion.ServerTableIdentifier;
import io.olake.fusion.config.OptimizingConfig;
import io.olake.fusion.io.AuthenticatedFileIO;
import io.olake.fusion.optimizing.OptimizingType;
import io.olake.fusion.table.TableIdentifier;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.util.Pair;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** File-level contracts for Lite, Medium and Full, independent of scheduling triggers. */
public class TestRunTypeFileSelection {
  private static final long MB = 1024 * 1024;

  @Test
  public void testLiteAndMediumSelectTheirOwnWork() {
    for (OptimizingType type : new OptimizingType[] {OptimizingType.MINOR, OptimizingType.MAJOR}) {
      Plan plan = new Plan(type, false);
      DataFile fragment = file("fragment", 8, 100);
      DataFile boundary = file("fragment-boundary", 16, 100);
      DataFile small1 = file("small1", 20, 100);
      DataFile small2 = file("small2", 30, 100);
      DataFile heavy = file("heavy", 128, 100);
      DataFile equality = file("equality", 128, 100);
      DataFile position = file("position", 128, 100);
      DataFile clean = file("clean", 128, 100);
      DataFile threshold = file("threshold", 128, 100);
      DeleteFile fragmentDelete = delete("fragment-delete", FileContent.EQUALITY_DELETES, 1);
      DeleteFile heavyDelete = delete("positions-for-heavy", FileContent.POSITION_DELETES, 11);
      DeleteFile equalDelete = delete("equal-delete", FileContent.EQUALITY_DELETES, 50);
      DeleteFile pos1 = delete("position1", FileContent.POSITION_DELETES, 1);
      DeleteFile pos2 = delete("position2", FileContent.POSITION_DELETES, 1);
      plan.addFile(fragment, List.of(fragmentDelete));
      plan.addFile(boundary, List.of());
      plan.addFile(small1, List.of());
      plan.addFile(small2, List.of());
      plan.addFile(heavy, List.of(heavyDelete));
      plan.addFile(equality, List.of(equalDelete));
      plan.addFile(position, List.of(pos1, pos2));
      plan.addFile(clean, List.of());
      plan.addFile(
          threshold, List.of(delete("positions-at-threshold", FileContent.POSITION_DELETES, 10)));
      plan.select();
      Assert.assertEquals(
          type == OptimizingType.MINOR
              ? Set.of(fragment, boundary)
              : Set.of(fragment, boundary, heavy),
          plan.rewrites().keySet());
      Assert.assertEquals(
          type == OptimizingType.MINOR ? Set.of() : Set.of(small1, small2), plan.merges().keySet());
      Assert.assertEquals(
          type == OptimizingType.MINOR
              ? Set.of(heavy, equality, position, threshold)
              : Set.of(equality, position, threshold),
          plan.deleteOnly().keySet());
      Assert.assertEquals(
          type == OptimizingType.MAJOR, plan.hasTaskRewriting(Set.of(small1, small2)));
      Assert.assertEquals(List.of(fragmentDelete), plan.rewrites().get(fragment));
      Assert.assertFalse(plan.rewrites().containsKey(clean));
    }
  }

  @Test
  public void testUndersizedSelectionDoesNotDependOnTotalSize() {
    for (OptimizingType type : new OptimizingType[] {OptimizingType.MINOR, OptimizingType.MAJOR}) {
      Plan plan = new Plan(type, false);
      DataFile first = file("undersized-first", 80, 100);
      DataFile second = file("undersized-second", 90, 100);
      plan.addFile(first, List.of());
      plan.addFile(second, List.of());
      plan.select();
      Assert.assertEquals(
          type == OptimizingType.MINOR ? Set.of() : Set.of(first, second), plan.merges().keySet());
    }
  }

  @Test
  public void testFullPreservesConfiguredFileSelection() {
    for (boolean all : new boolean[] {false, true}) {
      Plan plan = new Plan(OptimizingType.FULL, all);
      DataFile fragment = file("fragment", 8, 100);
      DataFile small = file("small", 40, 100);
      DataFile deleted = file("deleted", 128, 100);
      DataFile clean = file("clean", 128, 100);
      plan.addFile(fragment, List.of());
      plan.addFile(small, List.of());
      plan.addFile(deleted, List.of(delete("eq", FileContent.EQUALITY_DELETES, 1)));
      plan.addFile(clean, List.of());
      plan.select();
      Assert.assertEquals(
          all ? Set.of(fragment, small, deleted, clean) : Set.of(fragment, small, deleted),
          plan.rewrites().keySet());
      Assert.assertTrue(plan.merges().isEmpty());
      Assert.assertTrue(plan.deleteOnly().isEmpty());
    }
  }

  private static DataFile file(String path, long mb, long rows) {
    DataFile file = Mockito.mock(DataFile.class);
    Mockito.when(file.path()).thenReturn("file:///warehouse/data/" + path + ".parquet");
    Mockito.when(file.fileSizeInBytes()).thenReturn(mb * MB);
    Mockito.when(file.recordCount()).thenReturn(rows);
    return file;
  }

  private static DeleteFile delete(String path, FileContent content, long rows) {
    DeleteFile file = Mockito.mock(DeleteFile.class);
    Mockito.when(file.path()).thenReturn("file:///warehouse/data/" + path + ".parquet");
    Mockito.when(file.content()).thenReturn(content);
    Mockito.when(file.recordCount()).thenReturn(rows);
    return file;
  }

  private static class Plan extends AbstractPartitionPlan {
    private final OptimizingType type;

    Plan(OptimizingType type, boolean all) {
      super(
          Mockito.mock(ServerTableIdentifier.class),
          new FusionTable(
              TableIdentifier.of("catalog", "db", "table"),
              Mockito.mock(Table.class),
              Mockito.mock(AuthenticatedFileIO.class),
              Collections.emptyMap()),
          new OptimizingConfig()
              .setEnabled(true)
              .setTargetSize(128 * MB)
              .setFragmentRatio(8)
              .setMinTargetSizeRatio(0.75)
              .setMajorDuplicateRatio(0.1)
              .setFullRewriteAllFiles(all),
          Pair.of(0, new PartitionData(PartitionSpec.unpartitioned().partitionType())),
          0,
          0,
          0,
          0);
      this.type = type;
    }

    @Override
    public OptimizingType getOptimizingType() {
      return type;
    }

    @Override
    protected CommonPartitionEvaluator buildEvaluator() {
      return new CommonPartitionEvaluator(identifier, config, partition, planTime, 0, 0, 0) {
        @Override
        protected boolean isFullOptimizing() {
          return type == OptimizingType.FULL;
        }
      };
    }

    void select() {
      beforeSplit();
    }

    Map<DataFile, List<ContentFile<?>>> rewrites() {
      return rewriteDataFiles;
    }

    Map<DataFile, List<ContentFile<?>>> merges() {
      return undersizedSegmentFiles;
    }

    Map<DataFile, List<ContentFile<?>>> deleteOnly() {
      return rewritePosDataFiles;
    }

    boolean hasTaskRewriting(Set<DataFile> files) {
      return buildTaskSplitter().splitTasks(1).stream()
          .anyMatch(task -> task.getRewriteDataFiles().containsAll(files));
    }

    @Override
    protected TaskSplitter buildTaskSplitter() {
      return new BinPackingTaskSplitter();
    }

    @Override
    protected Map<String, String> buildTaskProperties() {
      return Collections.emptyMap();
    }
  }
}
