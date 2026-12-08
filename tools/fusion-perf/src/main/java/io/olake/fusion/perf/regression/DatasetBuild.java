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

package io.olake.fusion.perf.regression;

import io.olake.fusion.perf.core.Dataset;
import io.olake.fusion.perf.core.Ingestion;
import io.olake.fusion.perf.core.InputSets;
import io.olake.fusion.perf.core.PerfEnv;
import io.olake.fusion.perf.core.PerfException;
import io.olake.fusion.perf.core.S0Loader;
import io.olake.fusion.perf.core.Snapshots;
import io.olake.fusion.perf.core.TableSetup;
import io.olake.fusion.perf.core.Workload;
import org.apache.iceberg.Files;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

/**
 * {@code --build-dataset}: a manual, offline step that writes a dataset once (S0 plus sets 1..n
 * under {@code <regression.dataset-root>/<regression.dataset>/}) and its {@code dataset.json}.
 */
public final class DatasetBuild {
  private static final Logger LOG = LoggerFactory.getLogger(DatasetBuild.class);

  private DatasetBuild() {}

  /**
   * Builds the dataset, checks it, then drops the build table from the catalog (its files stay).
   * Rerunning after a failure resumes after the last applied set.
   *
   * @param inputs the directory {@code scripts/prepare_inputs.py} wrote for {@code workload}
   */
  public static Dataset build(
      PerfEnv env,
      RegressionSettings settings,
      Workload workload,
      String generator,
      String toolCommit,
      Path inputs) {
    String id =
        settings
            .dataset()
            .orElseThrow(() -> new PerfException("--build-dataset needs regression.dataset"));
    String location = settings.datasetLocation();
    TableIdentifier buildId =
        TableIdentifier.of(env.tableId().namespace(), env.tableId().name() + "_build");
    Table table =
        TableSetup.createIfMissing(env.catalog(), buildId, TableSetup.MAINTENANCE_OFF, location);
    S0Loader.load(table, Files.localInput(inputs.resolve("lineitem.tbl").toFile()));
    long sn = Ingestion.applyUpTo(table, InputSets.localDirectory(inputs), workload.sets());
    long s0 =
        Snapshots.s0(table)
            .orElseThrow(
                () -> new PerfException(table.name() + ": S0 is not in the table's history"))
            .snapshotId();
    Dataset dataset = Dataset.describe(id, workload, toolCommit, generator, table, sn, s0);
    dataset.write(env.io(), location + Dataset.FILE_NAME);
    dataset.verify(env.io());
    env.catalog().dropTable(buildId, false);
    LOG.info("Dataset {} built at {}: Sn is snapshot {}", id, location, sn);
    return dataset;
  }
}
