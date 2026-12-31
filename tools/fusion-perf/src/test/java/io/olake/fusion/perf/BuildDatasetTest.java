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

package io.olake.fusion.perf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.olake.fusion.perf.core.Dataset;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.util.SnapshotUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * {@code scripts/BuildDataset.java}, the Java step of {@code scripts/build_dataset.sh}, writes the
 * dataset table straight to its destination: it runs the script as the shell script does (Java's
 * source launcher) against MinIO in a container, at 1 row per MiB so a few thousand rows give the
 * full layout, then reads the table back from MinIO.
 */
class BuildDatasetTest {
  /** The MinIO image of the integration-test stack (integration-tests/docker/images.txt). */
  private static final String MINIO_IMAGE = "olakego/minio:RELEASE.2025-04-03T14-56-28Z";

  private static final String USER = "admin";
  private static final String PASSWORD = "password";
  private static final String BUCKET = "perf";
  private static final long S0_ROWS = 4000;
  private static final Path SCRIPT = Path.of("scripts", "BuildDataset.java");

  private static GenericContainer<?> minio;
  private static String endpoint;
  private static FileIO io;

  @TempDir Path inputs;

  @BeforeAll
  static void startMinio() {
    minio =
        new GenericContainer<>(MINIO_IMAGE)
            .withEnv("MINIO_ROOT_USER", USER)
            .withEnv("MINIO_ROOT_PASSWORD", PASSWORD)
            .withCommand("server", "/data")
            .withExposedPorts(9000)
            .waitingFor(Wait.forHttp("/minio/health/live").forPort(9000));
    minio.start();
    endpoint = "http://" + minio.getHost() + ":" + minio.getMappedPort(9000);
    try (S3Client s3 =
        S3Client.builder()
            .endpointOverride(URI.create(endpoint))
            .region(Region.US_EAST_1)
            .forcePathStyle(true)
            .credentialsProvider(
                StaticCredentialsProvider.create(AwsBasicCredentials.create(USER, PASSWORD)))
            .httpClient(UrlConnectionHttpClient.create())
            .build()) {
      s3.createBucket(request -> request.bucket(BUCKET));
    }
    Map<String, String> properties = new HashMap<>();
    properties.put("s3.endpoint", endpoint);
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", USER);
    properties.put("s3.secret-access-key", PASSWORD);
    properties.put("client.region", "us-east-1");
    properties.put("http-client.type", "urlconnection");
    io = CatalogUtil.loadFileIO("org.apache.iceberg.aws.s3.S3FileIO", properties, null);
  }

  @AfterAll
  static void stopMinio() {
    if (io != null) {
      io.close();
    }
    if (minio != null) {
      minio.stop();
    }
  }

  @Test
  void tableReachesTheDestination() throws Exception {
    writeInputs();
    String location = "s3://" + BUCKET + "/datasets/reaches/";

    Run run = build(location, false);

    assertEquals(0, run.exitCode, run.output);
    checkLayout(location, run);
  }

  /**
   * A build stopped before S0 was committed is continued: the S0 data files already written are
   * reused and the result is the same table as a build that never stopped.
   */
  @Test
  void resumeReusesTheDataFilesWritten() throws Exception {
    writeInputs();
    String location = "s3://" + BUCKET + "/datasets/resumed/";
    Run full = build(location, false);
    assertEquals(0, full.exitCode, full.output);
    // keep what a build stopped after its fifth S0 data file leaves: the first metadata file and
    // those five files
    BaseTable built =
        new BaseTable(
            new StaticTableOperations(full.variable("PERF_DATASET_METADATA"), io), "built");
    Snapshot s0 = built.snapshot(built.currentSnapshot().parentId());
    List<String> s0Files = new ArrayList<>();
    s0.addedDataFiles(io).forEach(file -> s0Files.add(file.path().toString()));
    Collections.sort(s0Files);
    Set<String> keep = new HashSet<>(s0Files.subList(0, 5));
    String firstMetadata = null;
    for (FileInfo file : ((SupportsPrefixOperations) io).listPrefix(location)) {
      String path = file.location();
      if (path.contains("/metadata/00000-")) {
        firstMetadata = path;
      } else if (!keep.contains(path)) {
        io.deleteFile(path);
      }
    }
    assertNotNull(firstMetadata);

    Run resumed = build(location, true);

    assertEquals(0, resumed.exitCode, resumed.output);
    assertTrue(resumed.output.contains("resume: 5 S0 data files reused"), resumed.output);
    assertTrue(resumed.output.contains("data file 5 of 21 reused"), resumed.output);
    assertTrue(resumed.output.contains("data file 6 of 21 written"), resumed.output);
    checkLayout(location, resumed);
  }

  /** Sn of a build of S0_ROWS rows at 1 row per MiB, and what CI checks before accepting it. */
  private static void checkLayout(String location, Run run) throws Exception {
    String metadata = run.variable("PERF_DATASET_METADATA");
    long sn = Long.parseLong(run.variable("PERF_DATASET_SNAPSHOT_ID"));
    assertTrue(metadata.startsWith(location + "metadata/"), metadata);
    assertTrue(io.newInputFile(metadata).exists(), metadata + " is not in MinIO");

    BaseTable table = new BaseTable(new StaticTableOperations(metadata, io), "dataset");
    assertEquals(sn, table.currentSnapshot().snapshotId());
    assertEquals(2, table.operations().current().formatVersion());
    assertEquals("test generator", table.properties().get("perf.generator"));

    // S0 is the bulk load; S1 (Sn) one CDC commit of RF3 updates
    List<Snapshot> history = new ArrayList<>();
    SnapshotUtil.currentAncestors(table).forEach(history::add);
    Collections.reverse(history);
    assertEquals(2, history.size());
    // 4,000 dbgen rows make 32 files: 3 target-size (512 rows), 18 undersized (128 rows), 11
    // fragments; S0 takes the 3,840 rows its files need
    assertEquals("3840", history.get(0).summary().get("perf.s0.row-count"));
    Map<String, String> s1 = history.get(1).summary();
    assertEquals("11", s1.get("added-data-files"), s1.toString());
    assertEquals("1", s1.get("added-equality-delete-files"), s1.toString());
    // position deletes: 20 % of one target-size file (102 rows), 3 % of the others (15 and 3
    // rows); equality deletes: 2 % of S0's rows (76)
    assertEquals("186", s1.get("perf.updated-by-position-delete"), s1.toString());
    assertEquals("76", s1.get("perf.updated-by-equality-delete"), s1.toString());

    Map<Long, Integer> filesByRows = new HashMap<>();
    Map<String, Long> positionDeletes = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        assertInDestination(location, task.file());
        long rows = task.file().recordCount();
        filesByRows.merge(rows < 128 ? 0L : rows, 1, Integer::sum);
        for (DeleteFile delete : task.deletes()) {
          assertInDestination(location, delete);
          if (delete.content() == FileContent.POSITION_DELETES) {
            assertEquals(
                null,
                positionDeletes.put(task.file().path().toString(), delete.recordCount()),
                "more than one position-delete file for " + task.file().path());
          }
        }
      }
    }
    assertEquals(Map.of(512L, 3, 128L, 18, 0L, 11), filesByRows);
    List<Long> counts = new ArrayList<>(positionDeletes.values());
    Collections.sort(counts);
    assertEquals(21, counts.size(), counts.toString());
    assertEquals(List.of(15L, 15L, 102L), counts.subList(18, 21));
    assertEquals(3L, counts.get(0));

    // an update keeps the row count: each updated row is there once, in its new version
    Set<String> keys = new HashSet<>();
    int updated = 0;
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      for (Record row : rows) {
        String key = row.getField("l_orderkey") + "|" + row.getField("l_linenumber");
        assertTrue(keys.add(key), "duplicate " + key);
        if ("rf3 set 1".equals(row.getField("l_comment"))) {
          updated++;
        }
      }
    }
    assertEquals(3840, keys.size());
    assertEquals(186 + 76, updated);

    new Dataset(metadata, sn).verify(io);
  }

  @Test
  void refusesADestinationThatHoldsFiles() throws Exception {
    writeInputs();
    String location = "s3://" + BUCKET + "/datasets/taken/";
    try (PositionOutputStream out = io.newOutputFile(location + "something").create()) {
      out.write("x".getBytes(StandardCharsets.UTF_8));
    }

    Run run = build(location, false);

    assertEquals(2, run.exitCode, run.output);
    assertTrue(run.output.contains("is not empty"), run.output);
  }

  private static void assertInDestination(String location, ContentFile<?> file) {
    String path = file.path().toString();
    assertTrue(path.startsWith(location), path + " is not under " + location);
    assertTrue(io.newInputFile(path).exists(), path + " is not in MinIO");
  }

  /** S0: orders 1 to 1,000, lines 1 to 4. */
  private void writeInputs() throws IOException {
    List<String> lines = new ArrayList<>();
    for (long order = 1; order <= S0_ROWS / 4; order++) {
      for (int line = 1; line <= 4; line++) {
        lines.add(row(order, line));
      }
    }
    Files.write(inputs.resolve("lineitem.tbl"), lines, StandardCharsets.UTF_8);
  }

  private static String row(long order, int line) {
    return order
        + "|"
        + (100 + order)
        + "|"
        + (10 + line)
        + "|"
        + line
        + "|5.00|5000.00|0.04|0.02|N|O|1996-03-13|1996-02-12|1996-03-22|DELIVER IN PERSON|TRUCK|"
        + "original|";
  }

  /** Runs BuildDataset.java with the test classpath, as build_dataset.sh does with Maven's. */
  private Run build(String location, boolean resume) throws Exception {
    assertTrue(Files.isRegularFile(SCRIPT), SCRIPT.toAbsolutePath() + " is missing");
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    ProcessBuilder builder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classpath,
                SCRIPT.toString(),
                "--s0",
                inputs.resolve("lineitem.tbl").toString(),
                "--location",
                location,
                "--rows-per-mib",
                "1",
                "--region",
                "us-east-1",
                "--s3-endpoint",
                endpoint,
                "--property",
                "perf.generator=test generator",
                "--resume",
                String.valueOf(resume))
            .redirectErrorStream(true);
    builder.environment().put("AWS_ACCESS_KEY_ID", USER);
    builder.environment().put("AWS_SECRET_ACCESS_KEY", PASSWORD);
    builder.environment().put("AWS_REGION", "us-east-1");
    Process process = builder.start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertTrue(process.waitFor(5, TimeUnit.MINUTES), "BuildDataset did not finish");
    return new Run(process.exitValue(), output);
  }

  private static final class Run {
    final int exitCode;
    final String output;

    Run(int exitCode, String output) {
      this.exitCode = exitCode;
      this.output = output;
    }

    String variable(String name) {
      String value = null;
      for (String line : output.split("\n")) {
        if (line.startsWith(name + "=")) {
          value = line.substring(name.length() + 1).trim();
        }
      }
      assertNotNull(value, name + " not printed:\n" + output);
      return value;
    }
  }
}
