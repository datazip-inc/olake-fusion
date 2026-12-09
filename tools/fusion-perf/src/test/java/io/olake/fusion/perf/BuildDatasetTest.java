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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.olake.fusion.perf.core.Dataset;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.PositionOutputStream;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * {@code scripts/BuildDataset.java}, the Java step of {@code scripts/build_dataset.sh}, writes the
 * dataset table straight to its destination: it runs the script as the shell script does (Java's
 * source launcher) against MinIO in a container, then reads the table back from MinIO.
 */
class BuildDatasetTest {
  /** The MinIO image of the integration-test stack (integration-tests/docker/images.txt). */
  private static final String MINIO_IMAGE = "olakego/minio:RELEASE.2025-04-03T14-56-28Z";

  private static final String USER = "admin";
  private static final String PASSWORD = "password";
  private static final String BUCKET = "perf";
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

    Run run = build(location, 2);

    assertEquals(0, run.exitCode, run.output);
    String metadata = run.variable("PERF_DATASET_METADATA");
    long sn = Long.parseLong(run.variable("PERF_DATASET_SNAPSHOT_ID"));
    assertTrue(metadata.startsWith(location + "metadata/"), metadata);
    assertTrue(io.newInputFile(metadata).exists(), metadata + " is not in MinIO");

    Table table = new BaseTable(new StaticTableOperations(metadata, io), "dataset");
    assertEquals(sn, table.currentSnapshot().snapshotId());
    assertEquals("2", table.properties().get("format-version"));
    assertEquals("test generator", table.properties().get("perf.generator"));

    // S0, then one commit per set; each set's RF3 keys are one equality-delete file
    List<Snapshot> history = new ArrayList<>();
    SnapshotUtil.currentAncestors(table).forEach(history::add);
    Collections.reverse(history);
    assertEquals(3, history.size());
    assertEquals("8", history.get(0).summary().get("perf.s0.row-count"));
    for (int k = 1; k <= 2; k++) {
      Map<String, String> summary = history.get(k).summary();
      assertEquals(String.valueOf(k), summary.get("perf.set-number"));
      assertEquals("1", summary.get("added-equality-delete-files"), summary.toString());
    }

    // every file Sn references is under the destination and in MinIO
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        assertInDestination(location, task.file());
        task.deletes().forEach(delete -> assertInDestination(location, delete));
      }
    }

    // 8 S0 rows + 2 + 1 RF1 rows; RF3 replaced rows in place, a missing key was skipped
    Map<String, String> comments = new HashMap<>();
    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      for (Record row : rows) {
        String key = row.getField("l_orderkey") + "|" + row.getField("l_linenumber");
        assertNull(comments.put(key, (String) row.getField("l_comment")), "duplicate " + key);
      }
    }
    assertEquals(11, comments.size());
    assertEquals("rf3 set 2", comments.get("1|1"));
    assertEquals("rf3 set 1", comments.get("2|3"));
    assertEquals("rf3 set 2", comments.get("3|2"));
    assertEquals("original", comments.get("2|4"));

    // what CI checks before a run accepts this dataset
    new Dataset(metadata, sn).verify(io);
  }

  @Test
  void refusesADestinationThatHoldsFiles() throws Exception {
    writeInputs();
    String location = "s3://" + BUCKET + "/datasets/taken/";
    try (PositionOutputStream out = io.newOutputFile(location + "something").create()) {
      out.write("x".getBytes(StandardCharsets.UTF_8));
    }

    Run run = build(location, 2);

    assertEquals(2, run.exitCode, run.output);
    assertTrue(run.output.contains("is not empty"), run.output);
  }

  private static void assertInDestination(String location, ContentFile<?> file) {
    String path = file.path().toString();
    assertTrue(path.startsWith(location), path + " is not under " + location);
    assertTrue(io.newInputFile(path).exists(), path + " is not in MinIO");
  }

  /** S0: orders 1 and 2, lines 1..4; set 1 and set 2 as prepare_inputs.py writes them. */
  private void writeInputs() throws IOException {
    Files.createDirectories(inputs.resolve("rf1"));
    Files.createDirectories(inputs.resolve("rf3"));
    write(
        "lineitem.tbl",
        row(1, 1),
        row(1, 2),
        row(1, 3),
        row(1, 4),
        row(2, 1),
        row(2, 2),
        row(2, 3),
        row(2, 4));
    write("rf1/set-1.tbl", row(3, 1), row(3, 2));
    write("rf3/set-1.tbl", "1|1", "2|3");
    write("rf1/set-2.tbl", row(4, 1));
    // 1|1 again, 3|2 from set 1's RF1 rows, 9|9 does not exist
    write("rf3/set-2.tbl", "1|1", "3|2", "9|9");
  }

  private void write(String name, String... lines) throws IOException {
    Files.write(inputs.resolve(name), List.of(lines), StandardCharsets.UTF_8);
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
  private Run build(String location, int sets) throws Exception {
    assertTrue(Files.isRegularFile(SCRIPT), SCRIPT.toAbsolutePath() + " is missing");
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    ProcessBuilder builder =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                classpath,
                SCRIPT.toString(),
                "--inputs",
                inputs.toString(),
                "--location",
                location,
                "--sets",
                String.valueOf(sets),
                "--region",
                "us-east-1",
                "--s3-endpoint",
                endpoint,
                "--property",
                "perf.generator=test generator")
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
