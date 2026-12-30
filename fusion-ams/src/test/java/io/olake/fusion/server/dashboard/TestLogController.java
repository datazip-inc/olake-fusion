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

package io.olake.fusion.server.dashboard;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.javalin.http.Context;
import io.olake.fusion.process.ProcessStatus;
import io.olake.fusion.server.dashboard.controller.LogController;
import io.olake.fusion.server.dashboard.response.OkResponse;
import io.olake.fusion.server.optimizing.LogWriter;
import io.olake.fusion.server.persistence.NestedSqlSession;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.PostgresPersistence;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** The response of {@code GET /logs/process/{processId}}, which OLake-UI's run logs page reads. */
public class TestLogController {

  private static final long PROCESS_ID = 9_114_000_000_001L;
  private static final long TABLE_ID = 1L;

  @Rule public PostgresPersistence postgres = new PostgresPersistence();

  private final Processes processes = new Processes();
  private final Path processDir = Paths.get(LogWriter.getLogBaseDir(), String.valueOf(PROCESS_ID));

  @Before
  public void writeLogs() throws IOException {
    Files.createDirectories(processDir);
    write("driver.log", "{\"level\":\"INFO\",\"message\":\"planned\"}\n");
    write(
        "1.log", "{\"level\":\"ERROR\",\"message\":\"task failed\"}\njava.io.IOException: disk\n");
  }

  @After
  public void deleteLogs() throws IOException {
    FileUtils.deleteDirectory(processDir.toFile());
  }

  @Test
  public void compactionRunReturnsItsTypeAndLogs() {
    processes.insertCompaction(PROCESS_ID, "MINOR");

    Map<String, Object> response = processLogs(new LogController(), String.valueOf(PROCESS_ID));

    Assert.assertEquals("MINOR", response.get("processType"));
    assertLogs(response);
  }

  @Test
  public void everyCompactionTypeIsReturnedAsStored() {
    long processId = PROCESS_ID + 1;
    for (String type : new String[] {"MINOR", "MAJOR", "FULL"}) {
      processes.insertCompaction(processId, type);
      Assert.assertEquals(type, processType(processId));
      processId++;
    }
  }

  @Test
  public void expiryRunReturnsExpiry() {
    processes.insertExpiry(PROCESS_ID);

    Map<String, Object> response = processLogs(new LogController(), String.valueOf(PROCESS_ID));

    Assert.assertEquals("EXPIRY", response.get("processType"));
    assertLogs(response);
  }

  @Test
  public void compactionWinsWhenBothTablesHaveTheId() {
    processes.insertExpiry(PROCESS_ID);
    processes.insertCompaction(PROCESS_ID, "FULL");

    Assert.assertEquals("FULL", processType(PROCESS_ID));
  }

  @Test
  public void unknownProcessReturnsNullType() {
    Map<String, Object> response = processLogs(new LogController(), "404");

    Assert.assertEquals("404", response.get("processId"));
    assertNullType(response);
    Assert.assertEquals(false, response.get("exists"));
    Assert.assertNull(response.get("driverLog"));
    Assert.assertEquals(Collections.emptyList(), response.get("taskLogs"));
  }

  @Test
  public void nonNumericProcessIdReturnsNullType() {
    Map<String, Object> response = processLogs(new LogController(), "not-a-number");

    assertNullType(response);
    Assert.assertEquals(false, response.get("exists"));
  }

  @Test
  public void databaseFailureStillReturnsLogs() {
    processes.insertCompaction(PROCESS_ID, "MINOR");
    LogController withoutDatabase =
        new LogController() {
          @Override
          protected NestedSqlSession beginSession() {
            throw new IllegalStateException("database is down");
          }
        };

    Map<String, Object> response = processLogs(withoutDatabase, String.valueOf(PROCESS_ID));

    assertNullType(response);
    assertLogs(response);
  }

  private void write(String fileName, String content) throws IOException {
    Files.write(processDir.resolve(fileName), content.getBytes(StandardCharsets.UTF_8));
  }

  private static Object processType(long processId) {
    return processLogs(new LogController(), String.valueOf(processId)).get("processType");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> processLogs(LogController controller, String processId) {
    Context ctx = mock(Context.class);
    when(ctx.pathParam("processId")).thenReturn(processId);
    controller.getProcessLogs(ctx);
    ArgumentCaptor<Object> response = ArgumentCaptor.forClass(Object.class);
    verify(ctx).json(response.capture());
    return (Map<String, Object>) ((OkResponse<?>) response.getValue()).getResult();
  }

  /** The field is present with a null value, so the UI can tell it from an older Fusion. */
  private static void assertNullType(Map<String, Object> response) {
    Assert.assertTrue(response.containsKey("processType"));
    Assert.assertNull(response.get("processType"));
  }

  @SuppressWarnings("unchecked")
  private static void assertLogs(Map<String, Object> response) {
    Assert.assertEquals(String.valueOf(PROCESS_ID), response.get("processId"));
    Assert.assertEquals(true, response.get("exists"));
    Assert.assertEquals(
        ImmutableMap.of(
            "exists",
            true,
            "content",
            Collections.singletonList(ImmutableMap.of("level", "INFO", "message", "planned"))),
        response.get("driverLog"));
    List<Map<String, Object>> taskLogs = (List<Map<String, Object>>) response.get("taskLogs");
    Assert.assertEquals(
        Collections.singletonList(
            ImmutableMap.of(
                "taskId",
                "1",
                "exists",
                true,
                "content",
                Collections.singletonList(
                    ImmutableMap.of(
                        "level",
                        "ERROR",
                        "message",
                        "task failed",
                        "stackTrace",
                        "java.io.IOException: disk")))),
        taskLogs);
  }

  private static class Processes extends PersistentBase {
    void insertCompaction(long processId, String type) {
      doAs(
          TableProcessMapper.class,
          mapper ->
              mapper.insertProcess(
                  TABLE_ID,
                  processId,
                  "",
                  ProcessStatus.SUCCESS,
                  type,
                  "SUCCESS",
                  "AMORO",
                  0,
                  System.currentTimeMillis(),
                  Collections.emptyMap(),
                  Collections.emptyMap()));
    }

    void insertExpiry(long processId) {
      long now = System.currentTimeMillis();
      doAs(
          SnapshotExpiryProcessMapper.class,
          mapper ->
              mapper.insert(
                  processId,
                  TABLE_ID,
                  ProcessStatus.SUCCESS,
                  0,
                  now,
                  now,
                  null,
                  Collections.emptyMap()));
    }
  }
}
