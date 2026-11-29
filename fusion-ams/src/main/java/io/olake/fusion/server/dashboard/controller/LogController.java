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

package io.olake.fusion.server.dashboard.controller;

import io.javalin.http.Context;
import io.javalin.http.HttpCode;
import io.olake.fusion.server.dashboard.response.OkResponse;
import io.olake.fusion.server.optimizing.LogWriter;
import io.olake.fusion.server.persistence.PersistentBase;
import io.olake.fusion.server.persistence.mapper.SnapshotExpiryProcessMapper;
import io.olake.fusion.server.persistence.mapper.TableProcessMapper;
import io.olake.fusion.server.process.TableProcessMeta;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.OutputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class LogController extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(LogController.class);
  private static final String LOG_BASE_DIR = LogWriter.getLogBaseDir();
  private static final String DRIVER_LOG_FILE = LogWriter.DRIVER_LOG_FILE;
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  /**
   * Parses a log file into a list of JSON objects. The file is expected to be NDJSON
   * (newline-delimited JSON), but may also contain raw Java stack trace lines that appear after an
   * ERROR log entry when the log4j2 PatternLayout did not include the throwable inside the JSON
   * pattern. Such raw lines are collected and attached as a {@code stackTrace} field on the
   * preceding log entry so the API can deliver them to the UI.
   *
   * @param logPath Path to the log file
   * @return List of parsed log entry objects (as Maps)
   */
  private List<Map<String, Object>> parseNDJSONLogFile(Path logPath) {
    try {
      return parseNDJSON(Files.newBufferedReader(logPath), logPath.getFileName().toString());
    } catch (IOException e) {
      LOG.error("Failed to read log file: {}", logPath, e);
      return new ArrayList<>();
    }
  }

  private List<Map<String, Object>> parseNDJSON(String content, String fileName) {
    return parseNDJSON(new BufferedReader(new StringReader(content)), fileName);
  }

  private List<Map<String, Object>> parseNDJSON(BufferedReader input, String fileName) {
    List<Map<String, Object>> logEntries = new ArrayList<>();
    try (BufferedReader reader = input) {
      String line;
      int lineNumber = 0;
      Map<String, Object> lastJsonEntry = null;
      StringBuilder stackTraceBuffer = new StringBuilder();

      while ((line = reader.readLine()) != null) {
        lineNumber++;
        String trimmed = line.trim();
        if (trimmed.isEmpty()) {
          continue;
        }

        if (trimmed.startsWith("{")) {
          // Flush any accumulated raw stack trace lines to the preceding log entry.
          // Only attach if the entry does not already have a non-empty stackTrace field
          // (i.e. it was written by an older log4j2 pattern that did not embed the
          // throwable).
          if (stackTraceBuffer.length() > 0 && lastJsonEntry != null) {
            Object existing = lastJsonEntry.get("stackTrace");
            if (existing == null || existing.toString().isEmpty()) {
              lastJsonEntry.put("stackTrace", stackTraceBuffer.toString().stripTrailing());
            }
            stackTraceBuffer.setLength(0);
          }

          try {
            JsonNode jsonNode = OBJECT_MAPPER.readTree(trimmed);
            Map<String, Object> logEntry = OBJECT_MAPPER.convertValue(jsonNode, Map.class);
            logEntries.add(logEntry);
            lastJsonEntry = logEntry;
          } catch (Exception e) {
            LOG.warn(
                "Failed to parse JSON at line {} in {}: {}", lineNumber, fileName, e.getMessage());
            stackTraceBuffer.append(line).append("\n");
          }
        } else {
          // Non-JSON line: part of a Java stack trace that was written outside the JSON
          // object.
          stackTraceBuffer.append(line).append("\n");
        }
      }

      // Flush any stack trace that trails the last JSON entry (no subsequent JSON
      // line).
      if (stackTraceBuffer.length() > 0 && lastJsonEntry != null) {
        Object existing = lastJsonEntry.get("stackTrace");
        if (existing == null || existing.toString().isEmpty()) {
          lastJsonEntry.put("stackTrace", stackTraceBuffer.toString().stripTrailing());
        }
      }
    } catch (IOException e) {
      LOG.error("Failed to read log file: {}", fileName, e);
    }
    return logEntries;
  }

  /**
   * Returns the process type of an optimizing process: {@code MINOR}, {@code MAJOR} or {@code FULL}
   * for a compaction run, {@link SnapshotExpiryProcessMapper#PROCESS_TYPE} for a snapshot expiry
   * run, or {@code null} when no process with this id exists.
   */
  private String getProcessType(String processId) {
    long id;
    try {
      id = Long.parseLong(processId);
    } catch (NumberFormatException e) {
      return null;
    }
    TableProcessMeta meta = getAs(TableProcessMapper.class, mapper -> mapper.getProcessMeta(id));
    if (meta != null) {
      return meta.getProcessType();
    }
    int expiryRuns =
        getAs(SnapshotExpiryProcessMapper.class, mapper -> mapper.countByProcessId(id));
    return expiryRuns > 0 ? SnapshotExpiryProcessMapper.PROCESS_TYPE : null;
  }

  public void getProcessLogs(Context ctx) {
    String processId = ctx.pathParam("processId");
    Path processDir = Paths.get(LOG_BASE_DIR, processId);

    Map<String, Object> response = new HashMap<>();
    response.put("processId", processId);
    response.put("processType", getProcessType(processId));

    Map<String, String> uploaded = LogWriter.get().readUploaded(processId);
    if (uploaded != null) {
      response.put("exists", true);
      Map<String, Object> driverLog = new HashMap<>();
      String driverContent = uploaded.get(DRIVER_LOG_FILE);
      driverLog.put("exists", driverContent != null);
      if (driverContent != null) {
        driverLog.put("content", parseNDJSON(driverContent, DRIVER_LOG_FILE));
      }
      response.put("driverLog", driverLog);
      List<Map<String, Object>> taskLogs = new ArrayList<>();
      uploaded.forEach(
          (fileName, content) -> {
            if (fileName.equals(DRIVER_LOG_FILE)) {
              return;
            }
            Map<String, Object> taskLog = new HashMap<>();
            taskLog.put("taskId", fileName.replace(".log", ""));
            taskLog.put("exists", true);
            taskLog.put("content", parseNDJSON(content, fileName));
            taskLogs.add(taskLog);
          });
      response.put("taskLogs", taskLogs);
      ctx.json(OkResponse.of(response));
      return;
    }

    if (!Files.exists(processDir) || !Files.isDirectory(processDir)) {
      response.put("exists", false);
      response.put("message", "Process log directory not found");
      response.put("driverLog", null);
      response.put("taskLogs", new ArrayList<>());
      ctx.json(OkResponse.of(response));
      return;
    }

    response.put("exists", true);

    // reads driver log
    Path driverLogPath = processDir.resolve(DRIVER_LOG_FILE);
    Map<String, Object> driverLog = new HashMap<>();
    if (Files.exists(driverLogPath)) {
      try {
        driverLog.put("exists", true);
        driverLog.put("content", parseNDJSONLogFile(driverLogPath));
      } catch (Exception e) {
        LOG.error("Failed to read driver log: {}", driverLogPath, e);
        driverLog.put("exists", true);
        driverLog.put("error", "Failed to read: " + e.getMessage());
      }
    } else {
      driverLog.put("exists", false);
    }
    response.put("driverLog", driverLog);

    // reads all sub-task logs
    List<Map<String, Object>> taskLogs = new ArrayList<>();
    try (DirectoryStream<Path> stream = Files.newDirectoryStream(processDir, "*.log")) {
      for (Path taskLogPath : stream) {
        String fileName = taskLogPath.getFileName().toString();
        if (fileName.equals(DRIVER_LOG_FILE)) {
          continue; // skip driver log
        }

        String taskId = fileName.replace(".log", "");
        Map<String, Object> taskLog = new HashMap<>();
        taskLog.put("taskId", taskId);

        try {
          taskLog.put("exists", true);
          taskLog.put("content", parseNDJSONLogFile(taskLogPath));
          taskLogs.add(taskLog);
        } catch (Exception e) {
          LOG.error("Failed to read task log: {}", taskLogPath, e);
          taskLog.put("exists", true);
          taskLog.put("error", "Failed to read: " + e.getMessage());
          taskLogs.add(taskLog);
        }
      }
    } catch (IOException e) {
      LOG.error("Failed to list task logs in directory: {}", processDir, e);
    }

    response.put("taskLogs", taskLogs);
    ctx.json(OkResponse.of(response));
  }

  public void downloadLogFile(Context ctx) {
    String processId = ctx.pathParam("processId");
    String fileId = ctx.pathParam("fileId");
    // fileId is either "driver" or a taskId like "1", "2", etc.
    String fileName = fileId + ".log";
    Path logFile = Paths.get(LOG_BASE_DIR, processId, fileName);

    Map<String, String> uploaded = LogWriter.get().readUploaded(processId);
    if (uploaded != null) {
      String content = uploaded.get(fileName);
      if (content == null) {
        ctx.status(HttpCode.NOT_FOUND).result("Log file not found: " + processId + "/" + fileName);
        return;
      }
      ctx.header("Content-Type", "text/plain; charset=UTF-8");
      ctx.header("Content-Disposition", "attachment; filename=\"" + fileName + "\"");
      ctx.result(content);
      return;
    }

    if (!Files.exists(logFile) || !Files.isRegularFile(logFile)) {
      ctx.status(HttpCode.NOT_FOUND).result("Log file not found: " + processId + "/" + fileName);
      return;
    }

    ctx.header("Content-Type", "text/plain; charset=UTF-8");
    ctx.header("Content-Disposition", "attachment; filename=\"" + fileName + "\"");

    try {
      ctx.result(Files.newInputStream(logFile));
    } catch (IOException e) {
      LOG.error("Failed to read log file: {}", logFile, e);
      ctx.status(HttpCode.INTERNAL_SERVER_ERROR).result("Failed to read log file");
    }
  }

  public void downloadProcessLogs(Context ctx) {
    String processId = ctx.pathParam("processId");
    Path processDir = Paths.get(LOG_BASE_DIR, processId);
    Map<String, String> uploaded = LogWriter.get().readUploaded(processId);

    if (uploaded == null && (!Files.exists(processDir) || !Files.isDirectory(processDir))) {
      ctx.status(HttpCode.NOT_FOUND).result("Process log directory not found: " + processId);
      return;
    }

    String tarFileName = "compaction-logs-" + processId + ".tar";
    ctx.header("Content-Type", "application/x-tar");
    ctx.header("Content-Disposition", "attachment; filename=\"" + tarFileName + "\"");

    try {
      OutputStream out = ctx.res.getOutputStream();
      try (TarArchiveOutputStream tar = new TarArchiveOutputStream(new BufferedOutputStream(out))) {
        tar.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);

        if (uploaded != null) {
          for (Map.Entry<String, String> file : uploaded.entrySet()) {
            byte[] content = file.getValue().getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry entry = new TarArchiveEntry(file.getKey());
            entry.setSize(content.length);
            tar.putArchiveEntry(entry);
            tar.write(content);
            tar.closeArchiveEntry();
          }
          tar.finish();
          return;
        }

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(processDir, "*.log")) {
          for (Path logFile : stream) {
            long size = Files.size(logFile);
            TarArchiveEntry entry = new TarArchiveEntry(logFile.getFileName().toString());
            entry.setSize(size);
            tar.putArchiveEntry(entry);
            Files.copy(logFile, tar);
            tar.closeArchiveEntry();
          }
        }

        tar.finish();
      }
    } catch (IOException e) {
      LOG.error("Failed to create tar archive for process {}", processId, e);
    }
  }
}
