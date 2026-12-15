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

package io.olake.fusion.benchmark;

import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.FileIO;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/** A results CSV with one writer, rewritten in full on every append (D-7). */
public class ResultsFile {
  private final FileIO io;
  private final String path;
  private final String header;

  public ResultsFile(FileIO io, String path, String header) {
    this.io = io;
    this.path = path;
    this.header = header;
  }

  public String path() {
    return path;
  }

  public void append(String csvLine) {
    List<String> lines = lines();
    lines.add(csvLine);
    try (OutputStream out = io.newOutputFile(path).createOrOverwrite()) {
      out.write((String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write " + path, e);
    }
  }

  /** All lines, header first. */
  public List<String> lines() {
    List<String> lines = new ArrayList<>();
    if (!exists(io, path)) {
      lines.add(header);
      return lines;
    }
    lines.addAll(readLines(io, path));
    return lines;
  }

  static boolean exists(FileIO io, String path) {
    try {
      return io.newInputFile(path).exists();
    } catch (NotFoundException e) {
      return false;
    }
  }

  static List<String> readLines(FileIO io, String path) {
    try (InputStream in = io.newInputFile(path).newStream()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8)
          .lines()
          .collect(Collectors.toList());
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + path, e);
    }
  }
}
