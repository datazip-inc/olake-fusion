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

package io.olake.fusion.perf.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Runs kubectl, as {@code k8s.kubectl} configures it, against the optimizer's namespace. */
public final class Kubectl {
  private static final long TIMEOUT_SECONDS = 60;

  private final List<String> command;

  /**
   * @param command the kubectl command and its options, space-separated (for example {@code kubectl
   *     --context kind-x -n spark}); it must reach the optimizer's namespace
   */
  public Kubectl(String command) {
    this.command = Arrays.asList(command.trim().split("\\s+"));
  }

  /** Runs kubectl with {@code args} and returns its output; fails on a non-zero exit. */
  public String run(String... args) {
    List<String> full = new ArrayList<>(command);
    full.addAll(Arrays.asList(args));
    return run(full);
  }

  private static String run(List<String> command) {
    try {
      Process process = new ProcessBuilder(command).redirectErrorStream(false).start();
      byte[] out = process.getInputStream().readAllBytes();
      byte[] err = process.getErrorStream().readAllBytes();
      if (!process.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        throw new PerfException("kubectl did not finish within " + TIMEOUT_SECONDS + " s");
      }
      if (process.exitValue() != 0) {
        throw new PerfException(
            "kubectl failed (exit "
                + process.exitValue()
                + "): "
                + new String(err, StandardCharsets.UTF_8).trim());
      }
      return new String(out, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new PerfException("Cannot run kubectl: " + e.getMessage(), e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PerfException("Interrupted while running kubectl", e);
    }
  }
}
