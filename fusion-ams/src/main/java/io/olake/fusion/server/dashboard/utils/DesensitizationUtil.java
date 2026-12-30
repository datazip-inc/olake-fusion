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

package io.olake.fusion.server.dashboard.utils;

import java.util.Locale;

/** Util to desensitize sensitive data. */
public class DesensitizationUtil {
  public static String COMMON_SECRET_FORMAT = "********";

  public static String desensitize(Object data) {
    return COMMON_SECRET_FORMAT;
  }

  public static boolean isDesensitized(Object data) {
    return COMMON_SECRET_FORMAT.equals(data);
  }

  public static boolean isSensitiveKey(String key) {
    if (key == null) {
      return false;
    }

    String normalizedKey = key.toLowerCase(Locale.ROOT);

    return normalizedKey.endsWith("password")
        || normalizedKey.endsWith("secret-access-key")
        || normalizedKey.endsWith("access-key-id")
        || normalizedKey.endsWith("token")
        || normalizedKey.endsWith("credential");
  }
}
