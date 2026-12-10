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

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ParamSignatureCalculator {
  public static final Logger LOG = LoggerFactory.getLogger(ParamSignatureCalculator.class);

  public static final SimpleDateFormat SIMPLE_DATE_FORMAT = new SimpleDateFormat("yyyyMMdd");

  public static String getMD5(byte[] bytes) {
    char[] hexDigits = {
      '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'
    };
    char[] str = new char[16 * 2];
    try {
      java.security.MessageDigest md = java.security.MessageDigest.getInstance("MD5");
      md.update(bytes);
      byte[] tmp = md.digest();
      int k = 0;
      for (int i = 0; i < 16; i++) {
        byte byte0 = tmp[i];
        str[k++] = hexDigits[byte0 >>> 4 & 0xf];
        str[k++] = hexDigits[byte0 & 0xf];
      }
    } catch (Exception e) {
      throw new RuntimeException("Calculate md5 value failed", e);
    }
    return new String(str);
  }

  /**
   * Calculates the MD5 hash of the given value.
   *
   * @param value the input value to calculate the MD5 hash
   * @return the MD5 hash of the given value as a string
   */
  public static String getMD5(String value) {
    return getMD5(value.getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Arranges argument pairs in ascending order, removes null values and concatenates them Example:
   * params: name=&value=111&age=11&sex=1&high=180&nick= The result is: age11high180sex1value111
   *
   * @param map The map to process
   * @return The resulting string
   */
  public static String generateParamStringWithValueList(Map<String, List<String>> map) {
    return map.entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .map(
            entry -> {
              List<String> sortedValues =
                  entry.getValue().stream()
                      .filter(value -> !StringUtils.isBlank(value))
                      .sorted()
                      .collect(Collectors.toList());

              return sortedValues.isEmpty()
                  ? ""
                  : entry.getKey() + decodeOrKeep(sortedValues.get(0));
            })
        .collect(Collectors.joining());
  }

  /**
   * Gets an ascending KeyValue concatenation string based on the request argument pair.
   *
   * <p>Example: params: name=&value=111&age=11&sex=1&high=180&nick= Remove null and arrange in
   * ascending order: age11high180sex1value111
   *
   * @param map input key-value pairs
   * @return an ascending, concatenated string without nulls; null if error occurs.
   */
  public static String generateParamStringWithValue(Map<String, String> map) {
    return map.keySet().stream()
        .sorted()
        .map(
            key -> {
              if (StringUtils.isNotBlank(map.get(key))) {
                return key + decodeOrKeep(map.get(key));
              }
              return null;
            })
        .filter(StringUtils::isNotBlank)
        .collect(Collectors.joining());
  }

  /**
   * The value URL-decoded once more, or as it is when it is not valid URL encoding (a lone or
   * trailing {@code %}, as in a search for "50%"). Query parameters arrive decoded already, so a
   * {@code %} the user typed is plain text here; OLake-UI's signer (Go's {@code url.QueryUnescape})
   * keeps such a value as it is, and so must this side, or the signatures differ.
   */
  private static String decodeOrKeep(String value) {
    try {
      return URLDecoder.decode(value, StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      return value;
    }
  }
}
