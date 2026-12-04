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

import org.apache.iceberg.data.Record;

import java.math.BigDecimal;

/** The RF3 update of one lineitem row (R6). */
public final class Rf3Update {
  private Rf3Update() {}

  /** Returns a copy of the row with the RF3 values for set k; other columns are unchanged. */
  public static Record apply(Record row, int setNumber) {
    long orderKey = (Long) row.getField("l_orderkey");
    int lineNumber = (Integer) row.getField("l_linenumber");
    long partKey = (Long) row.getField("l_partkey");
    long quantity = 1 + Math.floorMod(orderKey + 7L * lineNumber + setNumber, 50L);
    Record updated = row.copy();
    updated.setField("l_quantity", cents(quantity * 100));
    updated.setField(
        "l_extendedprice", BigDecimal.valueOf(quantity).multiply(retailPrice(partKey)).setScale(2));
    updated.setField("l_discount", cents(Math.floorMod(orderKey + lineNumber + setNumber, 11L)));
    updated.setField("l_tax", cents(Math.floorMod(orderKey + 2L * lineNumber + setNumber, 9L)));
    updated.setField("l_comment", "rf3 set " + setNumber);
    return updated;
  }

  /** TPC-H p_retailprice: (90000 + ((p div 10) mod 20001) + 100 * (p mod 1000)) / 100. */
  static BigDecimal retailPrice(long partKey) {
    return cents(90000 + (partKey / 10) % 20001 + 100 * (partKey % 1000));
  }

  private static BigDecimal cents(long cents) {
    return BigDecimal.valueOf(cents, 2);
  }
}
