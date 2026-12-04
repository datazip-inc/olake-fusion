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

import static io.olake.fusion.benchmark.BenchmarkFixtures.LINEITEM;
import static io.olake.fusion.benchmark.BenchmarkFixtures.lineitem;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Set;

class TestRf3Update {
  private static final Set<String> UPDATED =
      Set.of("l_quantity", "l_extendedprice", "l_discount", "l_tax", "l_comment");

  @Test
  void appliesRf3Formulas() {
    Record before = lineitem(1L, 1, 155190L);

    Record after = Rf3Update.apply(before, 1);

    assertEquals(new BigDecimal("10.00"), after.getField("l_quantity"));
    assertEquals(new BigDecimal("12451.90"), after.getField("l_extendedprice"));
    assertEquals(new BigDecimal("0.03"), after.getField("l_discount"));
    assertEquals(new BigDecimal("0.04"), after.getField("l_tax"));
    assertEquals("rf3 set 1", after.getField("l_comment"));
    for (Types.NestedField column : LINEITEM.columns()) {
      if (!UPDATED.contains(column.name())) {
        assertEquals(before.getField(column.name()), after.getField(column.name()), column.name());
      }
    }
  }

  @Test
  void wrapsAtModuloBounds() {
    Record after = Rf3Update.apply(lineitem(60L, 3, 155190L), 5);

    assertEquals(new BigDecimal("37.00"), after.getField("l_quantity"));
    assertEquals(new BigDecimal("0.02"), after.getField("l_discount"));
    assertEquals(new BigDecimal("0.08"), after.getField("l_tax"));
  }
}
