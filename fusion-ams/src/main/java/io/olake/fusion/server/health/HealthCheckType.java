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

package io.olake.fusion.server.health;

import io.olake.fusion.table.HealthCheckResult;
import io.olake.fusion.table.HealthCounts;
import io.olake.fusion.table.TableHealth;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;

/**
 * The health checks, in the order the APIs return them. Each one says what it measures from the
 * table's {@link HealthCounts}, how much that slows queries, when it is Warning or Critical, and
 * the parts of the reason the APIs show; {@link #evaluate} runs the same steps for all of them, and
 * {@code HealthInfoUtil.reason} puts the reason together. Latency comes from each check's formula,
 * fitted to the health benchmark; limits are the same for every table.
 */
public enum HealthCheckType {
  /**
   * Small files: data files at fragment size or less (target size ÷ fragment ratio) that a run can
   * merge; the only small file in a partition is not counted.
   */
  SMALL_FILES(
      0.20, 0.50, "MINOR", "Each one is a file every query has to open. Lite runs merge them.") {
    @Override
    long count(HealthCounts c) {
      return c.mergeableSmallFiles();
    }

    @Override
    double value(HealthCounts c) {
      return share(c.mergeableSmallFiles(), c.getDataFiles());
    }

    @Override
    double formula(HealthCounts c, double value) {
      return mergeableFileLatency(c, c.mergeableSmallFiles());
    }

    @Override
    public String describeValue(HealthCheckResult check, TableHealth health, boolean detailed) {
      HealthCounts c = health.getCounts();
      String text = pct(check.getValue()) + "% of data files are small files that can be merged";
      return detailed
          ? String.format(
              "%s (%d of %d files; %d files at %s or less in all)",
              text, count(c), c.getDataFiles(), c.getFragmentFiles(), size(c.getFragmentSize()))
          : text;
    }
  },

  /**
   * Medium files: data files above fragment size but below the minimum target size that a run can
   * merge; as for small files, the only one in a partition is not counted.
   */
  MEDIUM_FILES(
      null, 0.50, "MAJOR", "Queries open more files than needed. Medium runs merge them.") {
    @Override
    long count(HealthCounts c) {
      return c.mergeableMediumFiles();
    }

    @Override
    double value(HealthCounts c) {
      return share(c.mergeableMediumFiles(), c.getDataFiles());
    }

    @Override
    double formula(HealthCounts c, double value) {
      return mergeableFileLatency(c, c.mergeableMediumFiles());
    }

    @Override
    public String describeValue(HealthCheckResult check, TableHealth health, boolean detailed) {
      HealthCounts c = health.getCounts();
      String text = pct(check.getValue()) + "% of data files are medium files that can be merged";
      return detailed
          ? String.format(
              "%s (%d of %d files; %d files of %s–%s in all)",
              text,
              count(c),
              c.getDataFiles(),
              c.getUndersizedFiles(),
              size(c.getFragmentSize()),
              size(c.getMinTargetSize()))
          : text;
    }
  },

  /**
   * Equality deletes: the share of rows deleted. Global ones (delete files with no partition, every
   * delete of an unpartitioned table) apply to every data file; the others only to their partition.
   */
  EQUALITY_DELETES(
      0.01,
      0.05,
      "MINOR",
      "Every query has to match rows against the deleted keys. Lite runs turn them into position"
          + " deletes, which cost far less.") {
    @Override
    long count(HealthCounts c) {
      return c.getEqualityDeleteFiles();
    }

    @Override
    double value(HealthCounts c) {
      return rowShare(c.getEqualityDeleteRecords(), c.getRecords());
    }

    // 1.2 + 7.5 × r + 115 × g², 1 when there are none. r = share of rows deleted; g = share
    // deleted by delete files with no partition, which every row of the table is matched against.
    // Fitted to the health benchmark: global deletes (an unpartitioned table) within 7% of every
    // point (0.5% → 1.24×, 5% → 1.86×, 20% → 7.30×); deletes within their partition grow only
    // linearly, 1.2 + 7.5 × r within 2% (by year: 1% → 1.28×, 5% → 1.58×, 20% → 2.72×)
    @Override
    double formula(HealthCounts c, double value) {
      double global = rowShare(c.getGlobalEqualityDeleteRecords(), c.getRecords());
      return value == 0 ? 1 : 1.2 + 7.5 * value + 115 * global * global;
    }

    @Override
    public String describeValue(HealthCheckResult check, TableHealth health, boolean detailed) {
      String text = deletes("Equality deletes", check, health);
      HealthCounts c = health.getCounts();
      if (!detailed || c.getGlobalEqualityDeleteFiles() == 0) {
        return text;
      }
      // global: delete files with no partition, so every data file has to read them
      return c.getGlobalEqualityDeleteFiles() == c.getEqualityDeleteFiles()
          ? text + ", all global: every data file has to read them"
          : String.format(
              "%s; %s%% of rows (%d files) are global: every data file has to read them",
              text,
              pct(rowShare(c.getGlobalEqualityDeleteRecords(), c.getRecords())),
              c.getGlobalEqualityDeleteFiles());
    }
  },

  POSITION_DELETES(
      0.02,
      0.10,
      "MAJOR",
      "Queries skip these rows by position. Medium runs apply them where a file has more than 10%"
          + " of its rows deleted. Full runs apply all of them.") {
    @Override
    long count(HealthCounts c) {
      return c.getPositionDeleteFiles();
    }

    @Override
    double value(HealthCounts c) {
      return rowShare(c.getPositionDeleteRecords(), c.getRecords());
    }

    // 1 + 0.6 × r, r = share of rows deleted
    @Override
    double formula(HealthCounts c, double value) {
      return 1 + 0.6 * value;
    }

    @Override
    public String describeValue(HealthCheckResult check, TableHealth health, boolean detailed) {
      return deletes("Position deletes", check, health);
    }

    // a Medium run rewrites the files with more than 10% of their rows deleted. At Critical (10% of
    // the table) there is such a file; below it the deletes may be spread too thin for any
    @Override
    public String fixedBy(HealthCheckResult check) {
      return HealthStatus.CRITICAL.equals(check.getStatus()) ? super.fixedBy(check) : "FULL";
    }
  },

  /**
   * Snapshots past the keep time that snapshot expiry would remove; value and limits are counts.
   */
  SNAPSHOT_BUILDUP(
      1000.0,
      4000.0,
      "EXPIRY",
      "Every query loads them with the table metadata. Snapshot expiry removes them.") {
    @Override
    long count(HealthCounts c) {
      return c.getExpiredSnapshots();
    }

    @Override
    double value(HealthCounts c) {
      return c.getExpiredSnapshots();
    }

    // added = max(0.02 if 1,000+, snapshots ÷ 200,000); 200,000 = 0.03 s per 1,000 snapshots
    // against a 6 s full scan
    @Override
    double formula(HealthCounts c, double value) {
      double added = value / 200_000;
      return 1 + (value >= 1000 ? Math.max(0.02, added) : added);
    }

    @Override
    public String describeValue(HealthCheckResult check, TableHealth health, boolean detailed) {
      return String.format(
          Locale.ROOT, "%,d snapshots are older than the keep time", count(health.getCounts()));
    }

    @Override
    public String formatLimit(HealthCheckResult check, double limit) {
      return String.format(Locale.ROOT, "%,d", (long) limit);
    }
  };

  /**
   * Extra latency per small or medium file a run can merge, as a share of the files the table would
   * have at target size: fitted to the average of the health benchmark at 30 ms and 100 ms per
   * storage request.
   */
  static final double FILE_SLOPE = 0.038;

  private static final long MB = 1024L * 1024L;

  private final Double warning;
  private final Double critical;
  // the run that fixes a problem: MINOR (Lite), MAJOR (Medium) or EXPIRY (snapshot expiry)
  private final String fixedBy;
  // why a problem matters and the run that fixes it, the end of the reason
  private final String impact;

  HealthCheckType(Double warning, Double critical, String fixedBy, String impact) {
    this.warning = warning;
    this.critical = critical;
    this.fixedBy = fixedBy;
    this.impact = impact;
  }

  /** The check with this id, e.g. SMALL_FILES; null for an id this version does not know. */
  public static HealthCheckType of(String id) {
    for (HealthCheckType check : values()) {
      if (check.name().equals(id)) {
        return check;
      }
    }
    return null;
  }

  /** The value at which the check turns Warning; null when it has no Warning limit. */
  public Double warning() {
    return warning;
  }

  /** The value at which the check turns Critical. */
  public Double critical() {
    return critical;
  }

  /** The run that fixes this problem: MINOR, MAJOR, FULL or EXPIRY. */
  public String fixedBy(HealthCheckResult check) {
    return fixedBy;
  }

  /** Why a problem matters and the run that fixes it, the end of the reason. */
  public String impact() {
    return impact;
  }

  /** The number of files (or snapshots) behind the value, shown in the reason. */
  abstract long count(HealthCounts c);

  /** The measured value: a share (0-1) or, for snapshot buildup, a count. */
  abstract double value(HealthCounts c);

  /**
   * The check's value in words, the start of its reason, e.g. "12% of data files are small files";
   * detailed adds the counts behind it.
   */
  public abstract String describeValue(
      HealthCheckResult check, TableHealth health, boolean detailed);

  /** Query latency vs a clean table that this check alone causes (1 = no slowdown). */
  abstract double formula(HealthCounts c, double value);

  /** A limit as the reason shows it; a percentage by default. */
  public String formatLimit(HealthCheckResult check, double limit) {
    return pct(limit) + "%";
  }

  /** Works out this check from the table's counts. */
  final HealthCheckResult evaluate(HealthCounts c) {
    HealthCheckResult check = new HealthCheckResult();
    check.setCheck(name());
    check.setValue(value(c));
    check.setWarningLimit(warning);
    check.setCriticalLimit(critical);
    check.setAddedLatency(formula(c, check.getValue()) - 1);
    // from the value and the limits alone, for every check: a history point, which has the values,
    // gives the same status as the check did
    check.setStatus(
        HealthStatus.ofValue(check.getValue(), check.getWarningLimit(), check.getCriticalLimit()));
    return check;
  }

  // files ÷ data files
  private static double share(long files, long dataFiles) {
    return dataFiles == 0 ? 0 : (double) files / dataFiles;
  }

  // deleted rows ÷ rows, at most 1
  private static double rowShare(long deletedRows, long rows) {
    return rows == 0 ? 0 : (double) Math.min(deletedRows, rows) / rows;
  }

  // latency = 1 + FILE_SLOPE × files a run can merge ÷ files at target size
  private static double mergeableFileLatency(HealthCounts c, long mergeableFiles) {
    double filesAtTarget = Math.max(1.0, (double) c.getDataSize() / c.getTargetSize());
    return 1 + FILE_SLOPE * mergeableFiles / filesAtTarget;
  }

  // describeValue of the delete checks
  String deletes(String label, HealthCheckResult check, TableHealth health) {
    return String.format(
        "%s are %s%% of rows (%d files)", label, pct(check.getValue()), count(health.getCounts()));
  }

  /** A ratio as a percentage: whole numbers from 10%, one decimal below. */
  static String pct(double ratio) {
    double pct = ratio * 100;
    BigDecimal rounded =
        BigDecimal.valueOf(pct).setScale(pct >= 10 || pct == 0 ? 0 : 1, RoundingMode.HALF_UP);
    return rounded.stripTrailingZeros().toPlainString();
  }

  static String size(long bytes) {
    BigDecimal mb =
        BigDecimal.valueOf(bytes).divide(BigDecimal.valueOf(MB), 1, RoundingMode.HALF_UP);
    return mb.stripTrailingZeros().toPlainString() + " MB";
  }
}
