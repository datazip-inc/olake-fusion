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

package io.olake.fusion.table;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileContent;

/**
 * Counts of a table's live files at the checked snapshot, part of {@link TableHealth}, with the
 * size limits data files were sorted by. The health checks are worked out from them, the APIs show
 * them, and the next check adds on to them from the files new snapshots added and removed.
 */
public class HealthCounts {
  // the size limits data files were sorted by, in bytes
  private long targetSize;
  private long fragmentSize;
  private long minTargetSize;

  private long dataFiles;
  private long dataSize;
  private long records;
  // data files at fragment size or less, and their bytes
  private long fragmentFiles;
  private long fragmentBytes;
  // data files above fragment size but below the minimum target size, and their bytes
  private long undersizedFiles;
  private long undersizedBytes;
  private long equalityDeleteFiles;
  private long equalityDeleteRecords;
  // of those, delete files with no partition and their rows: global deletes, which every data
  // file has to read
  private long globalEqualityDeleteFiles;
  private long globalEqualityDeleteRecords;
  private long positionDeleteFiles;
  private long positionDeleteRecords;
  // small (medium) files that are the only small (medium) file in their partition: a Lite or
  // Medium run has nothing to merge them with
  private long loneSmallFiles;
  private long loneMediumFiles;
  // snapshots past the keep time that snapshot expiry would remove
  private long expiredSnapshots;

  public HealthCounts() {}

  public HealthCounts(long targetSize, long fragmentSize, long minTargetSize) {
    this.targetSize = targetSize;
    this.fragmentSize = fragmentSize;
    this.minTargetSize = minTargetSize;
  }

  /**
   * Adds (sign 1) or removes (sign -1) one file. A data file counts as a fragment, an undersized
   * file or neither by its size.
   */
  public void add(ContentFile<?> file, int sign) {
    long fileRecords = sign * file.recordCount();
    if (file.content() == FileContent.EQUALITY_DELETES) {
      equalityDeleteFiles += sign;
      equalityDeleteRecords += fileRecords;
      if (file.partition() == null || file.partition().size() == 0) {
        globalEqualityDeleteFiles += sign;
        globalEqualityDeleteRecords += fileRecords;
      }
    } else if (file.content() == FileContent.POSITION_DELETES) {
      positionDeleteFiles += sign;
      positionDeleteRecords += fileRecords;
    } else {
      long size = file.fileSizeInBytes();
      dataFiles += sign;
      dataSize += sign * size;
      records += fileRecords;
      if (size <= fragmentSize) {
        fragmentFiles += sign;
        fragmentBytes += sign * size;
      } else if (size <= minTargetSize) {
        undersizedFiles += sign;
        undersizedBytes += sign * size;
      }
    }
  }

  /** How a data file of this size counts: 1 small, 2 medium, 0 neither. */
  public int sizeClass(long size) {
    return size <= fragmentSize ? 1 : size <= minTargetSize ? 2 : 0;
  }

  /**
   * True when both were counted with the same size limits, so one can be added on to. Counts stored
   * without size limits never match.
   */
  public boolean sameSizes(HealthCounts other) {
    return targetSize > 0
        && targetSize == other.targetSize
        && fragmentSize == other.fragmentSize
        && minTargetSize == other.minTargetSize;
  }

  /** True when a file count went below zero, which only drift of added-on counts can cause. */
  public boolean anyNegative() {
    return dataFiles < 0
        || dataSize < 0
        || records < 0
        || fragmentFiles < 0
        || fragmentBytes < 0
        || undersizedFiles < 0
        || undersizedBytes < 0
        || equalityDeleteFiles < 0
        || equalityDeleteRecords < 0
        || globalEqualityDeleteFiles < 0
        || globalEqualityDeleteRecords < 0
        || positionDeleteFiles < 0
        || positionDeleteRecords < 0
        || loneSmallFiles < 0
        || loneMediumFiles < 0;
  }

  public HealthCounts copy() {
    HealthCounts copy = new HealthCounts(targetSize, fragmentSize, minTargetSize);
    copy.loneSmallFiles = loneSmallFiles;
    copy.loneMediumFiles = loneMediumFiles;
    copy.dataFiles = dataFiles;
    copy.dataSize = dataSize;
    copy.records = records;
    copy.fragmentFiles = fragmentFiles;
    copy.fragmentBytes = fragmentBytes;
    copy.undersizedFiles = undersizedFiles;
    copy.undersizedBytes = undersizedBytes;
    copy.equalityDeleteFiles = equalityDeleteFiles;
    copy.equalityDeleteRecords = equalityDeleteRecords;
    copy.globalEqualityDeleteFiles = globalEqualityDeleteFiles;
    copy.globalEqualityDeleteRecords = globalEqualityDeleteRecords;
    copy.positionDeleteFiles = positionDeleteFiles;
    copy.positionDeleteRecords = positionDeleteRecords;
    copy.expiredSnapshots = expiredSnapshots;
    return copy;
  }

  public long getTargetSize() {
    return targetSize;
  }

  public long getFragmentSize() {
    return fragmentSize;
  }

  public long getMinTargetSize() {
    return minTargetSize;
  }

  public long getDataFiles() {
    return dataFiles;
  }

  public long getDataSize() {
    return dataSize;
  }

  public long getRecords() {
    return records;
  }

  public long getFragmentFiles() {
    return fragmentFiles;
  }

  public long getFragmentBytes() {
    return fragmentBytes;
  }

  public long getUndersizedFiles() {
    return undersizedFiles;
  }

  public long getUndersizedBytes() {
    return undersizedBytes;
  }

  public long getEqualityDeleteFiles() {
    return equalityDeleteFiles;
  }

  public long getEqualityDeleteRecords() {
    return equalityDeleteRecords;
  }

  public long getGlobalEqualityDeleteFiles() {
    return globalEqualityDeleteFiles;
  }

  public long getGlobalEqualityDeleteRecords() {
    return globalEqualityDeleteRecords;
  }

  public long getPositionDeleteFiles() {
    return positionDeleteFiles;
  }

  public long getPositionDeleteRecords() {
    return positionDeleteRecords;
  }

  public long getLoneSmallFiles() {
    return loneSmallFiles;
  }

  public long getLoneMediumFiles() {
    return loneMediumFiles;
  }

  public void setLoneFiles(long loneSmallFiles, long loneMediumFiles) {
    this.loneSmallFiles = loneSmallFiles;
    this.loneMediumFiles = loneMediumFiles;
  }

  /** Small files a run can merge: those that share their partition with another small file. */
  public long mergeableSmallFiles() {
    return Math.max(0, fragmentFiles - loneSmallFiles);
  }

  /** Medium files a run can merge: those that share their partition with another medium file. */
  public long mergeableMediumFiles() {
    return Math.max(0, undersizedFiles - loneMediumFiles);
  }

  public long getExpiredSnapshots() {
    return expiredSnapshots;
  }

  public void setExpiredSnapshots(long expiredSnapshots) {
    this.expiredSnapshots = expiredSnapshots;
  }
}
