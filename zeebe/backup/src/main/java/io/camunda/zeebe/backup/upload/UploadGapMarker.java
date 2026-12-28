/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.upload;

import io.camunda.zeebe.backup.segment.BackupSegment;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.OptionalLong;

/** Continuity of the uploaded log at the end of a broker segment or rollup. */
public final class UploadGapMarker {
  /**
   * Segment metadata key marking a segment uploaded after a log-compaction gap. Its value is the
   * first index uploaded after the gap, or a later index bounding it, as 8 big-endian bytes, so
   * store-tail recovery keeps {@code contiguous = false} and can tell whether a newer confirmed
   * backup checkpoint supersedes the gap.
   */
  static final int KEY = 0x7001;

  private UploadGapMarker() {}

  public static Map<Integer, byte[]> metadata(final OptionalLong since) {
    return since.isPresent()
        ? Map.of(KEY, ByteBuffer.allocate(Long.BYTES).putLong(since.getAsLong()).array())
        : Map.of();
  }

  /** A marker without a valid index still bounds the gap by the segment it marks. */
  public static OptionalLong read(final BackupSegment segment) {
    final var marker = segment.metadata().unknown().get(KEY);
    if (marker == null) {
      return OptionalLong.empty();
    }
    final long since = marker.length == Long.BYTES ? ByteBuffer.wrap(marker).getLong() : 0L;
    return OptionalLong.of(since > 0L ? since : segment.footer().indices().last());
  }
}
