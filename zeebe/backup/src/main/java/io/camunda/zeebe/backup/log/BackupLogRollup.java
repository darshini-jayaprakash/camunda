/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.log;

import io.camunda.zeebe.backup.api.ObjectStore;
import io.camunda.zeebe.backup.common.BackupCompressor;
import io.camunda.zeebe.backup.log.SegmentProber.Probe;
import io.camunda.zeebe.backup.segment.BackupSegmentFooter;
import io.camunda.zeebe.backup.segment.BackupSegmentKey;
import io.camunda.zeebe.backup.segment.BackupSegmentLevel;
import io.camunda.zeebe.backup.segment.BackupSegmentWriter;
import io.camunda.zeebe.backup.segment.HistoryLineage.Stretch;
import io.camunda.zeebe.backup.segment.LogId;
import io.camunda.zeebe.backup.upload.UploadGapMarker;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

/**
 * Blocking rollup pass 1. Publishes new objects only. A failure may leave complete rollups from
 * earlier runs or an unacknowledged PUT; a retry may create duplicates. No rollup is proof that its
 * inputs can be removed. Use a stable inventory: grace and listing do not fence concurrent writers
 * that can still publish conflicting copies or change continuity at the same index.
 *
 * <p>One caller, one store operation at a time, one pair of scratch files per run. Only compact
 * descriptors survive each probe. Limit a stretch to 65,536 canonical objects. Each run stages at
 * most 256 MiB of compressed input and allows 1 GiB of decoded entries, charging the full body for
 * each overlap reread. Oversized runs fail rather than omitting a conflicting copy; retry with
 * smaller disjoint stretches. Callers must bound concurrent passes and provide private scratch
 * storage cleaned on restart.
 */
public final class BackupLogRollup {
  private final Limits limits;
  private final ObjectStore store;
  private final BackupCompressor compressor;
  private final Path scratchDirectory;
  private final RetryingObjectReader reader;
  private final SegmentProber prober;

  public BackupLogRollup(
      final ObjectStore store, final BackupCompressor compressor, final Path scratchDirectory) {
    this(store, compressor, scratchDirectory, new Limits(65_536, 16L << 20, 256L << 20, 1L << 30));
  }

  BackupLogRollup(
      final ObjectStore store,
      final BackupCompressor compressor,
      final Path scratchDirectory,
      final Limits limits) {
    this.limits = limits;
    this.store = store;
    this.compressor = compressor;
    this.scratchDirectory = scratchDirectory;
    reader = new RetryingObjectReader(store, Thread::sleep);
    prober = new SegmentProber(reader, Runnable::run);
  }

  /**
   * Rolls up whole broker objects strictly older than {@code cutoff} within one fork-free stretch
   * of {@code logId}. The caller supplies the resolved bounds, excluding entries belonging to
   * ancestors and stopping at the next fork. Returns the number of new rollups.
   */
  public int rollUp(final LogId logId, final Stretch stretch, final Instant cutoff)
      throws IOException {
    if (stretch.afterIndex() == stretch.throughIndex()) {
      return 0;
    }
    final var inventory = inventory(logId, stretch, cutoff);
    final var inputs = inventory.inputs;
    // Keys sort by last index. A later-ending input may start earlier and even bridge a gap.
    inputs.sort(Comparator.comparingLong(Input::first));
    int published = 0;
    for (int start = 0; start < inputs.size(); ) {
      final int end = runEnd(inputs, start);
      final var run = inputs.subList(start, end);
      final long last = run.stream().mapToLong(Input::last).max().orElseThrow();
      if (run.size() > 1 && inventory.canPublish(run.getFirst().first(), last)) {
        publish(logId, run, inventory.gap(last));
        published++;
      }
      start = end;
    }
    return published;
  }

  private Inventory inventory(final LogId logId, final Stretch stretch, final Instant cutoff) {
    final var history = stretch.historyId();
    final var prefix = logId.segmentsPrefix(history);
    final var inventory = new Inventory();
    String cursor = SegmentListing.startAfter(logId, history, stretch.afterIndex() + 1);
    int count = 0;
    while (true) {
      final var page = reader.list(prefix, cursor, BackupLogView.DEFAULT_LIST_PAGE_SIZE);
      if (page.isEmpty()) {
        return inventory;
      }
      for (final var listed : SegmentListing.matching(page, logId, history)) {
        final long last = listed.key().lastIndex();
        if (last > stretch.throughIndex()) {
          return inventory;
        }
        if (last <= stretch.afterIndex()) {
          continue;
        }
        if (++count > limits.objects()) {
          throw new BackupLogException("Too many objects in " + stretch);
        }
        if (!listed.object().lastModified().isBefore(cutoff)) {
          inventory.defer(last);
          continue;
        }
        switch (prober.probe(listed, logId)) {
          case final Probe.Invalid invalid -> throw invalid.error();
          case final Probe.Valid valid when valid.firstIndex() > stretch.afterIndex() ->
              inventory.add(valid);
          case Probe.Valid ignored -> inventory.defer(last);
        }
      }
      cursor = page.getLast().key();
    }
  }

  // Cut only between disjoint objects, so every overlap gets checked within one run.
  private int runEnd(final List<Input> inputs, final int start) {
    long bytes = 0;
    long last = 0;
    int afterRecords = start;
    int end = start;
    while (end < inputs.size()) {
      final var next = inputs.get(end);
      if (end > start
          && next.first() > last
          && (next.first() - last > 1 || bytes >= limits.targetBytes())) {
        break;
      }
      if (next.footer().bodyLength() > limits.stagedBytes() - bytes) {
        throw new BackupLogException("Rollup exceeds compressed scratch limit at " + next.key());
      }
      bytes += next.footer().bodyLength();
      if (next.footer().positions().isPresent() || (afterRecords == end && next.first() <= last)) {
        afterRecords = end + 1;
      }
      last = Math.max(last, next.last());
      end++;
    }
    // Like broker uploads, a positioned rollup must end at the latest application entry:
    // latestSegmentWithRecords uses its last index to locate that entry.
    return afterRecords > start ? afterRecords : end;
  }

  // Inputs are sorted by start, so the first overlap must be between adjacent inputs.
  private static int decoderCount(final List<Input> run) {
    for (int i = 1; i < run.size(); i++) {
      if (run.get(i).first() <= run.get(i - 1).last()) {
        return 2;
      }
    }
    return 1;
  }

  private void publish(final LogId logId, final List<Input> run, final OptionalLong gap)
      throws IOException {
    Files.createDirectories(scratchDirectory);
    final var bodies = Files.createTempFile(scratchDirectory, "rollup-", ".bodies");
    try {
      download(run, bodies);
      final var output = Files.createTempFile(scratchDirectory, "rollup-", ".seg");
      try {
        final var footer =
            compressor.withRawFrameBuffers(
                decoderCount(run), () -> write(logId, run, bodies, output, gap));
        final var key = BackupSegmentKey.random(logId, footer.historyId(), footer.indices().last());
        store.putStagedFile(key.key(), output);
      } finally {
        Files.deleteIfExists(output);
      }
    } finally {
      Files.deleteIfExists(bodies);
    }
  }

  private void download(final List<Input> run, final Path bodies) throws IOException {
    try (final var out = new BufferedOutputStream(Files.newOutputStream(bodies))) {
      for (final var input : run) {
        final long length = input.footer().bodyLength();
        try (final var body =
            reader
                .openRange(input.key(), 0, length)
                .orElseThrow(() -> new IOException("Missing rollup input " + input.key()))) {
          if (body.transferTo(out) != length) {
            throw new IOException("Wrong body length for " + input.key());
          }
        }
      }
    }
  }

  private BackupSegmentFooter write(
      final LogId logId,
      final List<Input> run,
      final Path bodies,
      final Path output,
      final OptionalLong gap)
      throws IOException {
    // Share the broker's frame target: each frame is one turn on the shared compression worker.
    final var options =
        BackupSegmentWriter.Options.DEFAULT
            .withLevel(BackupSegmentLevel.ROLLUP)
            .withExtraMetadata(UploadGapMarker.metadata(gap));
    try (final var stream = Files.newInputStream(bodies);
        final var entries = new RollupEntries(bodies, stream, run, limits.decodedBytes());
        final var out = new BufferedOutputStream(Files.newOutputStream(output));
        final var writer =
            BackupSegmentWriter.open(out, logId, run.getFirst().footer().historyId(), options)) {
      while (true) {
        final var footer = compressor.compress(() -> entries.writeFrame(writer));
        if (footer != null) {
          return footer;
        }
      }
    }
  }

  record Limits(int objects, long targetBytes, long stagedBytes, long decodedBytes) {}

  private static final class Inventory {
    private final List<Input> inputs = new ArrayList<>();
    private final Map<Long, Long> skipFrom = new HashMap<>();
    private final Map<Long, Long> gaps = new HashMap<>();

    void add(final Probe.Valid valid) {
      final var footer = valid.footer();
      final long last = footer.indices().last();
      if (footer.level().equals(BackupSegmentLevel.BROKER)) {
        inputs.add(new Input(valid.listed().object().key(), footer));
      } else if (footer.level().equals(BackupSegmentLevel.ROLLUP)) {
        // An existing rollup may cover only the suffix of a longer broker run.
        skipFrom.merge(last, valid.firstIndex(), Math::min);
      } else {
        defer(last);
        return;
      }
      // A new random suffix can win tail recovery. Keep the most conservative gap among
      // copies of that tail, but not earlier gaps cleared by a checkpoint.
      UploadGapMarker.read(valid.segment()).ifPresent(gap -> gaps.merge(last, gap, Math::max));
    }

    OptionalLong gap(final long last) {
      final var gap = gaps.get(last);
      return gap == null ? OptionalLong.empty() : OptionalLong.of(gap);
    }

    void defer(final long last) {
      // A recent or unknown sibling may carry a gap we can't account for. Skip every start.
      skipFrom.put(last, 0L);
    }

    boolean canPublish(final long first, final long last) {
      final var skip = skipFrom.get(last);
      return skip == null || first < skip;
    }
  }

  record Input(String key, BackupSegmentFooter footer) {
    long first() {
      return footer.indices().first();
    }

    long last() {
      return footer.indices().last();
    }
  }
}
