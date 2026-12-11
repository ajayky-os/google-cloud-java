/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.storage;

import static java.util.Objects.requireNonNull;

import com.google.api.core.ApiFuture;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.ReadChannel;
import com.google.cloud.RestorableState;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Package-private {@link StorageReadChannel} wrapper that delegates open-time and mid-stream stall
 * races to {@link HedgedReadRace} while managing stream offset, generation pinning, gzip detection,
 * non-blocking {@link #close()}, and outer {@link StorageMetricsContext} operation recording.
 *
 * <p>Uses the additive delay formula {@code effectiveDelay = delayMillis + chunkTarget / (20
 * MiB/s)} so large healthy reads do not trigger premature hedges while small reads remain
 * responsive.
 */
final class HedgedReadChannel implements StorageReadChannel {

  /**
   * Floor throughput (20 MiB/s = 20 KiB/ms) used in the additive effective delay formula {@code
   * delayMillis + chunkTarget / MIN_HEALTHY_THROUGHPUT_BYTES_PER_MS}.
   */
  static final long MIN_HEALTHY_THROUGHPUT_BYTES_PER_MS = 20L * 1024L;

  private final HedgingResources resources;
  private final HedgingStats stats;
  private final HttpReadHedgingConfig config;
  private final HedgedReadRace.ChildFactory childFactory;
  private final @Nullable StorageClientMetrics storageClientMetrics;
  private final @Nullable StorageMetricsContext metricsContext;
  private final AtomicBoolean metricsRecorded = new AtomicBoolean();
  private final long delayMillis;
  private final SettableApiFuture<BlobInfo> result = SettableApiFuture.create();

  private volatile boolean open = true;
  private volatile @Nullable HedgedReadRace currentRace;
  private volatile @Nullable Throwable lastOperationError;

  private ByteRangeSpec byteRangeSpec = ByteRangeSpec.nullRange();
  private int chunkSize = ByteSizeConstants._2MiB;
  private volatile @Nullable StorageReadChannel activeChild;
  private @Nullable Long generation;
  private @Nullable Long objectSize;
  private boolean gzipEncoded;
  private boolean lastReadStalled;
  private int totalHedges;

  HedgedReadChannel(
      HedgingResources resources,
      HttpReadHedgingConfig config,
      HedgedReadRace.ChildFactory childFactory) {
    this(resources, config, childFactory, null, null);
  }

  HedgedReadChannel(
      HedgingResources resources,
      HttpReadHedgingConfig config,
      HedgedReadRace.ChildFactory childFactory,
      @Nullable StorageClientMetrics storageClientMetrics,
      @Nullable StorageMetricsContext metricsContext) {
    this.resources = requireNonNull(resources, "resources must be non null");
    this.stats = resources.stats();
    this.config = requireNonNull(config, "config must be non null");
    this.childFactory = requireNonNull(childFactory, "childFactory must be non null");
    this.storageClientMetrics = storageClientMetrics;
    this.metricsContext = metricsContext;
    this.delayMillis = Math.max(0L, config.getHedgeDelay().toMillis());
  }

  @Override
  public StorageReadChannel setByteRangeSpec(ByteRangeSpec byteRangeSpec) {
    requireNonNull(byteRangeSpec, "byteRangeSpec must be non null");
    if (!byteRangeSpec.equals(this.byteRangeSpec)) {
      closeActiveChild();
      this.byteRangeSpec = byteRangeSpec;
      this.lastReadStalled = false;
    }
    return this;
  }

  @Override
  public ByteRangeSpec getByteRangeSpec() {
    return byteRangeSpec;
  }

  @Override
  public ApiFuture<BlobInfo> getObject() {
    return result;
  }

  @Override
  public void setChunkSize(int chunkSize) {
    this.chunkSize = chunkSize;
    StorageReadChannel ch = activeChild;
    if (ch != null) {
      ch.setChunkSize(chunkSize);
    }
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  /**
   * Closes this channel without blocking on a stalled {@link #read(ByteBuffer)}. Any in-flight race
   * is cancelled immediately and active child channels are closed.
   */
  @Override
  public void close() {
    open = false;
    try {
      HedgedReadRace race = currentRace;
      if (race != null) {
        race.cancelOnClose();
      }
      closeActiveChild();
      if (!result.isDone()) {
        result.setException(new ClosedChannelException());
      }
    } finally {
      if (metricsContext != null
          && storageClientMetrics != null
          && metricsRecorded.compareAndSet(false, true)) {
        metricsContext.recordOperation(storageClientMetrics, lastOperationError);
      }
    }
  }

  @Override
  public RestorableState<ReadChannel> capture() {
    return childFactory.open(byteRangeSpec, generation, chunkSize).capture();
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    if (!open) {
      throw new ClosedChannelException();
    }
    long diff = byteRangeSpec.length();
    if (diff <= 0 && byteRangeSpec.beginOffset() >= 0) {
      return -1;
    }
    if (!dst.hasRemaining()) {
      return 0;
    }
    long memCap = config.getMaxHedgeMemoryBytes();
    long maxChunk =
        memCap > 0L
            ? Math.min((long) config.getMaxHedgeBufferBytes(), memCap)
            : config.getMaxHedgeBufferBytes();
    int plannedChunk = (int) Math.min(dst.remaining(), maxChunk);
    long effDelayMillis = effectiveDelayMillis(plannedChunk);
    long start = System.nanoTime();
    int read;
    boolean raced = shouldRace();
    boolean hedgeWon = false;
    try {
      if (raced) {
        HedgedReadRace.Outcome outcome = readRaced(dst, plannedChunk, effDelayMillis);
        read = outcome.bytesRead;
        hedgeWon = outcome.hedgeWon;
      } else {
        read = readDirect(dst);
      }
      lastOperationError = null;
    } catch (Throwable t) {
      lastOperationError =
          (t instanceof IOException && t.getCause() instanceof StorageException) ? t.getCause() : t;
      if (!result.isDone()) {
        result.setException(t);
      }
      throw t;
    }
    long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    if (hedgeWon) {
      // A fresh winning hedge stream was just adopted; do not treat the race duration as a stall
      // on the new connection.
      lastReadStalled = false;
    } else if (!raced) {
      long directThreshold = effectiveDelayMillis(Math.max(0, read));
      lastReadStalled = read > 0 && elapsedMillis > directThreshold;
      if (lastReadStalled) {
        stats.recordStalledRead();
      }
    } else {
      lastReadStalled = elapsedMillis > effDelayMillis;
      if (lastReadStalled) {
        stats.recordStalledRead();
      }
    }
    if (read > 0) {
      byteRangeSpec = byteRangeSpec.withShiftBeginOffset(read);
    }
    updateMetadata();
    if (!open) {
      closeActiveChild();
      throw new ClosedChannelException();
    }
    return read;
  }

  /**
   * Computes the additive effective hedge delay: {@code delayMillis + chunkTarget / (20 MiB/s)}.
   * When {@code delayMillis == 0}, returns {@code 0} immediately.
   */
  long effectiveDelayMillis(int chunkTarget) {
    if (delayMillis <= 0L || chunkTarget <= 0) {
      return delayMillis;
    }
    return delayMillis + (chunkTarget / MIN_HEALTHY_THROUGHPUT_BYTES_PER_MS);
  }

  private boolean shouldRace() {
    if (!config.isEnabled()) {
      return false;
    }
    if (totalHedges >= config.getMaxTotalHedgesPerStream()) {
      if (lastReadStalled) {
        stats.recordBudgetExhausted();
      }
      return false;
    }
    if (activeChild == null) {
      return true;
    }
    if (gzipEncoded) {
      return false;
    }
    if (byteRangeSpec.beginOffset() < 0) {
      return false;
    }
    if (atEnd()) {
      return false;
    }
    if (config.isRaceEveryRead()) {
      return true;
    }
    return lastReadStalled;
  }

  private boolean atEnd() {
    long begin = byteRangeSpec.beginOffset();
    long end = byteRangeSpec.endOffset();
    if (end != ByteRangeSpec.EFFECTIVE_INFINITY) {
      return begin >= end;
    }
    return objectSize != null && begin >= objectSize;
  }

  private int readDirect(ByteBuffer dst) throws IOException {
    stats.recordDirectRead();
    StorageReadChannel child = activeChild;
    if (child == null) {
      stats.recordHttpGet(false);
      child = childFactory.open(byteRangeSpec, generation, chunkSize);
      activeChild = child;
    }
    return child.read(dst);
  }

  private HedgedReadRace.Outcome readRaced(ByteBuffer dst, int chunkTarget, long effDelayMillis)
      throws IOException {
    int initialDstPos = dst.position();
    StorageReadChannel primaryChild = activeChild;
    activeChild = null;
    int remainingBudget = Math.max(0, config.getMaxTotalHedgesPerStream() - totalHedges);

    HedgedReadRace.Request req =
        new HedgedReadRace.Request(
            dst,
            chunkTarget,
            effDelayMillis,
            chunkSize,
            byteRangeSpec,
            generation,
            gzipEncoded,
            primaryChild,
            remainingBudget,
            childFactory);
    HedgedReadRace race = new HedgedReadRace(req, resources, stats, config);

    // Dekker store-load check against concurrent close() before executing the race.
    currentRace = race;
    if (!open) {
      race.cancelOnClose();
      currentRace = null;
      HedgedReadRace.closeQuietly(primaryChild);
      throw new ClosedChannelException();
    }

    try {
      HedgedReadRace.Outcome outcome = race.execute();
      StorageReadChannel winner = outcome.winningChannel;
      // Dekker store-load check against close() landing right after race.execute() resolved.
      activeChild = winner;
      if (!open) {
        dst.position(initialDstPos);
        closeActiveChild();
        throw new ClosedChannelException();
      }
      return outcome;
    } catch (IOException | RuntimeException e) {
      activeChild = null;
      throw e;
    } finally {
      totalHedges += race.getHedgesDispatched();
      if (currentRace == race) {
        currentRace = null;
      }
    }
  }

  private void updateMetadata() {
    StorageReadChannel ch = activeChild;
    if (ch == null) {
      return;
    }
    BlobInfo info = HedgedReadRace.tryGetBlobInfo(ch);
    if (info == null) {
      return;
    }
    if (generation == null && info.getGeneration() != null) {
      generation = info.getGeneration();
    }
    if (objectSize == null && info.getSize() != null) {
      objectSize = info.getSize();
    }
    if (HedgedReadRace.isGzipInfo(info)) {
      gzipEncoded = true;
    }
    if (!result.isDone()) {
      result.set(info);
    }
  }

  private void closeActiveChild() {
    StorageReadChannel ch = activeChild;
    activeChild = null;
    HedgedReadRace.closeQuietly(ch);
  }
}
