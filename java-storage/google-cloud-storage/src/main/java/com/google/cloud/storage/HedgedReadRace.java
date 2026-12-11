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
import com.google.cloud.ReadChannel;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * One-shot concurrent primary-vs-hedge read race coordinator.
 *
 * <p>The constructor is inert (performs no I/O and schedules no tasks), so callers can safely
 * publish a {@code HedgedReadRace} instance for Dekker-ordered {@link #cancelOnClose()} visibility
 * before invoking {@link #execute()}.
 *
 * <p>Ownership rules:
 *
 * <ul>
 *   <li>Ownership of {@link Request#existingPrimary} transfers into the race on {@link #execute()};
 *       the race closes it unless it wins.
 *   <li>On success, ownership of {@link Outcome#winningChannel} transfers to the caller; every
 *       losing child channel is closed by the race.
 *   <li>On any exceptional or cancelled exit, {@link Request#dst}'s position is rewound to its
 *       initial offset and all child channels opened or owned by the race are closed.
 * </ul>
 */
final class HedgedReadRace {

  /** Piece size copied by the primary into the caller's destination buffer per piece commit. */
  private static final int PRIMARY_PIECE_BYTES = 64 * 1024;

  private static final long RESOURCES_CLOSED_POLL_MILLIS = 250L;

  interface ChildFactory {
    StorageReadChannel open(ByteRangeSpec spec, @Nullable Long generation, int chunkSize);
  }

  static final class Request {
    final ByteBuffer dst;
    final int chunkTarget;
    final long effDelayMillis;
    final int chunkSize;
    final ByteRangeSpec byteRangeSpec;
    final @Nullable Long generation;
    final boolean gzipEncoded;
    final @Nullable StorageReadChannel existingPrimary;
    final int maxRemainingHedges;
    final ChildFactory childFactory;

    Request(
        ByteBuffer dst,
        int chunkTarget,
        long effDelayMillis,
        int chunkSize,
        ByteRangeSpec byteRangeSpec,
        @Nullable Long generation,
        boolean gzipEncoded,
        @Nullable StorageReadChannel existingPrimary,
        int maxRemainingHedges,
        ChildFactory childFactory) {
      this.dst = requireNonNull(dst, "dst must be non null");
      this.chunkTarget = chunkTarget;
      this.effDelayMillis = effDelayMillis;
      this.chunkSize = chunkSize;
      this.byteRangeSpec = requireNonNull(byteRangeSpec, "byteRangeSpec must be non null");
      this.generation = generation;
      this.gzipEncoded = gzipEncoded;
      this.existingPrimary = existingPrimary;
      this.maxRemainingHedges = Math.max(0, maxRemainingHedges);
      this.childFactory = requireNonNull(childFactory, "childFactory must be non null");
    }
  }

  static final class Outcome {
    final @Nullable StorageReadChannel winningChannel;
    final int bytesRead;
    final boolean hedgeWon;

    Outcome(@Nullable StorageReadChannel winningChannel, int bytesRead, boolean hedgeWon) {
      this.winningChannel = winningChannel;
      this.bytesRead = bytesRead;
      this.hedgeWon = hedgeWon;
    }
  }

  private static final class RaceResult {
    final @Nullable StorageReadChannel channel;
    final int bytesRead;
    final boolean hedgeWon;
    final @Nullable Throwable error;

    private RaceResult(
        @Nullable StorageReadChannel channel,
        int bytesRead,
        boolean hedgeWon,
        @Nullable Throwable error) {
      this.channel = channel;
      this.bytesRead = bytesRead;
      this.hedgeWon = hedgeWon;
      this.error = error;
    }

    static RaceResult success(StorageReadChannel channel, int bytesRead, boolean hedgeWon) {
      return new RaceResult(channel, bytesRead, hedgeWon, null);
    }

    static RaceResult failure(Throwable error) {
      return new RaceResult(null, 0, false, error);
    }
  }

  private static final class HedgeDispatchPlan {
    final int hedgeStart;
    final @Nullable Long generation;
    final int neededBytes;

    HedgeDispatchPlan(int hedgeStart, @Nullable Long generation, int neededBytes) {
      this.hedgeStart = hedgeStart;
      this.generation = generation;
      this.neededBytes = neededBytes;
    }
  }

  private final Request request;
  private final HedgingResources resources;
  private final HedgingStats stats;
  private final HttpReadHedgingConfig config;
  private final int initialDstPos;
  private final RaceState state;
  private final AtomicBoolean executed = new AtomicBoolean();
  private final AtomicInteger hedgesDispatched = new AtomicInteger();

  HedgedReadRace(
      Request request,
      HedgingResources resources,
      HedgingStats stats,
      HttpReadHedgingConfig config) {
    this.request = requireNonNull(request, "request must be non null");
    this.resources = requireNonNull(resources, "resources must be non null");
    this.stats = requireNonNull(stats, "stats must be non null");
    this.config = requireNonNull(config, "config must be non null");
    this.initialDstPos = request.dst.position();
    this.state = new RaceState(request.dst, initialDstPos, request.generation, request.gzipEncoded);
  }

  /** Cancels this race. Thread-safe and idempotent before, during, or after {@link #execute()}. */
  void cancelOnClose() {
    state.cancelOnClose();
  }

  /** Returns the number of hedge attempts dispatched by this race (safe to call in finally). */
  int getHedgesDispatched() {
    return hedgesDispatched.get();
  }

  /** Executes the primary-vs-hedge race. May be called at most once per instance. */
  Outcome execute() throws IOException {
    if (!executed.compareAndSet(false, true)) {
      throw new IllegalStateException("HedgedReadRace may only be executed once");
    }
    if (request.existingPrimary == null) {
      stats.recordOpenRace();
    } else {
      stats.recordMidStreamRace();
    }

    // Fast path if cancelOnClose() was invoked before execute() started.
    if (state.isCancelled()) {
      closeQuietly(request.existingPrimary);
      throw new ClosedChannelException();
    }

    HedgingAttemptContext primaryCtx = new HedgingAttemptContext();
    if (!state.registerAttempt(primaryCtx)) {
      closeQuietly(request.existingPrimary);
      throw new ClosedChannelException();
    }

    Runnable primary = () -> runPrimary(primaryCtx);
    if (!resources.submitPrimary(primary)) {
      primary.run();
    }

    int maxHedges = Math.min(config.getMaxHedgesPerRace(), request.maxRemainingHedges);
    for (int dispatched = 0; dispatched < maxHedges; ) {
      if (awaitResolved(request.effDelayMillis)) {
        break;
      }
      if (resources.isClosed()) {
        state.cancelOnClose();
        break;
      }
      HedgeDispatchPlan plan = state.planHedgeDispatch(request.byteRangeSpec, request.chunkTarget);
      if (plan == null) {
        // Resolved, cancelled, or unsafe to splice onto unpinned/gzip primary progress.
        break;
      }
      if (!resources.tryAcquireHedgePermit()) {
        break;
      }
      ByteBuffer slab = null;
      boolean submitted = false;
      try {
        slab = resources.tryAllocateHedgeBuffer(plan.neededBytes);
        if (slab == null) {
          break;
        }
        HedgingAttemptContext hedgeCtx = new HedgingAttemptContext();
        if (!state.registerAttempt(hedgeCtx)) {
          break;
        }
        state.activeAttempts.incrementAndGet();
        HedgeTask hedge = new HedgeTask(hedgeCtx, slab, plan.hedgeStart, plan.generation);
        if (!resources.submitHedge(hedge)) {
          resources.releaseHedgeBuffer(slab);
          slab = null;
          // submitHedge already released the concurrency slot.
          state.exitAttempt(false);
          submitted = true;
          break;
        }
        submitted = true;
        dispatched++;
        hedgesDispatched.incrementAndGet();
        stats.recordHedgeDispatched();
      } finally {
        if (!submitted) {
          resources.releaseHedgeBuffer(slab);
          resources.releaseHedgeSlot();
        }
      }
    }

    RaceResult race;
    while (true) {
      try {
        race = state.future.get(RESOURCES_CLOSED_POLL_MILLIS, TimeUnit.MILLISECONDS);
        break;
      } catch (TimeoutException e) {
        if (resources.isClosed()) {
          state.cancelOnClose();
        }
      } catch (InterruptedException e) {
        throw handleCallerInterrupt();
      } catch (ExecutionException e) {
        throw rethrowError(e.getCause());
      }
    }

    if (race.error != null) {
      stats.recordRaceFailed();
      throw rethrowError(race.error);
    }
    return new Outcome(race.channel, race.bytesRead, race.hedgeWon);
  }

  private void runPrimary(HedgingAttemptContext ctx) {
    StorageReadChannel ch = request.existingPrimary;
    boolean won = false;
    try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx)) {
      if (ctx.isAborted()) {
        return;
      }
      if (ch == null) {
        stats.recordHttpGet(false);
        ch =
            request.childFactory.open(request.byteRangeSpec, request.generation, request.chunkSize);
      }
      byte[] piece = new byte[Math.min(PRIMARY_PIECE_BYTES, request.chunkTarget)];
      int total = 0;
      boolean eof = false;
      boolean metadataPublished = false;
      while (total < request.chunkTarget) {
        if (ctx.isAborted()) {
          break;
        }
        int toRead = Math.min(piece.length, request.chunkTarget - total);
        ByteBuffer pieceBuf = ByteBuffer.wrap(piece, 0, toRead);
        int n = ch.read(pieceBuf);
        if (n < 0) {
          eof = true;
          break;
        }
        if (n == 0) {
          continue;
        }
        if (!metadataPublished) {
          state.publishPrimaryMetadata(ch);
          metadataPublished = true;
        }
        if (!state.commitPrimaryPiece(piece, n)) {
          break;
        }
        total += n;
        // Return promptly on first progress if the stream is a suffix range, matching standard
        // ReadChannel single-read semantics.
        if (request.byteRangeSpec.beginOffset() < 0) {
          break;
        }
      }
      if (!ctx.isAborted() && (total > 0 || eof)) {
        int resultBytes = (total == 0 && eof) ? -1 : total;
        won = state.winPrimary(ch, resultBytes, ctx);
      }
    } catch (Throwable t) {
      if (!ctx.isAborted()) {
        state.recordFailure(t);
      }
    } finally {
      if (!won) {
        stats.recordAttemptLost();
        closeQuietly(ch);
      }
      state.exitAttempt(false);
    }
  }

  private final class HedgeTask implements HedgingResources.CancelableTask {
    private final HedgingAttemptContext ctx;
    private final ByteBuffer slab;
    private final int hedgeStart;
    private final @Nullable Long gen;

    HedgeTask(HedgingAttemptContext ctx, ByteBuffer slab, int hedgeStart, @Nullable Long gen) {
      this.ctx = ctx;
      this.slab = slab;
      this.hedgeStart = hedgeStart;
      this.gen = gen;
    }

    @Override
    public void run() {
      runHedge(ctx, slab, hedgeStart, gen);
    }

    @Override
    public void cancelOnShutdown() {
      resources.releaseHedgeBuffer(slab);
      state.recordFailure(new ClosedChannelException());
      state.exitAttempt(true);
    }
  }

  private void runHedge(
      HedgingAttemptContext ctx, ByteBuffer slab, int hedgeStart, @Nullable Long gen) {
    StorageReadChannel ch = null;
    boolean won = false;
    try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx)) {
      if (ctx.isAborted()) {
        return;
      }
      ByteRangeSpec hedgeSpec =
          hedgeStart > 0
              ? request.byteRangeSpec.withShiftBeginOffset(hedgeStart)
              : request.byteRangeSpec;
      stats.recordHttpGet(true);
      ch = request.childFactory.open(hedgeSpec, gen, request.chunkSize);
      int target = Math.min(slab.capacity(), Math.max(1, request.chunkTarget - hedgeStart));
      slab.clear();
      slab.limit(target);
      int total = 0;
      boolean eof = false;
      while (total < target) {
        if (ctx.isAborted()) {
          break;
        }
        int n = ch.read(slab);
        if (n < 0) {
          eof = true;
          break;
        }
        if (n == 0) {
          continue;
        }
        total += n;
        // On a suffix range, allow early win once progress has been made.
        if (request.byteRangeSpec.beginOffset() < 0) {
          break;
        }
      }
      if (!ctx.isAborted() && (total > 0 || eof)) {
        won = state.winHedge(ch, request.dst, slab, hedgeStart, total, eof, ctx);
      }
    } catch (Throwable t) {
      if (!ctx.isAborted()) {
        state.recordFailure(t);
      }
    } finally {
      resources.releaseHedgeBuffer(slab);
      if (!won) {
        stats.recordAttemptLost();
        closeQuietly(ch);
      }
      state.exitAttempt(true);
    }
  }

  private boolean awaitResolved(long millis) throws IOException {
    if (millis <= 0L) {
      return state.future.isDone();
    }
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    while (true) {
      long remainingNanos = deadline - System.nanoTime();
      if (remainingNanos <= 0L) {
        return state.future.isDone();
      }
      long waitNanos =
          Math.min(remainingNanos, TimeUnit.MILLISECONDS.toNanos(RESOURCES_CLOSED_POLL_MILLIS));
      try {
        state.future.get(waitNanos, TimeUnit.NANOSECONDS);
        return true;
      } catch (TimeoutException e) {
        if (resources.isClosed()) {
          state.cancelOnClose();
          return true;
        }
      } catch (ExecutionException e) {
        return true;
      } catch (InterruptedException e) {
        throw handleCallerInterrupt();
      }
    }
  }

  private InterruptedIOException handleCallerInterrupt() {
    Thread.currentThread().interrupt();
    state.cancelOnCallerInterrupt();
    // If a winner resolved concurrently right before interrupt, close its channel and restore dst.
    RaceResult resolved = state.future.getNow(null);
    if (resolved != null && resolved.channel != null) {
      closeQuietly(resolved.channel);
    }
    request.dst.position(initialDstPos);
    return new InterruptedIOException("interrupted while waiting for hedged read");
  }

  private static IOException rethrowError(@Nullable Throwable err) throws IOException {
    if (err instanceof IOException) {
      throw (IOException) err;
    }
    if (err instanceof RuntimeException) {
      throw (RuntimeException) err;
    }
    if (err instanceof Error) {
      throw (Error) err;
    }
    return new IOException(err);
  }

  static @Nullable BlobInfo tryGetBlobInfo(StorageReadChannel ch) {
    ApiFuture<BlobInfo> f = ch.getObject();
    if (f == null || !f.isDone()) {
      return null;
    }
    try {
      return f.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (ExecutionException | RuntimeException e) {
      return null;
    }
  }

  static boolean isGzipInfo(BlobInfo info) {
    String enc = info.getContentEncoding();
    return enc != null && enc.toLowerCase(Locale.ROOT).contains("gzip");
  }

  static void closeQuietly(@Nullable ReadChannel ch) {
    if (ch != null) {
      try {
        ch.close();
      } catch (RuntimeException ignore) {
        // Best-effort cleanup.
      }
    }
  }

  /**
   * Shared state for this single raced chunk read. All transitions touching {@code dst}, {@code
   * committed}, {@code resolved}, and observed open-race metadata are guarded by {@code mu} so
   * there are no spin loops or unsynchronized partial-commit splices.
   */
  private final class RaceState {
    private final Object mu = new Object();
    final CompletableFuture<RaceResult> future = new CompletableFuture<>();
    final AtomicInteger activeAttempts = new AtomicInteger(1);

    private final ByteBuffer dst;
    private final int initialDstPos;
    private final List<HedgingAttemptContext> contexts = new ArrayList<>(2);
    private boolean resolved;
    private boolean cancelled;
    private int committed;
    private @Nullable Long observedGeneration;
    private boolean observedGzip;
    private @Nullable Throwable lastError;

    RaceState(
        ByteBuffer dst, int initialDstPos, @Nullable Long knownGeneration, boolean knownGzip) {
      this.dst = dst;
      this.initialDstPos = initialDstPos;
      this.observedGeneration = knownGeneration;
      this.observedGzip = knownGzip;
    }

    boolean isCancelled() {
      synchronized (mu) {
        return cancelled;
      }
    }

    boolean registerAttempt(HedgingAttemptContext ctx) {
      synchronized (mu) {
        if (resolved || cancelled) {
          return false;
        }
        contexts.add(ctx);
        return true;
      }
    }

    void publishPrimaryMetadata(StorageReadChannel ch) {
      BlobInfo info = tryGetBlobInfo(ch);
      if (info == null) {
        return;
      }
      synchronized (mu) {
        if (observedGeneration == null && info.getGeneration() != null) {
          observedGeneration = info.getGeneration();
        }
        if (isGzipInfo(info)) {
          observedGzip = true;
        }
      }
    }

    boolean commitPrimaryPiece(byte[] piece, int len) {
      synchronized (mu) {
        if (resolved || cancelled) {
          return false;
        }
        dst.put(piece, 0, len);
        committed += len;
        return true;
      }
    }

    boolean winPrimary(StorageReadChannel channel, int bytesRead, HedgingAttemptContext winnerCtx) {
      List<HedgingAttemptContext> losers;
      synchronized (mu) {
        if (resolved || cancelled) {
          return false;
        }
        resolved = true;
        losers = snapshotLosers(winnerCtx);
      }
      stats.recordPrimaryWon();
      abortContexts(losers);
      future.complete(RaceResult.success(channel, bytesRead, false));
      return true;
    }

    @Nullable HedgeDispatchPlan planHedgeDispatch(ByteRangeSpec spec, int chunkTarget) {
      synchronized (mu) {
        if (resolved || cancelled) {
          return null;
        }
        if (committed > 0) {
          if (observedGzip || observedGeneration == null || spec.beginOffset() < 0) {
            return null;
          }
          if (committed >= chunkTarget) {
            return null;
          }
          return new HedgeDispatchPlan(committed, observedGeneration, chunkTarget - committed);
        }
        return new HedgeDispatchPlan(0, observedGeneration, chunkTarget);
      }
    }

    boolean winHedge(
        StorageReadChannel channel,
        ByteBuffer dst,
        ByteBuffer slab,
        int hedgeStart,
        int hedgeTotalBytes,
        boolean eof,
        HedgingAttemptContext winnerCtx) {
      List<HedgingAttemptContext> losers;
      int totalBytes;
      BlobInfo hedgeInfo = tryGetBlobInfo(channel);
      synchronized (mu) {
        if (resolved || cancelled) {
          return false;
        }
        int already = committed;
        if (already > 0) {
          if (observedGzip
              || observedGeneration == null
              || hedgeInfo == null
              || !observedGeneration.equals(hedgeInfo.getGeneration())
              || isGzipInfo(hedgeInfo)) {
            return false;
          }
        }
        if (already < hedgeStart) {
          return false;
        }
        int skip = already - hedgeStart;
        if (hedgeTotalBytes < skip) {
          // Hedge channel position lags behind bytes already committed into dst; adopting it would
          // duplicate bytes on subsequent reads.
          return false;
        }
        int copyLen = hedgeTotalBytes - skip;
        if (copyLen == 0 && !eof) {
          return false;
        }
        if (copyLen > 0) {
          ByteBuffer slice = slab.duplicate();
          slice.position(skip);
          slice.limit(skip + copyLen);
          dst.put(slice);
          committed = already + copyLen;
        }
        totalBytes = (committed == 0 && eof) ? -1 : committed;
        resolved = true;
        losers = snapshotLosers(winnerCtx);
      }
      stats.recordHedgeWon();
      abortContexts(losers);
      future.complete(RaceResult.success(channel, totalBytes, true));
      return true;
    }

    void recordFailure(Throwable t) {
      stats.recordAttemptFailed();
      synchronized (mu) {
        lastError = t;
      }
    }

    void exitAttempt(boolean isHedge) {
      if (isHedge) {
        resources.releaseHedgeSlot();
      }
      if (activeAttempts.decrementAndGet() == 0) {
        Throwable err;
        boolean shouldFail;
        synchronized (mu) {
          shouldFail = !resolved && !cancelled;
          if (shouldFail && committed > 0) {
            dst.position(initialDstPos);
          }
          err = lastError;
        }
        if (shouldFail) {
          future.complete(
              RaceResult.failure(
                  err != null ? err : new IOException("all hedged read attempts failed")));
        }
      }
    }

    void cancelOnCallerInterrupt() {
      cancelInternal(new InterruptedIOException("interrupted while waiting for hedged read"));
    }

    void cancelOnClose() {
      cancelInternal(new ClosedChannelException());
    }

    private void cancelInternal(IOException cause) {
      List<HedgingAttemptContext> all;
      synchronized (mu) {
        if (resolved || cancelled) {
          return;
        }
        cancelled = true;
        if (committed > 0) {
          dst.position(initialDstPos);
        }
        all = new ArrayList<>(contexts);
      }
      abortContexts(all);
      future.complete(RaceResult.failure(cause));
    }

    private List<HedgingAttemptContext> snapshotLosers(HedgingAttemptContext winner) {
      List<HedgingAttemptContext> losers = new ArrayList<>(contexts.size());
      for (HedgingAttemptContext ctx : contexts) {
        if (ctx != winner) {
          losers.add(ctx);
        }
      }
      return losers;
    }

    private void abortContexts(List<HedgingAttemptContext> toAbort) {
      for (HedgingAttemptContext ctx : toAbort) {
        abortContext(ctx);
      }
    }

    private void abortContext(HedgingAttemptContext ctx) {
      if (ctx.markAborted(
          sock -> resources.submitReaper(() -> HedgingAttemptContext.closeQuietly(sock)))) {
        stats.recordAttemptAborted();
      }
    }
  }
}
