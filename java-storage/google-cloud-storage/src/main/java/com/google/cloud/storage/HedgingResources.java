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

import java.nio.ByteBuffer;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Per-client execution pools, concurrency semaphore, token-bucket rate limiter, and staging memory
 * budget shared across all hedged read channels created by a {@link StorageImpl}.
 *
 * <p>All thread pools use lazy daemon threads with idle timeout so clients that are not explicitly
 * closed release idle threads automatically.
 */
final class HedgingResources implements AutoCloseable {

  /** Runnable that can cleanly release reserved resources if dropped by executor shutdown. */
  interface CancelableTask extends Runnable {
    void cancelOnShutdown();
  }

  private static final AtomicLong INSTANCE_COUNTER = new AtomicLong();

  private final ExecutorService readPool;
  private final ExecutorService hedgePool;
  private final ExecutorService reaperPool;
  private final HedgingStats stats;
  private final LongSupplier nanoClock;
  private volatile boolean closed;

  private final int maxConcurrentHedges;
  private final AtomicInteger inFlightHedges = new AtomicInteger();

  private final int maxBufferBytes;
  private final long maxHedgeMemoryBytes;
  private final AtomicLong activeHedgeMemoryBytes = new AtomicLong();

  // Token bucket guarded by `this`. rateLimit <= 0 disables rate limiting.
  private final double rateLimit;
  private final double tokensCapacity;
  private double tokens;
  private long lastRefillNanos;

  HedgingResources(HttpReadHedgingConfig config, HedgingStats stats) {
    this(config, stats, System::nanoTime);
  }

  HedgingResources(HttpReadHedgingConfig config, HedgingStats stats, LongSupplier nanoClock) {
    requireNonNull(config, "config must be non null");
    this.stats = requireNonNull(stats, "stats must be non null");
    this.nanoClock = requireNonNull(nanoClock, "nanoClock must be non null");

    long id = INSTANCE_COUNTER.incrementAndGet();
    int hedgeThreads = config.getMaxConcurrentHedges();
    int reaperThreads = Math.max(4, Math.min(16, hedgeThreads));
    this.readPool = newCachedDaemonPool("gcs-hedged-read-" + id + "-");
    this.hedgePool = newLazyPool(hedgeThreads, "gcs-hedge-" + id + "-");
    this.reaperPool = newLazyPool(reaperThreads, "gcs-hedge-reaper-" + id + "-");

    this.maxConcurrentHedges = config.getMaxConcurrentHedges();
    this.maxBufferBytes = config.getMaxHedgeBufferBytes();
    this.maxHedgeMemoryBytes = config.getMaxHedgeMemoryBytes();

    this.rateLimit = config.getMaxHedgesPerSecond();
    this.tokensCapacity = Math.max(1.0, rateLimit);
    this.tokens = tokensCapacity;
    this.lastRefillNanos = nanoClock.getAsLong();
  }

  static ExecutorService newCachedDaemonPool(String prefix) {
    AtomicLong threadNum = new AtomicLong();
    ThreadFactory tf =
        r -> {
          Thread t = new Thread(r, prefix + threadNum.incrementAndGet());
          t.setDaemon(true);
          return t;
        };
    return new ThreadPoolExecutor(
        0, Integer.MAX_VALUE, 60L, TimeUnit.SECONDS, new SynchronousQueue<>(), tf);
  }

  static ExecutorService newLazyPool(int maxThreads, String prefix) {
    AtomicLong threadNum = new AtomicLong();
    ThreadFactory tf =
        r -> {
          Thread t = new Thread(r, prefix + threadNum.incrementAndGet());
          t.setDaemon(true);
          return t;
        };
    ThreadPoolExecutor ex =
        new ThreadPoolExecutor(
            maxThreads, maxThreads, 60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), tf);
    ex.allowCoreThreadTimeOut(true);
    return ex;
  }

  HedgingStats stats() {
    return stats;
  }

  /**
   * Schedules a primary attempt. Returns {@code false} if the pool is shut down, in which case the
   * caller should run the attempt inline.
   */
  boolean submitPrimary(Runnable task) {
    try {
      readPool.execute(task);
      return true;
    } catch (RejectedExecutionException e) {
      return false;
    }
  }

  /**
   * Schedules a hedge attempt. Callers must already hold a concurrency slot via {@link
   * #tryAcquireHedgePermit()}. Returns {@code false} if the pool is shut down (releasing the slot).
   */
  boolean submitHedge(Runnable task) {
    try {
      hedgePool.execute(task);
      return true;
    } catch (RejectedExecutionException e) {
      releaseHedgeSlot();
      return false;
    }
  }

  /**
   * Attempts to acquire both a concurrency slot and (if enabled) a rate-limit token. Records the
   * specific denial reason in {@link HedgingStats} on failure.
   */
  boolean tryAcquireHedgePermit() {
    if (!tryAcquireConcurrencySlot()) {
      stats.recordHedgeDeniedConcurrency();
      return false;
    }
    if (!tryConsumeRateToken()) {
      releaseHedgeSlot();
      stats.recordHedgeDeniedRate();
      return false;
    }
    return true;
  }

  private boolean tryAcquireConcurrencySlot() {
    while (true) {
      int cur = inFlightHedges.get();
      if (cur >= maxConcurrentHedges) {
        return false;
      }
      if (inFlightHedges.compareAndSet(cur, cur + 1)) {
        return true;
      }
    }
  }

  void releaseHedgeSlot() {
    inFlightHedges.decrementAndGet();
  }

  private synchronized boolean tryConsumeRateToken() {
    if (rateLimit <= 0.0) {
      return true;
    }
    long now = nanoClock.getAsLong();
    long elapsedNanos = now - lastRefillNanos;
    if (elapsedNanos > 0) {
      double added = (elapsedNanos / 1_000_000_000.0) * rateLimit;
      tokens = Math.min(tokensCapacity, tokens + added);
      lastRefillNanos = now;
    }
    if (tokens < 1.0) {
      return false;
    }
    tokens -= 1.0;
    return true;
  }

  /**
   * Reserves staging memory up to {@code maxHedgeMemoryBytes} and allocates a heap {@link
   * ByteBuffer} of size {@code min(requestedBytes, maxBufferBytes)}. Returns {@code null} (and
   * records a memory denial) when the client's memory budget would be exceeded.
   */
  @Nullable ByteBuffer tryAllocateHedgeBuffer(int requestedBytes) {
    int size = Math.max(1, Math.min(requestedBytes, maxBufferBytes));
    if (!tryReserveMemory(size)) {
      stats.recordHedgeDeniedMemory();
      return null;
    }
    try {
      return ByteBuffer.allocate(size);
    } catch (Throwable t) {
      activeHedgeMemoryBytes.addAndGet(-size);
      stats.addActiveHedgeMemoryBytes(-size);
      throw t;
    }
  }

  void releaseHedgeBuffer(@Nullable ByteBuffer buf) {
    if (buf == null) {
      return;
    }
    int size = buf.capacity();
    activeHedgeMemoryBytes.addAndGet(-size);
    stats.addActiveHedgeMemoryBytes(-size);
  }

  private boolean tryReserveMemory(long bytes) {
    if (maxHedgeMemoryBytes <= 0L) {
      activeHedgeMemoryBytes.addAndGet(bytes);
      stats.addActiveHedgeMemoryBytes(bytes);
      return true;
    }
    while (true) {
      long cur = activeHedgeMemoryBytes.get();
      long next = cur + bytes;
      if (next > maxHedgeMemoryBytes) {
        return false;
      }
      if (activeHedgeMemoryBytes.compareAndSet(cur, next)) {
        stats.addActiveHedgeMemoryBytes(bytes);
        return true;
      }
    }
  }

  int inFlightHedges() {
    return inFlightHedges.get();
  }

  long activeHedgeMemoryBytes() {
    return activeHedgeMemoryBytes.get();
  }

  boolean isClosed() {
    return closed;
  }

  void submitReaper(Runnable task) {
    try {
      reaperPool.execute(task);
    } catch (RejectedExecutionException e) {
      task.run();
    }
  }

  @Override
  public void close() {
    closed = true;
    readPool.shutdownNow();
    for (Runnable dropped : hedgePool.shutdownNow()) {
      if (dropped instanceof CancelableTask) {
        ((CancelableTask) dropped).cancelOnShutdown();
      }
    }
    reaperPool.shutdownNow();
  }
}
