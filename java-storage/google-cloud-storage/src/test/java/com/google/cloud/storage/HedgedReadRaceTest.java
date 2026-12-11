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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;

/** Unit tests for {@link HedgedReadRace} concurrency, splicing, and cancellation semantics. */
public final class HedgedReadRaceTest {

  private final List<HedgingResources> resourcesToClose = new ArrayList<>();

  @After
  public void tearDown() {
    for (HedgingResources r : resourcesToClose) {
      r.close();
    }
    resourcesToClose.clear();
  }

  private HedgingResources newResources(HttpReadHedgingConfig cfg, HedgingStats stats) {
    HedgingResources r = new HedgingResources(cfg, stats);
    resourcesToClose.add(r);
    return r;
  }

  @Test
  public void fastPrimaryWinsWithoutDispatchingHedge() throws Exception {
    byte[] data = FakeChildChannel.pattern(256 * 1024, 7);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofSeconds(5))
            .setMaxHedgesPerSecond(0.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    AtomicInteger opens = new AtomicInteger();

    ByteBuffer dst = ByteBuffer.allocate(data.length);
    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                dst,
                data.length,
                5000L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  opens.incrementAndGet();
                  return FakeChildChannel.normal(data, spec, 42L, null);
                }),
            res,
            stats,
            cfg);

    HedgedReadRace.Outcome out = race.execute();
    assertThat(out.bytesRead).isEqualTo(data.length);
    assertThat(out.hedgeWon).isFalse();
    assertThat(dst.array()).isEqualTo(data);
    assertThat(opens.get()).isEqualTo(1);
    assertThat(race.getHedgesDispatched()).isEqualTo(0);
    assertThat(stats.primaryWon.sum()).isEqualTo(1L);
    assertThat(stats.hedgesDispatched.sum()).isEqualTo(0L);
    HedgedReadRace.closeQuietly(out.winningChannel);
  }

  @Test
  public void slowPrimaryPreemptedByFastHedgeAndReturnsExactBytes() throws Exception {
    byte[] data = FakeChildChannel.pattern(128 * 1024, 13);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(30))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicBoolean primaryClosed = new AtomicBoolean();
    AtomicInteger opens = new AtomicInteger();

    ByteBuffer dst = ByteBuffer.allocate(data.length);
    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                dst,
                data.length,
                30L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  if (opens.incrementAndGet() == 1) {
                    return FakeChildChannel.blocking(
                        data, spec, 100L, null, releasePrimary, primaryClosed);
                  }
                  return FakeChildChannel.normal(data, spec, 100L, null);
                }),
            res,
            stats,
            cfg);

    try {
      HedgedReadRace.Outcome out = race.execute();
      assertThat(out.bytesRead).isEqualTo(data.length);
      assertThat(out.hedgeWon).isTrue();
      assertThat(dst.array()).isEqualTo(data);
      assertThat(opens.get()).isEqualTo(2);
      assertThat(race.getHedgesDispatched()).isEqualTo(1);
      assertThat(stats.primaryHttpGets.sum()).isEqualTo(1L);
      assertThat(stats.hedgeHttpGets.sum()).isEqualTo(1L);
      assertThat(stats.hedgeWon.sum()).isEqualTo(1L);
      assertThat(res.activeHedgeMemoryBytes()).isEqualTo(0L);
      HedgedReadRace.closeQuietly(out.winningChannel);
    } finally {
      releasePrimary.countDown();
    }
  }

  @Test
  public void gzipOpenRaceDoesNotSpliceBytesAfterPartialPrimaryProgress() throws Exception {
    byte[] data = FakeChildChannel.pattern(256 * 1024, 21);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(60))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch primaryFirstPieceDone = new CountDownLatch(1);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    ByteBuffer dst = ByteBuffer.allocate(data.length);
    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                dst,
                data.length,
                60L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  opens.incrementAndGet();
                  return FakeChildChannel.stallAfterFirstPiece(
                      data, spec, 77L, "gzip", 64 * 1024, primaryFirstPieceDone, releasePrimary);
                }),
            res,
            stats,
            cfg);

    Thread releaser =
        new Thread(() -> {
          try {
            primaryFirstPieceDone.await(5, TimeUnit.SECONDS);
            Thread.sleep(150);
          } catch (InterruptedException ignore) {
            Thread.currentThread().interrupt();
          } finally {
            releasePrimary.countDown();
          }
        });
    releaser.start();

    HedgedReadRace.Outcome out = race.execute();
    releaser.join(2000);
    assertThat(out.bytesRead).isEqualTo(data.length);
    assertThat(dst.array()).isEqualTo(data);
    assertThat(opens.get()).isEqualTo(1);
    assertThat(stats.hedgesDispatched.sum()).isEqualTo(0L);
    HedgedReadRace.closeQuietly(out.winningChannel);
  }

  @Test
  public void unpinnedGenerationOpenRaceDoesNotSpliceMixedGenerations() throws Exception {
    byte[] gen1 = FakeChildChannel.pattern(128 * 1024, 1);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(100))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch afterFirstPiece = new CountDownLatch(1);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    ByteBuffer dst = ByteBuffer.allocate(gen1.length);
    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                dst,
                gen1.length,
                100L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  opens.incrementAndGet();
                  return FakeChildChannel.stallAfterFirstPiece(
                      gen1, spec, null, null, 64 * 1024, afterFirstPiece, releasePrimary);
                }),
            res,
            stats,
            cfg);

    Thread releaser =
        new Thread(() -> {
          try {
            afterFirstPiece.await(5, TimeUnit.SECONDS);
            Thread.sleep(150);
          } catch (InterruptedException ignore) {
            Thread.currentThread().interrupt();
          } finally {
            releasePrimary.countDown();
          }
        });
    releaser.start();

    HedgedReadRace.Outcome out = race.execute();
    releaser.join(2000);
    assertThat(out.bytesRead).isEqualTo(gen1.length);
    assertThat(dst.array()).isEqualTo(gen1);
    assertThat(opens.get()).isEqualTo(1);
    assertThat(stats.hedgesDispatched.sum()).isEqualTo(0L);
    HedgedReadRace.closeQuietly(out.winningChannel);
  }

  @Test
  public void mismatchedGenerationHedgeRejectedWhenPrimaryAlreadyCommitted() throws Exception {
    byte[] gen1 = FakeChildChannel.pattern(128 * 1024, 10);
    byte[] gen2 = FakeChildChannel.pattern(128 * 1024, 99);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(30))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch afterFirstPiece = new CountDownLatch(1);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    ByteBuffer dst = ByteBuffer.allocate(gen1.length);
    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                dst,
                gen1.length,
                30L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  int n = opens.incrementAndGet();
                  if (n == 1) {
                    return FakeChildChannel.stallAfterFirstPiece(
                        gen1, spec, 1001L, null, 64 * 1024, afterFirstPiece, releasePrimary);
                  }
                  return FakeChildChannel.normal(gen2, spec, 2002L, null);
                }),
            res,
            stats,
            cfg);

    Thread releaser =
        new Thread(() -> {
          try {
            afterFirstPiece.await(5, TimeUnit.SECONDS);
            Thread.sleep(150);
          } catch (InterruptedException ignore) {
            Thread.currentThread().interrupt();
          } finally {
            releasePrimary.countDown();
          }
        });
    releaser.start();

    HedgedReadRace.Outcome out = race.execute();
    releaser.join(2000);
    assertThat(out.bytesRead).isEqualTo(gen1.length);
    assertThat(dst.array()).isEqualTo(gen1);
    assertThat(stats.primaryWon.sum()).isEqualTo(1L);
    assertThat(stats.hedgeWon.sum()).isEqualTo(0L);
    HedgedReadRace.closeQuietly(out.winningChannel);
  }

  @Test
  public void storageExceptionPassesThroughUnwrapped() {
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(5)).build();
    HedgingResources res = newResources(cfg, stats);
    StorageException notFound = new StorageException(404, "not found");

    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                ByteBuffer.allocate(1024),
                1024,
                5000L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> FakeChildChannel.failing(notFound)),
            res,
            stats,
            cfg);

    StorageException thrown = assertThrows(StorageException.class, race::execute);
    assertThat(thrown).isSameInstanceAs(notFound);
    assertThat(stats.racesFailed.sum()).isEqualTo(1L);
  }

  @Test
  public void callerInterruptCancelsRaceAndThrowsInterruptedIOException() throws Exception {
    byte[] data = FakeChildChannel.pattern(32 * 1024, 5);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(10)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    AtomicBoolean closed = new AtomicBoolean();

    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                ByteBuffer.allocate(8192),
                8192,
                10_000L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                null,
                false,
                null,
                4,
                (spec, gen, chunkSize) -> {
                  started.countDown();
                  return FakeChildChannel.blocking(data, spec, 1L, null, releasePrimary, closed);
                }),
            res,
            HedgingStats.NOOP,
            cfg);

    AtomicReference<Throwable> err = new AtomicReference<>();
    AtomicBoolean interruptFlagSet = new AtomicBoolean();
    Thread reader =
        new Thread(() -> {
          try {
            race.execute();
          } catch (Throwable t) {
            err.set(t);
            interruptFlagSet.set(Thread.currentThread().isInterrupted());
          }
        });
    reader.start();
    assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
    reader.interrupt();
    reader.join(3000);
    releasePrimary.countDown();

    assertThat(err.get()).isInstanceOf(InterruptedIOException.class);
    assertThat(interruptFlagSet.get()).isTrue();
  }

  @Test
  public void cancelBeforeExecuteFailsFastWithoutOpeningChildren() {
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(5)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    AtomicInteger opens = new AtomicInteger();
    AtomicBoolean existingClosed = new AtomicBoolean();
    FakeChildChannel existing =
        FakeChildChannel.blocking(
            new byte[16],
            ByteRangeSpec.nullRange(),
            1L,
            null,
            new CountDownLatch(0),
            existingClosed);

    HedgedReadRace race =
        new HedgedReadRace(
            new HedgedReadRace.Request(
                ByteBuffer.allocate(16),
                16,
                5000L,
                ByteSizeConstants._2MiB,
                ByteRangeSpec.nullRange(),
                1L,
                false,
                existing,
                4,
                (spec, gen, chunkSize) -> {
                  opens.incrementAndGet();
                  return FakeChildChannel.normal(new byte[16], spec, 1L, null);
                }),
            res,
            HedgingStats.NOOP,
            cfg);

    race.cancelOnClose();
    assertThrows(ClosedChannelException.class, race::execute);
    assertThat(opens.get()).isEqualTo(0);
    assertThat(existingClosed.get()).isTrue();
    assertThat(race.getHedgesDispatched()).isEqualTo(0);
    // Single-use contract: second execute() throws IllegalStateException.
    assertThrows(IllegalStateException.class, race::execute);
  }
}
