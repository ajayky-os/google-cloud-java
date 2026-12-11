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

import com.google.cloud.ReadChannel;
import com.google.cloud.RestorableState;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;

/** Unit tests for {@link HedgedReadChannel} stream lifecycle, stall re-racing, and boundaries. */
public final class HedgedReadChannelTest {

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
  public void additiveDelayFormulaScalesWithChunkSize() {
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(500)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> FakeChildChannel.normal(new byte[0], spec, 1L, null));

    assertThat(ch.effectiveDelayMillis(64 * 1024)).isEqualTo(503L);
    assertThat(ch.effectiveDelayMillis(2 * 1024 * 1024)).isEqualTo(602L);
    assertThat(ch.effectiveDelayMillis(8 * 1024 * 1024)).isEqualTo(909L);

    HttpReadHedgingConfig zeroCfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ZERO).build();
    HedgedReadChannel zeroCh =
        new HedgedReadChannel(
            res,
            zeroCfg,
            (spec, gen, chunkSize) -> FakeChildChannel.normal(new byte[0], spec, 1L, null));
    assertThat(zeroCh.effectiveDelayMillis(8 * 1024 * 1024)).isEqualTo(0L);
    ch.close();
    zeroCh.close();
  }

  @Test
  public void concurrentCloseCancelsStalledReadWithoutDeadlocking() throws Exception {
    byte[] data = FakeChildChannel.pattern(64 * 1024, 3);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(10)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    CountDownLatch primaryStarted = new CountDownLatch(1);
    AtomicBoolean closed = new AtomicBoolean();

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> {
              primaryStarted.countDown();
              return FakeChildChannel.blocking(data, spec, 1L, null, releasePrimary, closed);
            });

    AtomicReference<Throwable> readErr = new AtomicReference<>();
    CountDownLatch readFinished = new CountDownLatch(1);
    Thread reader =
        new Thread(() -> {
          try {
            ch.read(ByteBuffer.allocate(8192));
          } catch (Throwable t) {
            readErr.set(t);
          } finally {
            readFinished.countDown();
          }
        });
    reader.start();

    assertThat(primaryStarted.await(5, TimeUnit.SECONDS)).isTrue();
    long t0 = System.nanoTime();
    ch.close();
    long closeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
    assertThat(closeMs).isLessThan(1000L);
    assertThat(readFinished.await(3, TimeUnit.SECONDS)).isTrue();
    assertThat(readErr.get()).isInstanceOf(ClosedChannelException.class);
    assertThat(ch.isOpen()).isFalse();
    releasePrimary.countDown();
    reader.join(2000);
  }

  @Test
  public void midStreamStallTriggersReRaceOnNextRead() throws Exception {
    byte[] data = FakeChildChannel.pattern(256 * 1024, 33);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(40))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch blockThirdRead = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> {
              int n = opens.incrementAndGet();
              if (n == 1) {
                return FakeChildChannel.slowSecondThenBlockThird(
                    data, spec, 55L, 90L, blockThirdRead);
              }
              return FakeChildChannel.normal(data, spec, 55L, null);
            });

    try {
      ByteBuffer b1 = ByteBuffer.allocate(32 * 1024);
      assertThat(ch.read(b1)).isEqualTo(32 * 1024);
      assertThat(b1.array()).isEqualTo(Arrays.copyOfRange(data, 0, 32 * 1024));

      ByteBuffer b2 = ByteBuffer.allocate(32 * 1024);
      assertThat(ch.read(b2)).isEqualTo(32 * 1024);
      assertThat(b2.array()).isEqualTo(Arrays.copyOfRange(data, 32 * 1024, 64 * 1024));
      assertThat(stats.directReads.sum()).isEqualTo(1L);
      assertThat(stats.stalledReads.sum()).isEqualTo(1L);

      ByteBuffer b3 = ByteBuffer.allocate(64 * 1024);
      assertThat(ch.read(b3)).isEqualTo(64 * 1024);
      assertThat(b3.array()).isEqualTo(Arrays.copyOfRange(data, 64 * 1024, 128 * 1024));
      assertThat(stats.midStreamRaces.sum()).isEqualTo(1L);
      assertThat(stats.hedgeWon.sum()).isEqualTo(1L);
    } finally {
      blockThirdRead.countDown();
      ch.close();
    }
  }

  @Test
  public void seekResetsActiveChildAndReadsFromNewOffset() throws Exception {
    byte[] data = FakeChildChannel.pattern(64 * 1024, 17);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(5)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    HedgedReadChannel ch =
        new HedgedReadChannel(
            res, cfg, (spec, gen, chunkSize) -> FakeChildChannel.normal(data, spec, 11L, null));

    ByteBuffer first = ByteBuffer.allocate(1024);
    assertThat(ch.read(first)).isEqualTo(1024);
    assertThat(first.array()).isEqualTo(Arrays.copyOfRange(data, 0, 1024));

    ch.setByteRangeSpec(ByteRangeSpec.explicit(16 * 1024L, 20 * 1024L));
    byte[] slice = FakeChildChannel.readAll(ch, 2048);
    assertThat(slice).isEqualTo(Arrays.copyOfRange(data, 16 * 1024, 20 * 1024));
    ch.close();
  }

  @Test
  public void captureDelegatesPositionedChildWithoutIO() throws Exception {
    byte[] data = FakeChildChannel.pattern(16 * 1024, 3);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(5)).build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);
    AtomicReference<ByteRangeSpec> capturedSpec = new AtomicReference<>();
    AtomicReference<Long> capturedGen = new AtomicReference<>();

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> {
              capturedSpec.set(spec);
              capturedGen.set(gen);
              return FakeChildChannel.normal(data, spec, 88L, null);
            });

    ByteBuffer b = ByteBuffer.allocate(4096);
    assertThat(ch.read(b)).isEqualTo(4096);
    RestorableState<ReadChannel> state = ch.capture();
    assertThat(state).isNotNull();
    assertThat(capturedSpec.get().beginOffset()).isEqualTo(4096L);
    assertThat(capturedGen.get()).isEqualTo(88L);
    ch.close();
  }

  @Test
  public void suffixRangeLaggingHedgeDoesNotDuplicateBytes() throws Exception {
    byte[] data = FakeChildChannel.pattern(128 * 1024, 55);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(20))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch hedgeEntered = new CountDownLatch(1);
    CountDownLatch primaryCommitted = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> {
              int n = opens.incrementAndGet();
              if (n == 1) {
                return new FakeChildChannel(data, spec, 42L, null) {
                  @Override
                  public int read(ByteBuffer dst) throws IOException {
                    try {
                      hedgeEntered.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    int r = super.read(dst);
                    primaryCommitted.countDown();
                    return r;
                  }
                };
              }
              return new FakeChildChannel(data, spec, 42L, null) {
                private boolean first = true;

                @Override
                public int read(ByteBuffer dst) throws IOException {
                  if (first) {
                    first = false;
                    hedgeEntered.countDown();
                    try {
                      primaryCommitted.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    ByteBuffer limited = dst.slice();
                    limited.limit(Math.min(16 * 1024, limited.remaining()));
                    int r = super.read(limited);
                    if (r > 0) {
                      dst.position(dst.position() + r);
                    }
                    return r;
                  }
                  return super.read(dst);
                }
              };
            });

    ch.setByteRangeSpec(ByteRangeSpec.relativeLength(-128 * 1024L, 128 * 1024L));
    byte[] actual = FakeChildChannel.readAll(ch, 64 * 1024);
    assertThat(actual).isEqualTo(data);
    ch.close();
  }

  @Test
  public void closingResourcesUnblocksStalledRacePromptly() throws Exception {
    byte[] data = FakeChildChannel.pattern(32 * 1024, 19);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofSeconds(10))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = new HedgingResources(cfg, HedgingStats.NOOP);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) ->
                new FakeChildChannel(data, spec, 1L, null) {
                  @Override
                  public int read(ByteBuffer dst) throws IOException {
                    entered.countDown();
                    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (System.nanoTime() < end) {
                      try {
                        if (release.await(100, TimeUnit.MILLISECONDS)) {
                          break;
                        }
                      } catch (InterruptedException ignore) {
                        // Simulate uninterruptible native socket read.
                      }
                    }
                    throw new IOException("stalled");
                  }
                });

    Thread closer =
        new Thread(() -> {
          try {
            entered.await(5, TimeUnit.SECONDS);
            Thread.sleep(30);
            res.close();
          } catch (InterruptedException ignore) {
            Thread.currentThread().interrupt();
          }
        });
    closer.start();

    try {
      long t0 = System.nanoTime();
      assertThrows(ClosedChannelException.class, () -> ch.read(ByteBuffer.allocate(8192)));
      assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0)).isLessThan(3000L);
      assertThat(res.activeHedgeMemoryBytes()).isEqualTo(0L);
    } finally {
      release.countDown();
      closer.join(2000);
    }
  }

  @Test
  public void partialPrimaryCommitFailureRewindsDstAndFailsGetObjectFuture() throws Exception {
    byte[] data = FakeChildChannel.pattern(128 * 1024, 29);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofSeconds(10))
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, HedgingStats.NOOP);

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) ->
                new FakeChildChannel(data, spec, 77L, null) {
                  private int calls = 0;

                  @Override
                  public int read(ByteBuffer dst) throws IOException {
                    if (calls++ == 0) {
                      return super.read(dst);
                    }
                    throw new IOException("mid-chunk transport reset");
                  }
                });

    ByteBuffer dst = ByteBuffer.allocate(128 * 1024);
    dst.position(123);
    IOException thrown = assertThrows(IOException.class, () -> ch.read(dst));
    assertThat(thrown).hasMessageThat().contains("mid-chunk transport reset");
    assertThat(dst.position()).isEqualTo(123);
    assertThat(ch.getObject().isDone()).isTrue();
    ch.close();
  }

  @Test
  public void smallMaxHedgeMemoryCapsChunkSizeInsteadOfDisablingHedging() throws Exception {
    byte[] data = FakeChildChannel.pattern(2 * 1024 * 1024, 91);
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(20))
            .setMaxHedgeMemoryBytes(512 * 1024L)
            .setMaxHedgesPerSecond(50.0)
            .build();
    HedgingResources res = newResources(cfg, stats);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger opens = new AtomicInteger();

    HedgedReadChannel ch =
        new HedgedReadChannel(
            res,
            cfg,
            (spec, gen, chunkSize) -> {
              int n = opens.incrementAndGet();
              if (n == 1) {
                return new FakeChildChannel(data, spec, 5L, null) {
                  @Override
                  public int read(ByteBuffer dst) throws IOException {
                    try {
                      releasePrimary.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    return super.read(dst);
                  }
                };
              }
              return FakeChildChannel.normal(data, spec, 5L, null);
            });

    try {
      ByteBuffer big = ByteBuffer.allocate(2 * 1024 * 1024);
      int r = ch.read(big);
      assertThat(r).isEqualTo(512 * 1024);
      assertThat(stats.hedgeWon.sum()).isEqualTo(1L);
      assertThat(stats.hedgeDeniedMemory.sum()).isEqualTo(0L);
    } finally {
      releasePrimary.countDown();
      ch.close();
    }
  }
}
