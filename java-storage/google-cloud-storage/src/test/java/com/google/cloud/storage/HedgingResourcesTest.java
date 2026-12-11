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

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Test;

public final class HedgingResourcesTest {

  @Test
  public void concurrencyCapEnforcedAndReleased() {
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setMaxConcurrentHedges(2)
            .setMaxHedgesPerSecond(0.0)
            .build();
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    try (HedgingResources res = new HedgingResources(cfg, stats)) {
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      assertThat(res.tryAcquireHedgePermit()).isFalse();
      assertThat(stats.hedgeDeniedConcurrency.sum()).isEqualTo(1);
      assertThat(res.inFlightHedges()).isEqualTo(2);

      res.releaseHedgeSlot();
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      res.releaseHedgeSlot();
      res.releaseHedgeSlot();
      assertThat(res.inFlightHedges()).isEqualTo(0);
    }
  }

  @Test
  public void tokenBucketRefillsWithFakeClock() {
    AtomicLong clockNanos = new AtomicLong(1_000_000_000L);
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setMaxConcurrentHedges(10)
            .setMaxHedgesPerSecond(2.0)
            .build();
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    try (HedgingResources res = new HedgingResources(cfg, stats, clockNanos::get)) {
      // Initial burst equals 1 second of capacity (2 tokens).
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      res.releaseHedgeSlot();
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      res.releaseHedgeSlot();
      assertThat(res.tryAcquireHedgePermit()).isFalse();
      assertThat(stats.hedgeDeniedRate.sum()).isEqualTo(1);
      // Concurrency slot must not leak on rate denial.
      assertThat(res.inFlightHedges()).isEqualTo(0);

      // Advance 250ms -> 0.5 tokens (still denied).
      clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      assertThat(res.tryAcquireHedgePermit()).isFalse();
      assertThat(stats.hedgeDeniedRate.sum()).isEqualTo(2);

      // Advance another 250ms -> 1.0 token (allowed).
      clockNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      assertThat(res.tryAcquireHedgePermit()).isTrue();
      res.releaseHedgeSlot();
    }
  }

  @Test
  public void memoryBudgetEnforcedAndTracked() {
    HttpReadHedgingConfig cfg =
        HttpReadHedgingConfig.newBuilder()
            .setMaxHedgeMemoryBytes(1024)
            .setMaxHedgeBufferBytes(512)
            .build();
    HedgingStats.InMemory stats = new HedgingStats.InMemory();
    try (HedgingResources res = new HedgingResources(cfg, stats)) {
      ByteBuffer b1 = res.tryAllocateHedgeBuffer(512);
      ByteBuffer b2 = res.tryAllocateHedgeBuffer(512);
      ByteBuffer b3 = res.tryAllocateHedgeBuffer(512);
      assertThat(b1).isNotNull();
      assertThat(b2).isNotNull();
      assertThat(b3).isNull();
      assertThat(stats.hedgeDeniedMemory.sum()).isEqualTo(1);
      assertThat(res.activeHedgeMemoryBytes()).isEqualTo(1024);
      assertThat(stats.activeHedgeMemoryBytes.get()).isEqualTo(1024);

      res.releaseHedgeBuffer(b1);
      assertThat(res.activeHedgeMemoryBytes()).isEqualTo(512);
      ByteBuffer b4 = res.tryAllocateHedgeBuffer(512);
      assertThat(b4).isNotNull();
      res.releaseHedgeBuffer(b2);
      res.releaseHedgeBuffer(b4);
      assertThat(res.activeHedgeMemoryBytes()).isEqualTo(0);
      assertThat(stats.activeHedgeMemoryBytes.get()).isEqualTo(0);
    }
  }

  @Test
  public void closeIsIdempotentAndRejectsSubsequentSubmissions() {
    HttpReadHedgingConfig cfg = HttpReadHedgingConfig.newBuilder().build();
    HedgingResources res = new HedgingResources(cfg, HedgingStats.NOOP);
    res.close();
    res.close();

    assertThat(res.submitPrimary(() -> {})).isFalse();
    assertThat(res.tryAcquireHedgePermit()).isTrue();
    assertThat(res.submitHedge(() -> {})).isFalse();
    // submitHedge must release the concurrency slot on rejection.
    assertThat(res.inFlightHedges()).isEqualTo(0);
  }
}
