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

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Per-client telemetry sink for HTTP read hedging. Implementations must be thread-safe and
 * non-blocking.
 */
interface HedgingStats {

  HedgingStats NOOP = new HedgingStats() {};

  default void recordOpenRace() {}

  default void recordMidStreamRace() {}

  default void recordDirectRead() {}

  default void recordStalledRead() {}

  /** Records an underlying child read stream open, distinguishing primary vs. hedge requests. */
  default void recordHttpGet(boolean isHedge) {}

  default void recordHedgeDispatched() {}

  default void recordHedgeDeniedRate() {}

  default void recordHedgeDeniedConcurrency() {}

  default void recordHedgeDeniedMemory() {}

  default void recordBudgetExhausted() {}

  default void recordPrimaryWon() {}

  default void recordHedgeWon() {}

  default void recordAttemptLost() {}

  default void recordAttemptAborted() {}

  default void recordAttemptFailed() {}

  default void recordRaceFailed() {}

  default void addActiveHedgeMemoryBytes(long delta) {}

  /** Per-client in-memory counters for unit and integration testing (never static/global). */
  final class InMemory implements HedgingStats {
    final LongAdder openRaces = new LongAdder();
    final LongAdder midStreamRaces = new LongAdder();
    final LongAdder directReads = new LongAdder();
    final LongAdder stalledReads = new LongAdder();
    final LongAdder primaryHttpGets = new LongAdder();
    final LongAdder hedgeHttpGets = new LongAdder();
    final LongAdder hedgesDispatched = new LongAdder();
    final LongAdder hedgeDeniedRate = new LongAdder();
    final LongAdder hedgeDeniedConcurrency = new LongAdder();
    final LongAdder hedgeDeniedMemory = new LongAdder();
    final LongAdder budgetExhausted = new LongAdder();
    final LongAdder primaryWon = new LongAdder();
    final LongAdder hedgeWon = new LongAdder();
    final LongAdder attemptsLost = new LongAdder();
    final LongAdder attemptsAborted = new LongAdder();
    final LongAdder attemptsFailed = new LongAdder();
    final LongAdder racesFailed = new LongAdder();
    final AtomicLong activeHedgeMemoryBytes = new AtomicLong();

    @Override
    public void recordOpenRace() {
      openRaces.increment();
    }

    @Override
    public void recordMidStreamRace() {
      midStreamRaces.increment();
    }

    @Override
    public void recordDirectRead() {
      directReads.increment();
    }

    @Override
    public void recordStalledRead() {
      stalledReads.increment();
    }

    @Override
    public void recordHttpGet(boolean isHedge) {
      if (isHedge) {
        hedgeHttpGets.increment();
      } else {
        primaryHttpGets.increment();
      }
    }

    @Override
    public void recordHedgeDispatched() {
      hedgesDispatched.increment();
    }

    @Override
    public void recordHedgeDeniedRate() {
      hedgeDeniedRate.increment();
    }

    @Override
    public void recordHedgeDeniedConcurrency() {
      hedgeDeniedConcurrency.increment();
    }

    @Override
    public void recordHedgeDeniedMemory() {
      hedgeDeniedMemory.increment();
    }

    @Override
    public void recordBudgetExhausted() {
      budgetExhausted.increment();
    }

    @Override
    public void recordPrimaryWon() {
      primaryWon.increment();
    }

    @Override
    public void recordHedgeWon() {
      hedgeWon.increment();
    }

    @Override
    public void recordAttemptLost() {
      attemptsLost.increment();
    }

    @Override
    public void recordAttemptAborted() {
      attemptsAborted.increment();
    }

    @Override
    public void recordAttemptFailed() {
      attemptsFailed.increment();
    }

    @Override
    public void recordRaceFailed() {
      racesFailed.increment();
    }

    @Override
    public void addActiveHedgeMemoryBytes(long delta) {
      activeHedgeMemoryBytes.addAndGet(delta);
    }
  }
}
