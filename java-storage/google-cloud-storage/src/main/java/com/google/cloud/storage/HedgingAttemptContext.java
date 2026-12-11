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

import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Per-attempt cancellation context bound to a hedging worker thread via {@link ThreadLocal} for the
 * duration of a single raced read attempt.
 *
 * <p>When no hedging client has ever opened a scope, {@link #anyInstanceActive} remains {@code
 * false} so unhedged reads incur at most a single volatile read.
 */
final class HedgingAttemptContext {

  private static volatile boolean anyInstanceActive = false;
  private static final ThreadLocal<@Nullable HedgingAttemptContext> CURRENT = new ThreadLocal<>();

  private final Object lock = new Object();
  private boolean aborted;
  private boolean finished;

  interface Scope extends AutoCloseable {
    @Override
    void close();
  }

  static Scope openScope(HedgingAttemptContext ctx) {
    anyInstanceActive = true;
    HedgingAttemptContext prev = CURRENT.get();
    CURRENT.set(ctx);
    return () -> {
      ctx.finish();
      if (prev == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(prev);
      }
    };
  }

  static @Nullable HedgingAttemptContext current() {
    if (!anyInstanceActive) {
      return null;
    }
    return CURRENT.get();
  }

  static boolean isCurrentAttemptAborted() {
    HedgingAttemptContext ctx = current();
    return ctx != null && ctx.isAborted();
  }

  boolean markAborted() {
    synchronized (lock) {
      if (finished || aborted) {
        return false;
      }
      aborted = true;
      return true;
    }
  }

  boolean isAborted() {
    synchronized (lock) {
      return aborted;
    }
  }

  void finish() {
    synchronized (lock) {
      finished = true;
    }
  }
}
