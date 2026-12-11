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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

import com.google.api.core.BetaApi;
import com.google.common.base.MoreObjects;
import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for speculative HTTP read request hedging on {@link Storage#reader} channels.
 *
 * <p>When enabled, a read that does not make progress within the configured delay threshold
 * dispatches a backup HTTP range request and races it against the primary attempt. The effective
 * delay scales additively with chunk size ({@code hedgeDelay + chunkBytes / (20 MiB/s)}) so large
 * healthy transfers do not trigger premature backup reads while small reads remain responsive.
 *
 * <p>Disabled by default; obtain an enabled configuration via {@link #newBuilder()}.
 *
 * @since 2.81.0 This new api is in preview and is subject to breaking changes.
 */
@BetaApi
public final class HttpReadHedgingConfig implements Serializable {
  private static final long serialVersionUID = 4203110839441329481L;

  static final Duration DEFAULT_HEDGE_DELAY = Duration.ofMillis(500);
  static final int DEFAULT_MAX_CONCURRENT_HEDGES = 16;
  static final double DEFAULT_MAX_HEDGES_PER_SECOND = 20.0;
  static final long DEFAULT_MAX_HEDGE_MEMORY_BYTES = 128L * 1024 * 1024;

  // Internal safety fuses (not exposed on the public BetaApi surface).
  static final int DEFAULT_MAX_HEDGES_PER_RACE = 1;
  static final int DEFAULT_MAX_TOTAL_HEDGES_PER_STREAM = 32;
  static final int DEFAULT_MAX_HEDGE_BUFFER_BYTES = 8 * 1024 * 1024;

  private static final HttpReadHedgingConfig DISABLED = new Builder(false).build();

  private final boolean enabled;
  private final Duration hedgeDelay;
  private final int maxConcurrentHedges;
  private final double maxHedgesPerSecond;
  private final long maxHedgeMemoryBytes;

  // Package-private internal knobs for testing and safety caps.
  private final int maxHedgesPerRace;
  private final int maxTotalHedgesPerStream;
  private final int maxHedgeBufferBytes;
  private final boolean raceEveryRead;

  private HttpReadHedgingConfig(Builder b) {
    this.enabled = b.enabled;
    this.hedgeDelay = b.hedgeDelay;
    this.maxConcurrentHedges = b.maxConcurrentHedges;
    this.maxHedgesPerSecond = b.maxHedgesPerSecond;
    this.maxHedgeMemoryBytes = b.maxHedgeMemoryBytes;
    this.maxHedgesPerRace = b.maxHedgesPerRace;
    this.maxTotalHedgesPerStream = b.maxTotalHedgesPerStream;
    this.maxHedgeBufferBytes = b.maxHedgeBufferBytes;
    this.raceEveryRead = b.raceEveryRead;
  }

  /**
   * Returns a configuration with HTTP read hedging disabled (the default).
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public static HttpReadHedgingConfig disabled() {
    return DISABLED;
  }

  /**
   * Returns a new builder initialized with hedging enabled and conservative defaults.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public static Builder newBuilder() {
    return new Builder(true);
  }

  /**
   * Returns a builder pre-populated with this configuration's values, including {@link
   * #isEnabled()}. To enable hedging starting from {@link #disabled()}, call {@link
   * Builder#setEnabled(boolean) setEnabled(true)} on the returned builder or start from {@link
   * #newBuilder()}.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public Builder toBuilder() {
    return new Builder(this);
  }

  /**
   * Whether HTTP read hedging is enabled.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public boolean isEnabled() {
    return enabled;
  }

  /**
   * Base delay before dispatching a backup read request. Defaults to {@code 500 ms}. Effective
   * delay for a chunk of {@code N} bytes is {@code hedgeDelay + N / (20 MiB/s)}.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public Duration getHedgeDelay() {
    return hedgeDelay;
  }

  /**
   * Maximum number of hedge attempts allowed in flight simultaneously per client. Defaults to 16.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public int getMaxConcurrentHedges() {
    return maxConcurrentHedges;
  }

  /**
   * Maximum sustained rate of hedge dispatches per second per client ({@code 0.0} disables rate
   * limiting). Defaults to {@code 20.0}.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public double getMaxHedgesPerSecond() {
    return maxHedgesPerSecond;
  }

  /**
   * Maximum aggregate staging memory in bytes across all in-flight hedge attempts per client
   * ({@code 0} disables the memory limit). Defaults to {@code 128 MiB}.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  public long getMaxHedgeMemoryBytes() {
    return maxHedgeMemoryBytes;
  }

  int getMaxHedgesPerRace() {
    return maxHedgesPerRace;
  }

  int getMaxTotalHedgesPerStream() {
    return maxTotalHedgesPerStream;
  }

  int getMaxHedgeBufferBytes() {
    return maxHedgeBufferBytes;
  }

  boolean isRaceEveryRead() {
    return raceEveryRead;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof HttpReadHedgingConfig)) {
      return false;
    }
    HttpReadHedgingConfig that = (HttpReadHedgingConfig) o;
    return enabled == that.enabled
        && maxConcurrentHedges == that.maxConcurrentHedges
        && Double.compare(maxHedgesPerSecond, that.maxHedgesPerSecond) == 0
        && maxHedgeMemoryBytes == that.maxHedgeMemoryBytes
        && maxHedgesPerRace == that.maxHedgesPerRace
        && maxTotalHedgesPerStream == that.maxTotalHedgesPerStream
        && maxHedgeBufferBytes == that.maxHedgeBufferBytes
        && raceEveryRead == that.raceEveryRead
        && Objects.equals(hedgeDelay, that.hedgeDelay);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        enabled,
        hedgeDelay,
        maxConcurrentHedges,
        maxHedgesPerSecond,
        maxHedgeMemoryBytes,
        maxHedgesPerRace,
        maxTotalHedgesPerStream,
        maxHedgeBufferBytes,
        raceEveryRead);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("enabled", enabled)
        .add("hedgeDelay", hedgeDelay)
        .add("maxConcurrentHedges", maxConcurrentHedges)
        .add("maxHedgesPerSecond", maxHedgesPerSecond)
        .add("maxHedgeMemoryBytes", maxHedgeMemoryBytes)
        .toString();
  }

  private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
    in.defaultReadObject();
    if (hedgeDelay == null || hedgeDelay.isNegative()) {
      throw new InvalidObjectException("hedgeDelay must be non-null and >= 0");
    }
    if (maxConcurrentHedges < 1) {
      throw new InvalidObjectException("maxConcurrentHedges must be >= 1");
    }
    if (!Double.isFinite(maxHedgesPerSecond) || maxHedgesPerSecond < 0.0) {
      throw new InvalidObjectException("maxHedgesPerSecond must be finite and >= 0");
    }
    if (maxHedgeMemoryBytes < 0L) {
      throw new InvalidObjectException("maxHedgeMemoryBytes must be >= 0");
    }
    if (maxHedgesPerRace < 1 || maxTotalHedgesPerStream < 1 || maxHedgeBufferBytes < 1) {
      throw new InvalidObjectException("internal hedging limits must be >= 1");
    }
  }

  /**
   * Builder for {@link HttpReadHedgingConfig}.
   *
   * @since 2.81.0 This new api is in preview and is subject to breaking changes.
   */
  @BetaApi
  public static final class Builder {
    private boolean enabled;
    private Duration hedgeDelay = DEFAULT_HEDGE_DELAY;
    private int maxConcurrentHedges = DEFAULT_MAX_CONCURRENT_HEDGES;
    private double maxHedgesPerSecond = DEFAULT_MAX_HEDGES_PER_SECOND;
    private long maxHedgeMemoryBytes = DEFAULT_MAX_HEDGE_MEMORY_BYTES;

    private int maxHedgesPerRace = DEFAULT_MAX_HEDGES_PER_RACE;
    private int maxTotalHedgesPerStream = DEFAULT_MAX_TOTAL_HEDGES_PER_STREAM;
    private int maxHedgeBufferBytes = DEFAULT_MAX_HEDGE_BUFFER_BYTES;
    private boolean raceEveryRead = false;

    private Builder(boolean enabled) {
      this.enabled = enabled;
    }

    private Builder(HttpReadHedgingConfig src) {
      this.enabled = src.enabled;
      this.hedgeDelay = src.hedgeDelay;
      this.maxConcurrentHedges = src.maxConcurrentHedges;
      this.maxHedgesPerSecond = src.maxHedgesPerSecond;
      this.maxHedgeMemoryBytes = src.maxHedgeMemoryBytes;
      this.maxHedgesPerRace = src.maxHedgesPerRace;
      this.maxTotalHedgesPerStream = src.maxTotalHedgesPerStream;
      this.maxHedgeBufferBytes = src.maxHedgeBufferBytes;
      this.raceEveryRead = src.raceEveryRead;
    }

    /**
     * Enables or disables HTTP read hedging.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public Builder setEnabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * Sets the base delay before dispatching a backup read request. Must be non-negative.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public Builder setHedgeDelay(Duration hedgeDelay) {
      requireNonNull(hedgeDelay, "hedgeDelay must be non null");
      checkArgument(!hedgeDelay.isNegative(), "hedgeDelay must be >= 0, got %s", hedgeDelay);
      this.hedgeDelay = hedgeDelay;
      return this;
    }

    /**
     * Sets the maximum number of simultaneous in-flight hedges per client. Must be >= 1.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public Builder setMaxConcurrentHedges(int maxConcurrentHedges) {
      checkArgument(
          maxConcurrentHedges >= 1,
          "maxConcurrentHedges must be >= 1, got %s",
          maxConcurrentHedges);
      this.maxConcurrentHedges = maxConcurrentHedges;
      return this;
    }

    /**
     * Sets the sustained rate limit of hedge dispatches per second per client ({@code 0.0} disables
     * rate limiting). Must be finite and >= 0.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public Builder setMaxHedgesPerSecond(double maxHedgesPerSecond) {
      checkArgument(
          Double.isFinite(maxHedgesPerSecond) && maxHedgesPerSecond >= 0.0,
          "maxHedgesPerSecond must be finite and >= 0, got %s",
          maxHedgesPerSecond);
      this.maxHedgesPerSecond = maxHedgesPerSecond;
      return this;
    }

    /**
     * Sets the maximum aggregate staging memory in bytes for in-flight hedges per client ({@code 0}
     * disables the limit). Must be >= 0.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public Builder setMaxHedgeMemoryBytes(long maxHedgeMemoryBytes) {
      checkArgument(
          maxHedgeMemoryBytes >= 0,
          "maxHedgeMemoryBytes must be >= 0, got %s",
          maxHedgeMemoryBytes);
      this.maxHedgeMemoryBytes = maxHedgeMemoryBytes;
      return this;
    }

    Builder setMaxHedgesPerRace(int maxHedgesPerRace) {
      checkArgument(maxHedgesPerRace >= 1, "maxHedgesPerRace must be >= 1");
      this.maxHedgesPerRace = maxHedgesPerRace;
      return this;
    }

    Builder setMaxTotalHedgesPerStream(int maxTotalHedgesPerStream) {
      checkArgument(maxTotalHedgesPerStream >= 0, "maxTotalHedgesPerStream must be >= 0");
      this.maxTotalHedgesPerStream = maxTotalHedgesPerStream;
      return this;
    }

    Builder setMaxHedgeBufferBytes(int maxHedgeBufferBytes) {
      checkArgument(maxHedgeBufferBytes >= 1, "maxHedgeBufferBytes must be >= 1");
      this.maxHedgeBufferBytes = maxHedgeBufferBytes;
      return this;
    }

    Builder setRaceEveryRead(boolean raceEveryRead) {
      this.raceEveryRead = raceEveryRead;
      return this;
    }

    /**
     * Builds the immutable {@link HttpReadHedgingConfig}.
     *
     * @since 2.81.0 This new api is in preview and is subject to breaking changes.
     */
    public HttpReadHedgingConfig build() {
      return new HttpReadHedgingConfig(this);
    }
  }
}
