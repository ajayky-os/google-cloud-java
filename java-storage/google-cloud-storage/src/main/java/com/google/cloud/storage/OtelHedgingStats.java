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

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.MeterProvider;

/**
 * Per-client OpenTelemetry implementation of {@link HedgingStats}.
 *
 * <p>Resolves the {@link Meter} from {@link StorageOptions#getStorageClientMetrics()} when client
 * metrics are enabled, or from an explicitly configured {@link MeterProvider} / {@link
 * OpenTelemetry} instance on {@link HttpStorageOptions}. Returns {@link HedgingStats#NOOP} when no
 * active {@link MeterProvider} is configured or metrics are explicitly disabled.
 */
final class OtelHedgingStats implements HedgingStats {

  static final String METRIC_HTTP_REQUESTS = "gcp.storage.client.hedging.http_requests";
  static final String METRIC_RACES = "gcp.storage.client.hedging.races";
  static final String METRIC_READS = "gcp.storage.client.hedging.reads";
  static final String METRIC_HEDGES = "gcp.storage.client.hedging.hedges";
  static final String METRIC_ATTEMPTS = "gcp.storage.client.hedging.attempts";
  static final String METRIC_ACTIVE_MEMORY = "gcp.storage.client.hedging.active_memory";

  static final AttributeKey<String> KEY_ROLE = AttributeKey.stringKey("role");
  static final AttributeKey<String> KEY_TYPE = AttributeKey.stringKey("type");
  static final AttributeKey<String> KEY_OUTCOME = AttributeKey.stringKey("outcome");

  private final LongCounter httpRequests;
  private final LongCounter races;
  private final LongCounter reads;
  private final LongCounter hedges;
  private final LongCounter attempts;
  private final LongUpDownCounter activeMemory;

  private final Attributes baseAttributes;
  private final Attributes rolePrimary;
  private final Attributes roleHedge;
  private final Attributes raceOpen;
  private final Attributes raceMidStream;
  private final Attributes raceFailed;
  private final Attributes readDirect;
  private final Attributes readStalled;
  private final Attributes hedgeDispatched;
  private final Attributes hedgeDeniedRate;
  private final Attributes hedgeDeniedConcurrency;
  private final Attributes hedgeDeniedMemory;
  private final Attributes hedgeBudgetExhausted;
  private final Attributes attemptPrimaryWon;
  private final Attributes attemptHedgeWon;
  private final Attributes attemptLost;
  private final Attributes attemptAborted;
  private final Attributes attemptFailed;

  OtelHedgingStats(Meter meter) {
    this.httpRequests =
        meter
            .counterBuilder(METRIC_HTTP_REQUESTS)
            .setDescription(
                "Number of underlying HTTP GET read streams opened for hedged reads, labeled by"
                    + " attempt role.")
            .setUnit("{request}")
            .build();
    this.races =
        meter
            .counterBuilder(METRIC_RACES)
            .setDescription("Number of hedged read races started, labeled by race type.")
            .setUnit("{race}")
            .build();
    this.reads =
        meter
            .counterBuilder(METRIC_READS)
            .setDescription("Number of hedged read observations (direct reads vs. stalled reads).")
            .setUnit("{read}")
            .build();
    this.hedges =
        meter
            .counterBuilder(METRIC_HEDGES)
            .setDescription("Number of hedge dispatch decisions and guardrail outcomes.")
            .setUnit("{hedge}")
            .build();
    this.attempts =
        meter
            .counterBuilder(METRIC_ATTEMPTS)
            .setDescription("Number of hedged read attempt outcomes.")
            .setUnit("{attempt}")
            .build();
    this.activeMemory =
        meter
            .upDownCounterBuilder(METRIC_ACTIVE_MEMORY)
            .setDescription(
                "Current bytes reserved by in-flight hedge staging buffers for this client.")
            .setUnit("By")
            .build();

    this.baseAttributes =
        Attributes.builder()
            .put(StorageClientMetrics.KEY_GCP_CLIENT_SERVICE, StorageClientMetrics.SERVICE_STORAGE)
            .put(StorageClientMetrics.KEY_GCP_CLIENT_VERSION, StorageOptions.version())
            .put(
                StorageClientMetrics.KEY_GCP_CLIENT_ARTIFACT, StorageClientMetrics.ARTIFACT_STORAGE)
            .build();
    this.rolePrimary = with(KEY_ROLE, "primary");
    this.roleHedge = with(KEY_ROLE, "hedge");
    this.raceOpen = with(KEY_TYPE, "open");
    this.raceMidStream = with(KEY_TYPE, "mid_stream");
    this.raceFailed = with(KEY_OUTCOME, "failed");
    this.readDirect = with(KEY_OUTCOME, "direct");
    this.readStalled = with(KEY_OUTCOME, "stalled");
    this.hedgeDispatched = with(KEY_OUTCOME, "dispatched");
    this.hedgeDeniedRate = with(KEY_OUTCOME, "denied_rate");
    this.hedgeDeniedConcurrency = with(KEY_OUTCOME, "denied_concurrency");
    this.hedgeDeniedMemory = with(KEY_OUTCOME, "denied_memory");
    this.hedgeBudgetExhausted = with(KEY_OUTCOME, "budget_exhausted");
    this.attemptPrimaryWon = with(KEY_OUTCOME, "primary_won");
    this.attemptHedgeWon = with(KEY_OUTCOME, "hedge_won");
    this.attemptLost = with(KEY_OUTCOME, "lost");
    this.attemptAborted = with(KEY_OUTCOME, "aborted");
    this.attemptFailed = with(KEY_OUTCOME, "failed");
  }

  private Attributes with(AttributeKey<String> key, String value) {
    return baseAttributes.toBuilder().put(key, value).build();
  }

  static HedgingStats fromOptions(HttpStorageOptions options) {
    if (Boolean.FALSE.equals(options.getRawEnableOtelMetrics())) {
      return HedgingStats.NOOP;
    }
    StorageClientMetrics clientMetrics = options.getStorageClientMetrics();
    if (clientMetrics != null) {
      return new OtelHedgingStats(clientMetrics.getMeter());
    }
    MeterProvider mp = options.getMeterProvider();
    if (mp == null && options.isCustomOpenTelemetryConfigured()) {
      OpenTelemetry otel = options.getOpenTelemetry();
      if (otel != null && otel != OpenTelemetry.noop()) {
        mp = otel.getMeterProvider();
      }
    }
    if (mp == null || mp == MeterProvider.noop()) {
      return HedgingStats.NOOP;
    }
    Meter meter =
        mp.meterBuilder(StorageClientMetrics.METER_NAME)
            .setInstrumentationVersion(StorageOptions.version())
            .build();
    return new OtelHedgingStats(meter);
  }

  @Override
  public void recordOpenRace() {
    races.add(1, raceOpen);
  }

  @Override
  public void recordMidStreamRace() {
    races.add(1, raceMidStream);
  }

  @Override
  public void recordDirectRead() {
    reads.add(1, readDirect);
  }

  @Override
  public void recordStalledRead() {
    reads.add(1, readStalled);
  }

  @Override
  public void recordHttpGet(boolean isHedge) {
    httpRequests.add(1, isHedge ? roleHedge : rolePrimary);
  }

  @Override
  public void recordHedgeDispatched() {
    hedges.add(1, hedgeDispatched);
  }

  @Override
  public void recordHedgeDeniedRate() {
    hedges.add(1, hedgeDeniedRate);
  }

  @Override
  public void recordHedgeDeniedConcurrency() {
    hedges.add(1, hedgeDeniedConcurrency);
  }

  @Override
  public void recordHedgeDeniedMemory() {
    hedges.add(1, hedgeDeniedMemory);
  }

  @Override
  public void recordBudgetExhausted() {
    hedges.add(1, hedgeBudgetExhausted);
  }

  @Override
  public void recordPrimaryWon() {
    attempts.add(1, attemptPrimaryWon);
  }

  @Override
  public void recordHedgeWon() {
    attempts.add(1, attemptHedgeWon);
  }

  @Override
  public void recordAttemptLost() {
    attempts.add(1, attemptLost);
  }

  @Override
  public void recordAttemptAborted() {
    attempts.add(1, attemptAborted);
  }

  @Override
  public void recordAttemptFailed() {
    attempts.add(1, attemptFailed);
  }

  @Override
  public void recordRaceFailed() {
    races.add(1, raceFailed);
  }

  @Override
  public void addActiveHedgeMemoryBytes(long delta) {
    if (delta != 0L) {
      activeMemory.add(delta, baseAttributes);
    }
  }
}
