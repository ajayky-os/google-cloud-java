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

import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import io.grpc.netty.shaded.io.netty.buffer.Unpooled;
import io.grpc.netty.shaded.io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.grpc.netty.shaded.io.netty.handler.codec.http.FullHttpResponse;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpHeaderNames;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpResponseStatus;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpVersion;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public final class OtelHedgingStatsTest {

  @Test
  public void recordsAllHedgingMetricsAndActiveMemoryGauge() {
    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (SdkMeterProvider provider =
        SdkMeterProvider.builder().registerMetricReader(reader).build()) {
      HttpStorageOptions opts =
          HttpStorageOptions.newBuilder()
              .setProjectId("test-project")
              .setCredentials(NoCredentials.getInstance())
              .setMeterProvider(provider)
              .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
              .build();
      HedgingStats stats = OtelHedgingStats.fromOptions(opts);
      assertThat(stats).isInstanceOf(OtelHedgingStats.class);

      stats.recordOpenRace();
      stats.recordMidStreamRace();
      stats.recordDirectRead();
      stats.recordStalledRead();
      stats.recordHttpGet(false);
      stats.recordHttpGet(false);
      stats.recordHttpGet(true);
      stats.recordHedgeDispatched();
      stats.recordHedgeDeniedRate();
      stats.recordHedgeDeniedConcurrency();
      stats.recordHedgeDeniedMemory();
      stats.recordBudgetExhausted();
      stats.recordPrimaryWon();
      stats.recordHedgeWon();
      stats.recordAttemptLost();
      stats.recordAttemptAborted();
      stats.recordAttemptFailed();
      stats.recordRaceFailed();
      stats.addActiveHedgeMemoryBytes(1024L);
      stats.addActiveHedgeMemoryBytes(-1024L);

      Collection<MetricData> metrics = reader.collectAllMetrics();
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "primary"))
          .isEqualTo(2L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "hedge"))
          .isEqualTo(1L);
      assertThat(sumLong(metrics, OtelHedgingStats.METRIC_RACES, OtelHedgingStats.KEY_TYPE, "open"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics, OtelHedgingStats.METRIC_RACES, OtelHedgingStats.KEY_TYPE, "mid_stream"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics, OtelHedgingStats.METRIC_READS, OtelHedgingStats.KEY_OUTCOME, "direct"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics, OtelHedgingStats.METRIC_READS, OtelHedgingStats.KEY_OUTCOME, "stalled"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "dispatched"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "denied_rate"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "denied_concurrency"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "denied_memory"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "budget_exhausted"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_ATTEMPTS,
                  OtelHedgingStats.KEY_OUTCOME,
                  "primary_won"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_ATTEMPTS,
                  OtelHedgingStats.KEY_OUTCOME,
                  "hedge_won"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics, OtelHedgingStats.METRIC_ATTEMPTS, OtelHedgingStats.KEY_OUTCOME, "lost"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_ATTEMPTS,
                  OtelHedgingStats.KEY_OUTCOME,
                  "aborted"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_ATTEMPTS,
                  OtelHedgingStats.KEY_OUTCOME,
                  "failed"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics, OtelHedgingStats.METRIC_RACES, OtelHedgingStats.KEY_OUTCOME, "failed"))
          .isEqualTo(1L);
      assertThat(sumLongUnfiltered(metrics, OtelHedgingStats.METRIC_ACTIVE_MEMORY)).isEqualTo(0L);
    }
  }

  @Test
  public void endToEndHedgeWinEmitsPrimaryAndHedgeHttpGetMetrics() throws Exception {
    byte[] payload = "otel-hedged-payload-bytes".getBytes(StandardCharsets.UTF_8);
    AtomicInteger requestCount = new AtomicInteger();
    CountDownLatch releasePrimary = new CountDownLatch(1);

    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (FakeHttpServer server =
            FakeHttpServer.of(req -> {
              int n = requestCount.incrementAndGet();
              if (n == 1) {
                releasePrimary.await(5, TimeUnit.SECONDS);
              }
              FullHttpResponse resp =
                  new DefaultFullHttpResponse(
                      HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(payload));
              resp.headers().set(HttpHeaderNames.CONTENT_LENGTH, payload.length);
              resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/octet-stream");
              resp.headers().set("x-goog-generation", "42");
              resp.headers().set("x-goog-metageneration", "1");
              resp.headers().set("x-goog-stored-content-length", Integer.toString(payload.length));
              return resp;
            });
        SdkMeterProvider provider =
            SdkMeterProvider.builder().registerMetricReader(reader).build()) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setEnableOtelMetrics(true)
              .setMeterProvider(provider)
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder()
                      .setHedgeDelay(Duration.ofMillis(40))
                      .setMaxHedgesPerSecond(50.0)
                      .build())
              .build();
      try (Storage storage = opts.getService()) {
        try (ReadChannel channel = storage.reader(BlobId.of("b", "o"))) {
          ByteBuffer dst = ByteBuffer.allocate(payload.length);
          while (dst.hasRemaining() && channel.read(dst) != -1) {
            // drain
          }
          assertThat(dst.array()).isEqualTo(payload);
        }
      } finally {
        releasePrimary.countDown();
      }

      Collection<MetricData> metrics = reader.collectAllMetrics();
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "primary"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "hedge"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_HEDGES,
                  OtelHedgingStats.KEY_OUTCOME,
                  "dispatched"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  metrics,
                  OtelHedgingStats.METRIC_ATTEMPTS,
                  OtelHedgingStats.KEY_OUTCOME,
                  "hedge_won"))
          .isEqualTo(1L);
      assertThat(sumLongUnfiltered(metrics, OtelHedgingStats.METRIC_ACTIVE_MEMORY)).isEqualTo(0L);
    }
  }

  @Test
  public void perClientIsolationWithDistinctOpenTelemetryInstances() {
    InMemoryMetricReader readerA = InMemoryMetricReader.create();
    InMemoryMetricReader readerB = InMemoryMetricReader.create();
    try (SdkMeterProvider providerA =
            SdkMeterProvider.builder().registerMetricReader(readerA).build();
        SdkMeterProvider providerB =
            SdkMeterProvider.builder().registerMetricReader(readerB).build()) {
      OpenTelemetry otelA = OpenTelemetrySdk.builder().setMeterProvider(providerA).build();
      OpenTelemetry otelB = OpenTelemetrySdk.builder().setMeterProvider(providerB).build();
      HttpStorageOptions optsA =
          HttpStorageOptions.newBuilder()
              .setProjectId("p")
              .setCredentials(NoCredentials.getInstance())
              .setOpenTelemetry(otelA)
              .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
              .build();
      HttpStorageOptions optsB =
          HttpStorageOptions.newBuilder()
              .setProjectId("p")
              .setCredentials(NoCredentials.getInstance())
              .setOpenTelemetry(otelB)
              .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
              .build();

      HedgingStats statsA = OtelHedgingStats.fromOptions(optsA);
      HedgingStats statsB = OtelHedgingStats.fromOptions(optsB);
      statsA.recordHttpGet(true);
      statsB.recordHttpGet(false);

      assertThat(
              sumLong(
                  readerA.collectAllMetrics(),
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "hedge"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  readerA.collectAllMetrics(),
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "primary"))
          .isEqualTo(0L);
      assertThat(
              sumLong(
                  readerB.collectAllMetrics(),
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "primary"))
          .isEqualTo(1L);
      assertThat(
              sumLong(
                  readerB.collectAllMetrics(),
                  OtelHedgingStats.METRIC_HTTP_REQUESTS,
                  OtelHedgingStats.KEY_ROLE,
                  "hedge"))
          .isEqualTo(0L);
    }
  }

  @Test
  public void returnsNoopWhenUnconfiguredOrExplicitlyDisabled() {
    HttpStorageOptions defaultOpts =
        HttpStorageOptions.newBuilder()
            .setProjectId("p")
            .setCredentials(NoCredentials.getInstance())
            .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
            .build();
    assertThat(OtelHedgingStats.fromOptions(defaultOpts)).isSameInstanceAs(HedgingStats.NOOP);

    HttpStorageOptions noopProviderOpts =
        HttpStorageOptions.newBuilder()
            .setProjectId("p")
            .setCredentials(NoCredentials.getInstance())
            .setMeterProvider(MeterProvider.noop())
            .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
            .build();
    assertThat(OtelHedgingStats.fromOptions(noopProviderOpts)).isSameInstanceAs(HedgingStats.NOOP);

    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (SdkMeterProvider provider =
        SdkMeterProvider.builder().registerMetricReader(reader).build()) {
      HttpStorageOptions explicitlyDisabled =
          HttpStorageOptions.newBuilder()
              .setProjectId("p")
              .setCredentials(NoCredentials.getInstance())
              .setEnableOtelMetrics(false)
              .setMeterProvider(provider)
              .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
              .build();
      assertThat(OtelHedgingStats.fromOptions(explicitlyDisabled))
          .isSameInstanceAs(HedgingStats.NOOP);
    }
  }

  private static long sumLong(
      Collection<MetricData> metrics, String name, AttributeKey<String> key, String value) {
    long total = 0L;
    for (MetricData data : metrics) {
      if (!data.getName().equals(name)) {
        continue;
      }
      for (LongPointData point : data.getLongSumData().getPoints()) {
        if (value.equals(point.getAttributes().get(key))) {
          total += point.getValue();
        }
      }
    }
    return total;
  }

  private static long sumLongUnfiltered(Collection<MetricData> metrics, String name) {
    long total = 0L;
    for (MetricData data : metrics) {
      if (!data.getName().equals(name)) {
        continue;
      }
      for (LongPointData point : data.getLongSumData().getPoints()) {
        total += point.getValue();
      }
    }
    return total;
  }
}
