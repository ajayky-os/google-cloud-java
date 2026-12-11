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

import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import io.grpc.netty.shaded.io.netty.buffer.Unpooled;
import io.grpc.netty.shaded.io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.grpc.netty.shaded.io.netty.handler.codec.http.FullHttpResponse;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpHeaderNames;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpResponseStatus;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpVersion;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

/** End-to-end tests for {@link HttpReadHedgingConfig} wired through {@link StorageImpl}. */
public final class HttpReadHedgingIntegrationTest {

  private static byte[] payload(int len) {
    byte[] bytes = new byte[len];
    for (int i = 0; i < len; i++) {
      bytes[i] = (byte) ((i * 17 + 3) & 0xFF);
    }
    return bytes;
  }

  private static FullHttpResponse mediaResponse(
      byte[] body, long generation, String contentEncoding) {
    DefaultFullHttpResponse resp =
        new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(body));
    resp.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.length);
    resp.headers().set("x-goog-generation", Long.toString(generation));
    resp.headers().set("x-goog-metageneration", "1");
    resp.headers().set("x-goog-stored-content-length", Integer.toString(body.length));
    if (contentEncoding != null) {
      resp.headers().set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
      resp.headers().set("x-goog-stored-content-encoding", contentEncoding);
    }
    return resp;
  }

  @Test
  public void stalledPrimaryPreemptedByFastHedgeOverHttp() throws Exception {
    byte[] expected = payload(32 * 1024);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger requestCount = new AtomicInteger();

    try (FakeHttpServer server =
        FakeHttpServer.of(req -> {
          int n = requestCount.incrementAndGet();
          if (n == 1) {
            releasePrimary.await(5, TimeUnit.SECONDS);
          }
          return mediaResponse(expected, 12345L, null);
        })) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(40)).build())
              .build();

      try (Storage storage = opts.getService();
          ReadChannel reader = storage.reader(BlobId.of("b", "o"))) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteBuffer buf = ByteBuffer.allocate(8192);
        while (reader.read(buf) != -1) {
          buf.flip();
          byte[] chunk = new byte[buf.remaining()];
          buf.get(chunk);
          out.write(chunk);
          buf.clear();
        }
        assertThat(out.toByteArray()).isEqualTo(expected);
        assertThat(requestCount.get()).isEqualTo(2);
      } finally {
        releasePrimary.countDown();
      }
    }
  }

  @Test
  public void notFoundMatchesBlobReadChannelV2ExceptionContract() throws Exception {
    try (FakeHttpServer server =
        FakeHttpServer.of(req -> {
          byte[] body =
              "{\"error\":{\"code\":404,\"message\":\"No such object\"}}"
                  .getBytes(StandardCharsets.UTF_8);
          DefaultFullHttpResponse resp =
              new DefaultFullHttpResponse(
                  HttpVersion.HTTP_1_1, HttpResponseStatus.NOT_FOUND, Unpooled.wrappedBuffer(body));
          resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
          resp.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.length);
          return resp;
        })) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofSeconds(5)).build())
              .build();

      try (Storage storage = opts.getService();
          ReadChannel reader = storage.reader(BlobId.of("b", "missing"))) {
        java.io.IOException ex =
            assertThrows(java.io.IOException.class, () -> reader.read(ByteBuffer.allocate(1024)));
        assertThat(ex.getCause()).isInstanceOf(StorageException.class);
        assertThat(((StorageException) ex.getCause()).getCode()).isEqualTo(404);
      }
    }
  }

  @Test
  public void gzipTranscodedObjectReadsCleanlyOverHttp() throws Exception {
    byte[] expected = payload(24 * 1024);
    try (FakeHttpServer server = FakeHttpServer.of(req -> mediaResponse(expected, 909L, "gzip"))) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(50)).build())
              .build();

      try (Storage storage = opts.getService();
          ReadChannel reader = storage.reader(BlobId.of("b", "gz-obj"))) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteBuffer buf = ByteBuffer.allocate(4096);
        while (reader.read(buf) != -1) {
          buf.flip();
          byte[] chunk = new byte[buf.remaining()];
          buf.get(chunk);
          out.write(chunk);
          buf.clear();
        }
        assertThat(out.toByteArray()).isEqualTo(expected);
      }
    }
  }

  @Test
  public void optionsForwardedOnBothPrimaryAndHedgeRequests() throws Exception {
    byte[] expected = payload(4096);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    List<String> uris = Collections.synchronizedList(new ArrayList<>());

    try (FakeHttpServer server =
        FakeHttpServer.of(req -> {
          uris.add(req.uri());
          if (uris.size() == 1) {
            releasePrimary.await(5, TimeUnit.SECONDS);
          }
          return mediaResponse(expected, 777L, null);
        })) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(40)).build())
              .build();

      try (Storage storage = opts.getService();
          ReadChannel reader =
              storage.reader(
                  BlobId.of("b", "o"),
                  Storage.BlobSourceOption.userProject("billing-proj"),
                  Storage.BlobSourceOption.generationMatch(777L))) {
        ByteBuffer dst = ByteBuffer.allocate(4096);
        int n = reader.read(dst);
        assertThat(n).isEqualTo(4096);
        assertThat(uris).hasSize(2);
        for (String uri : uris) {
          assertThat(uri).contains("userProject=billing-proj");
          assertThat(uri).contains("ifGenerationMatch=777");
        }
      } finally {
        releasePrimary.countDown();
      }
    }
  }

  @Test
  public void readAllBytesIsNotHedgedWhileReaderIs() throws Exception {
    byte[] expected = payload(4096);
    AtomicInteger requestCount = new AtomicInteger();

    try (FakeHttpServer server =
        FakeHttpServer.of(req -> {
          requestCount.incrementAndGet();
          Thread.sleep(60);
          return mediaResponse(expected, 55L, null);
        })) {
      HttpStorageOptions opts =
          server.getHttpStorageOptions().toBuilder()
              .setReadHedgingConfig(
                  HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(20)).build())
              .build();

      try (Storage storage = opts.getService()) {
        byte[] direct = storage.readAllBytes(BlobId.of("b", "o"));
        assertThat(direct).isEqualTo(expected);
        // readAllBytes does not go through Storage#reader(), so only 1 HTTP request is issued.
        assertThat(requestCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  public void disabledHedgingCreatesNoResources() throws Exception {
    HttpStorageOptions opts =
        HttpStorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build();
    assertThat(opts.getReadHedgingConfig()).isEqualTo(HttpReadHedgingConfig.disabled());
    assertThat(opts.getReadHedgingConfig().isEnabled()).isFalse();

    try (Storage storage = opts.getService()) {
      StorageImpl impl = unwrapStorageImpl(storage);
      assertThat(impl.getHedgingResources()).isNull();
      try (ReadChannel reader = storage.reader(BlobId.of("b", "o"))) {
        assertThat(reader).isInstanceOf(BlobReadChannelV2.class);
      }
    }
  }

  @Test
  public void httpStorageOptionsSerializationAndLegacyNullGuard() throws Exception {
    HttpReadHedgingConfig enabled =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(600))
            .setMaxConcurrentHedges(8)
            .build();
    HttpStorageOptions opts =
        HttpStorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setReadHedgingConfig(enabled)
            .build();

    assertThat(opts.toBuilder().build()).isEqualTo(opts);
    assertThat(opts.toBuilder().build().hashCode()).isEqualTo(opts.hashCode());

    // Round-trip Java serialization preserves readHedgingConfig.
    HttpStorageOptions restored = roundTrip(opts);
    assertThat(restored.getReadHedgingConfig()).isEqualTo(enabled);

    // Simulate legacy serialized stream where readHedgingConfig field was absent (null).
    Field f = HttpStorageOptions.class.getDeclaredField("readHedgingConfig");
    f.setAccessible(true);
    f.set(opts, null);
    HttpStorageOptions legacyRestored = roundTrip(opts);
    assertThat(legacyRestored.getReadHedgingConfig()).isEqualTo(HttpReadHedgingConfig.disabled());
    assertThat(legacyRestored.getReadHedgingConfig().isEnabled()).isFalse();

    // Verify disabled().toBuilder().setEnabled(true) enables hedging explicitly.
    HttpReadHedgingConfig toggled =
        HttpReadHedgingConfig.disabled().toBuilder()
            .setEnabled(true)
            .setHedgeDelay(Duration.ofMillis(250))
            .build();
    assertThat(toggled.isEnabled()).isTrue();
    assertThat(toggled.getHedgeDelay()).isEqualTo(Duration.ofMillis(250));
  }

  @Test
  public void winningHedgeRecordsSingleSuccessfulReadObjectClientMetric() throws Exception {
    byte[] expected = payload(16 * 1024);
    CountDownLatch releasePrimary = new CountDownLatch(1);
    AtomicInteger requestCount = new AtomicInteger();

    InMemoryMetricReader reader = InMemoryMetricReader.create();
    try (FakeHttpServer server =
            FakeHttpServer.of(req -> {
              int n = requestCount.incrementAndGet();
              if (n == 1) {
                releasePrimary.await(5, TimeUnit.SECONDS);
                // Simulate failed/reset primary after hedge already won.
                return new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR);
              }
              return mediaResponse(expected, 999L, null);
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
        try (ReadChannel ch = storage.reader(BlobId.of("b", "o"))) {
          ByteBuffer buf = ByteBuffer.allocate(expected.length);
          while (buf.hasRemaining() && ch.read(buf) != -1) {
            // drain
          }
          assertThat(buf.array()).isEqualTo(expected);
        }
      } finally {
        releasePrimary.countDown();
      }

      long okOps = 0L;
      long errOps = 0L;
      for (MetricData md : reader.collectAllMetrics()) {
        if (!md.getName().equals(StorageClientMetrics.METRIC_GCP_STORAGE_CLIENT_OPERATIONS)) {
          continue;
        }
        for (LongPointData pt : md.getLongSumData().getPoints()) {
          if (!"ReadObject"
              .equals(pt.getAttributes().get(StorageClientMetrics.KEY_GCP_STORAGE_OPERATION))) {
            continue;
          }
          String errType = pt.getAttributes().get(StorageClientMetrics.KEY_ERROR_TYPE);
          if (StorageErrorTypeMapper.STATUS_OK.equals(errType)) {
            okOps += pt.getValue();
          } else {
            errOps += pt.getValue();
          }
        }
      }
      assertThat(okOps).isEqualTo(1L);
      assertThat(errOps).isEqualTo(0L);
    }
  }

  private static HttpStorageOptions roundTrip(HttpStorageOptions opts) throws Exception {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(opts);
    }
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      return (HttpStorageOptions) ois.readObject();
    }
  }

  private static StorageImpl unwrapStorageImpl(Storage storage) {
    if (storage instanceof OtelStorageDecorator) {
      return (StorageImpl) ((OtelStorageDecorator) storage).delegate;
    }
    return (StorageImpl) storage;
  }
}
