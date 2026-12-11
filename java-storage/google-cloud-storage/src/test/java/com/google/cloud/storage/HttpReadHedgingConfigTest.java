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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.Duration;
import org.junit.Test;

public final class HttpReadHedgingConfigTest {

  @Test
  public void disabledDefault() {
    HttpReadHedgingConfig cfg = HttpReadHedgingConfig.disabled();
    assertThat(cfg.isEnabled()).isFalse();
    assertThat(cfg.getHedgeDelay()).isEqualTo(Duration.ofMillis(500));
    assertThat(cfg.getMaxConcurrentHedges()).isEqualTo(16);
    assertThat(cfg.getMaxHedgesPerSecond()).isEqualTo(20.0);
    assertThat(cfg.getMaxHedgeMemoryBytes()).isEqualTo(128L * 1024 * 1024);
  }

  @Test
  public void enabledDefaultsAndCustomValues() {
    HttpReadHedgingConfig def = HttpReadHedgingConfig.newBuilder().build();
    assertThat(def.isEnabled()).isTrue();
    assertThat(def.getHedgeDelay()).isEqualTo(Duration.ofMillis(500));
    assertThat(def.getMaxHedgesPerRace()).isEqualTo(1);
    assertThat(def.getMaxTotalHedgesPerStream()).isEqualTo(32);
    assertThat(def.getMaxHedgeBufferBytes()).isEqualTo(8 * 1024 * 1024);
    assertThat(def.isRaceEveryRead()).isFalse();

    HttpReadHedgingConfig custom =
        def.toBuilder()
            .setHedgeDelay(Duration.ofMillis(250))
            .setMaxConcurrentHedges(8)
            .setMaxHedgesPerSecond(12.5)
            .setMaxHedgeMemoryBytes(64L * 1024 * 1024)
            .build();
    assertThat(custom.isEnabled()).isTrue();
    assertThat(custom.getHedgeDelay()).isEqualTo(Duration.ofMillis(250));
    assertThat(custom.getMaxConcurrentHedges()).isEqualTo(8);
    assertThat(custom.getMaxHedgesPerSecond()).isEqualTo(12.5);
    assertThat(custom.getMaxHedgeMemoryBytes()).isEqualTo(64L * 1024 * 1024);
    assertThat(custom).isNotEqualTo(def);
    assertThat(custom.toString()).contains("hedgeDelay=PT0.25S");
  }

  @Test
  public void validationRejectsInvalidInputs() {
    assertThrows(
        NullPointerException.class, () -> HttpReadHedgingConfig.newBuilder().setHedgeDelay(null));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setHedgeDelay(Duration.ofMillis(-1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxConcurrentHedges(0));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxHedgesPerSecond(-0.1));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxHedgesPerSecond(Double.NaN));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxHedgesPerSecond(Double.POSITIVE_INFINITY));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxHedgesPerSecond(Double.NEGATIVE_INFINITY));
    assertThrows(
        IllegalArgumentException.class,
        () -> HttpReadHedgingConfig.newBuilder().setMaxHedgeMemoryBytes(-1));
  }

  @Test
  public void javaSerializationRoundTrip() throws Exception {
    HttpReadHedgingConfig original =
        HttpReadHedgingConfig.newBuilder()
            .setHedgeDelay(Duration.ofMillis(750))
            .setMaxConcurrentHedges(4)
            .setMaxHedgesPerSecond(0.0)
            .setMaxHedgeMemoryBytes(0L)
            .build();

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(original);
    }
    HttpReadHedgingConfig restored;
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      restored = (HttpReadHedgingConfig) ois.readObject();
    }
    assertThat(restored).isEqualTo(original);
    assertThat(restored.hashCode()).isEqualTo(original.hashCode());
  }
}
