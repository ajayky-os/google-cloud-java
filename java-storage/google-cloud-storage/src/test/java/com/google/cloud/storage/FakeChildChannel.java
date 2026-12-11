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

import com.google.api.core.ApiFuture;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.ReadChannel;
import com.google.cloud.RestorableState;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Shared package-private fake {@link StorageReadChannel} fixture for hedging unit tests. */
class FakeChildChannel implements StorageReadChannel {
  private final byte[] data;
  private ByteRangeSpec spec;
  private final SettableApiFuture<BlobInfo> infoFuture = SettableApiFuture.create();
  private final @Nullable Throwable failure;
  private final @Nullable CountDownLatch blockLatch;
  private final @Nullable AtomicBoolean closedFlag;
  private final int stallAfterBytes;
  private final @Nullable CountDownLatch afterFirstPieceLatch;
  private final long slowSecondMs;
  private final @Nullable CountDownLatch blockThirdLatch;

  private int pos;
  private int end;
  private int readCallCount;
  private boolean open = true;
  private int chunkSize = ByteSizeConstants._2MiB;

  protected FakeChildChannel(
      byte[] data, ByteRangeSpec spec, @Nullable Long gen, @Nullable String contentEncoding) {
    this(data, spec, gen, contentEncoding, null, null, null, -1, null, 0, null);
  }

  private FakeChildChannel(
      byte[] data,
      ByteRangeSpec spec,
      @Nullable Long gen,
      @Nullable String contentEncoding,
      @Nullable Throwable failure,
      @Nullable CountDownLatch blockLatch,
      @Nullable AtomicBoolean closedFlag,
      int stallAfterBytes,
      @Nullable CountDownLatch afterFirstPieceLatch,
      long slowSecondMs,
      @Nullable CountDownLatch blockThirdLatch) {
    this.data = data;
    this.spec = spec;
    this.failure = failure;
    this.blockLatch = blockLatch;
    this.closedFlag = closedFlag;
    this.stallAfterBytes = stallAfterBytes;
    this.afterFirstPieceLatch = afterFirstPieceLatch;
    this.slowSecondMs = slowSecondMs;
    this.blockThirdLatch = blockThirdLatch;
    long begin;
    long endOff;
    if (spec.beginOffset() < 0) {
      begin = Math.max(0L, data.length + spec.beginOffset());
      endOff = data.length;
    } else {
      begin = spec.beginOffset();
      endOff =
          spec.endOffset() == ByteRangeSpec.EFFECTIVE_INFINITY
              ? data.length
              : Math.min(data.length, spec.endOffset());
    }
    this.pos = (int) Math.min(data.length, begin);
    this.end = (int) Math.max(this.pos, endOff);
    if (gen != null) {
      BlobInfo.Builder b =
          BlobInfo.newBuilder(BlobId.of("b", "o", gen)).setSize((long) data.length);
      if (contentEncoding != null) {
        b.setContentEncoding(contentEncoding);
      }
      infoFuture.set(b.build());
    }
  }

  static FakeChildChannel normal(
      byte[] data, ByteRangeSpec spec, @Nullable Long gen, @Nullable String contentEncoding) {
    return new FakeChildChannel(
        data, spec, gen, contentEncoding, null, null, null, -1, null, 0, null);
  }

  static FakeChildChannel blocking(
      byte[] data,
      ByteRangeSpec spec,
      Long gen,
      @Nullable String contentEncoding,
      CountDownLatch latch,
      AtomicBoolean closedFlag) {
    return new FakeChildChannel(
        data, spec, gen, contentEncoding, null, latch, closedFlag, -1, null, 0, null);
  }

  static FakeChildChannel stallAfterFirstPiece(
      byte[] data,
      ByteRangeSpec spec,
      Long gen,
      @Nullable String contentEncoding,
      int firstPieceBytes,
      CountDownLatch afterFirstPiece,
      CountDownLatch releaseSecond) {
    return new FakeChildChannel(
        data,
        spec,
        gen,
        contentEncoding,
        null,
        releaseSecond,
        null,
        firstPieceBytes,
        afterFirstPiece,
        0,
        null);
  }

  static FakeChildChannel slowSecondThenBlockThird(
      byte[] data, ByteRangeSpec spec, Long gen, long slowSecondMs, CountDownLatch blockThird) {
    return new FakeChildChannel(
        data, spec, gen, null, null, null, null, -1, null, slowSecondMs, blockThird);
  }

  static FakeChildChannel failing(Throwable t) {
    return new FakeChildChannel(
        new byte[0], ByteRangeSpec.nullRange(), null, null, t, null, null, -1, null, 0, null);
  }

  static byte[] pattern(int len, int seed) {
    byte[] out = new byte[len];
    for (int i = 0; i < len; i++) {
      out[i] = (byte) ((i * 31 + seed) & 0xFF);
    }
    return out;
  }

  static byte[] readAll(ReadChannel ch, int bufSize) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ByteBuffer buf = ByteBuffer.allocate(bufSize);
    while (true) {
      buf.clear();
      int n = ch.read(buf);
      if (n < 0) {
        break;
      }
      if (n > 0) {
        buf.flip();
        byte[] chunk = new byte[buf.remaining()];
        buf.get(chunk);
        out.write(chunk);
      }
    }
    return out.toByteArray();
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    if (!open) {
      throw new ClosedChannelException();
    }
    if (failure != null) {
      if (failure instanceof IOException) {
        throw (IOException) failure;
      }
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      throw new IOException(failure);
    }
    readCallCount++;
    if (slowSecondMs > 0 && readCallCount == 2) {
      try {
        Thread.sleep(slowSecondMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new InterruptedIOException();
      }
    }
    if (blockThirdLatch != null && readCallCount >= 3) {
      awaitLatch(blockThirdLatch);
    }
    if (stallAfterBytes > 0) {
      if (readCallCount == 1) {
        int n = Math.min(Math.min(dst.remaining(), stallAfterBytes), end - pos);
        dst.put(data, pos, n);
        pos += n;
        if (afterFirstPieceLatch != null) {
          afterFirstPieceLatch.countDown();
        }
        return n;
      }
      if (blockLatch != null) {
        awaitLatch(blockLatch);
      }
    } else if (blockLatch != null) {
      awaitLatch(blockLatch);
    }
    if (pos >= end) {
      return -1;
    }
    int n = Math.min(dst.remaining(), end - pos);
    dst.put(data, pos, n);
    pos += n;
    return n;
  }

  private void awaitLatch(CountDownLatch latch) throws IOException {
    try {
      latch.await(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new InterruptedIOException();
    }
  }

  @Override
  public StorageReadChannel setByteRangeSpec(ByteRangeSpec byteRangeSpec) {
    this.spec = byteRangeSpec;
    return this;
  }

  @Override
  public ByteRangeSpec getByteRangeSpec() {
    return spec;
  }

  @Override
  public ApiFuture<BlobInfo> getObject() {
    return infoFuture;
  }

  @Override
  public void setChunkSize(int chunkSize) {
    this.chunkSize = chunkSize;
  }

  @Override
  public boolean isOpen() {
    return open;
  }

  @Override
  public void close() {
    open = false;
    if (closedFlag != null) {
      closedFlag.set(true);
    }
  }

  @Override
  public RestorableState<ReadChannel> capture() {
    return () -> this;
  }
}
