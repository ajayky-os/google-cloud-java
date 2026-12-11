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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.http.HttpTransportFactory;
import com.google.cloud.NoCredentials;
import com.google.cloud.http.HttpTransportOptions;
import java.io.Closeable;
import java.io.InputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.junit.Test;

public final class TrackingSslSocketTest {

  @Test
  public void blockedReadPreemptedQuicklyViaSocketClose() throws Exception {
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        Socket client = new Socket(InetAddress.getLoopbackAddress(), server.getLocalPort());
        Socket ignored = server.accept()) {
      AtomicBoolean closed = new AtomicBoolean();
      SSLSocket delegate = mock(SSLSocket.class);
      when(delegate.getInputStream()).thenReturn(client.getInputStream());
      org.mockito.Mockito.doAnswer(inv -> {
            closed.set(true);
            client.close();
            return null;
          })
          .when(delegate)
          .close();

      TrackingSslSocket socket = new TrackingSslSocket(delegate);
      HedgingAttemptContext ctx = new HedgingAttemptContext();
      CountDownLatch enteredRead = new CountDownLatch(1);
      CountDownLatch readExited = new CountDownLatch(1);
      AtomicReference<Throwable> readErr = new AtomicReference<>();

      Thread worker =
          new Thread(() -> {
            try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx)) {
              InputStream in = socket.getInputStream();
              enteredRead.countDown();
              in.read(new byte[1024]);
            } catch (Throwable t) {
              readErr.set(t);
            } finally {
              readExited.countDown();
            }
          });
      worker.start();

      assertThat(enteredRead.await(5, TimeUnit.SECONDS)).isTrue();
      // Allow worker thread to enter blocking kernel socket read.
      Thread.sleep(30);
      long t0 = System.nanoTime();
      AtomicReference<Closeable> detached = new AtomicReference<>();
      assertThat(ctx.markAborted(detached::set)).isTrue();
      assertThat(ctx.markAborted(c -> {})).isFalse();
      assertThat(detached.get()).isSameInstanceAs(delegate);
      HedgingAttemptContext.closeQuietly(detached.get());

      assertThat(readExited.await(2, TimeUnit.SECONDS)).isTrue();
      long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
      assertThat(elapsedMs).isLessThan(500L);
      assertThat(closed.get()).isTrue();
      assertThat(readErr.get()).isInstanceOf(SocketException.class);
      worker.join(2000);
    }
  }

  @Test
  public void midReadAbortBeforeReaperRunsThrowsSocketExceptionToPreventKeepAlivePoisoning()
      throws Exception {
    // Forces the exact keep-alive poisoning interleaving:
    // 1. Worker enters in.read().
    // 2. Abort detaches the socket, but the async reaper has NOT closed it yet.
    // 3. in.read() receives normal bytes from the peer before reaper runs.
    // TrackingSslSocket MUST close the delegate and throw SocketException so HttpClient never
    // returns the doomed socket to KeepAliveCache.
    CountDownLatch inRead = new CountDownLatch(1);
    CountDownLatch abortDetached = new CountDownLatch(1);
    AtomicBoolean delegateClosed = new AtomicBoolean();

    InputStream gatedStream =
        new InputStream() {
          @Override
          public int read() {
            return read(new byte[1], 0, 1);
          }

          @Override
          public int read(byte[] b, int off, int len) {
            inRead.countDown();
            try {
              abortDetached.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            b[off] = 42;
            return 1;
          }
        };

    SSLSocket delegate = mock(SSLSocket.class);
    when(delegate.getInputStream()).thenReturn(gatedStream);
    org.mockito.Mockito.doAnswer(inv -> {
          delegateClosed.set(true);
          return null;
        })
        .when(delegate)
        .close();

    TrackingSslSocket socket = new TrackingSslSocket(delegate);
    HedgingAttemptContext ctx = new HedgingAttemptContext();
    AtomicReference<Throwable> workerErr = new AtomicReference<>();
    CountDownLatch workerDone = new CountDownLatch(1);

    Thread worker =
        new Thread(() -> {
          try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx)) {
            socket.getInputStream().read(new byte[16]);
          } catch (Throwable t) {
            workerErr.set(t);
          } finally {
            workerDone.countDown();
          }
        });
    worker.start();

    assertThat(inRead.await(5, TimeUnit.SECONDS)).isTrue();
    AtomicReference<Closeable> detached = new AtomicReference<>();
    // Detach socket WITHOUT closing it yet (simulating a delayed async reaper).
    assertThat(ctx.markAborted(detached::set)).isTrue();
    assertThat(detached.get()).isSameInstanceAs(delegate);
    abortDetached.countDown();

    assertThat(workerDone.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(workerErr.get()).isInstanceOf(SocketException.class);
    assertThat(delegateClosed.get()).isTrue();
    // Subsequent operations on the poisoned wrapper also fail fast.
    assertThrows(SocketException.class, socket::getOutputStream);
    worker.join(2000);
  }

  @Test
  public void keepAliveReuseTracksSequentialAttemptsAndPassesThroughNonHedgingThreads()
      throws Exception {
    PipedOutputStream serverOut = new PipedOutputStream();
    PipedInputStream clientIn = new PipedInputStream(serverOut);
    SSLSocket delegate = mock(SSLSocket.class);
    when(delegate.getInputStream()).thenReturn(clientIn);

    TrackingSslSocket socket = new TrackingSslSocket(delegate);
    InputStream in = socket.getInputStream();

    // Non-hedging thread passes straight through.
    serverOut.write(new byte[] {1, 2});
    serverOut.flush();
    assertThat(in.read()).isEqualTo(1);

    // Attempt 1 uses the socket and completes.
    HedgingAttemptContext ctx1 = new HedgingAttemptContext();
    try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx1)) {
      assertThat(in.read()).isEqualTo(2);
    }

    // Attempt 2 reuses the same keep-alive socket; pre-aborted attempt throws SocketException.
    HedgingAttemptContext ctx2 = new HedgingAttemptContext();
    ctx2.markAborted();
    try (HedgingAttemptContext.Scope ignore = HedgingAttemptContext.openScope(ctx2)) {
      assertThrows(SocketException.class, () -> in.read(new byte[16]));
    }
    serverOut.close();
    clientIn.close();
  }

  @Test
  public void customHttpTransportFactoryIsUntouched() {
    HttpTransport customTransport = new NetHttpTransport();
    HttpTransportFactory customFactory = () -> customTransport;
    HttpStorageOptions opts =
        HttpStorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(customFactory).build())
            .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
            .build();

    HttpStorageOptions wrapped = TrackingSslSocketFactory.maybeWrapOptionsForRpc(opts);
    // Exact same options instance returned; custom transport factory untouched.
    assertThat(wrapped).isSameInstanceAs(opts);
    HttpTransportOptions resolved = (HttpTransportOptions) wrapped.getTransportOptions();
    assertThat(resolved.getHttpTransportFactory().create()).isSameInstanceAs(customTransport);
  }

  @Test
  public void defaultTransportFactoryWrappedAndPreservesTimeouts() {
    HttpStorageOptions opts =
        HttpStorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder()
                    .setConnectTimeout(12_345)
                    .setReadTimeout(23_456)
                    .build())
            .setReadHedgingConfig(HttpReadHedgingConfig.newBuilder().build())
            .build();

    HttpStorageOptions wrapped = TrackingSslSocketFactory.maybeWrapOptionsForRpc(opts);
    assertThat(wrapped).isNotSameInstanceAs(opts);
    HttpTransportOptions wrappedTransport = (HttpTransportOptions) wrapped.getTransportOptions();
    assertThat(wrappedTransport.getConnectTimeout()).isEqualTo(12_345);
    assertThat(wrappedTransport.getReadTimeout()).isEqualTo(23_456);
    assertThat(wrappedTransport.getHttpTransportFactory().create())
        .isInstanceOf(NetHttpTransport.class);
  }

  @Test
  public void disabledHedgingLeavesOptionsUntouched() {
    HttpStorageOptions opts =
        HttpStorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build();
    assertThat(TrackingSslSocketFactory.maybeWrapOptionsForRpc(opts)).isSameInstanceAs(opts);
  }

  @Test
  public void defaultDelegatePreservesActiveTlsProviderAndAlpnDelegationWorks() throws Exception {
    SSLSocketFactory defaultDelegate = TrackingSslSocketFactory.createDefaultDelegate();
    assertThat(defaultDelegate).isNotNull();

    // Verify delegate matches whether Conscrypt is active on the runtime classpath.
    boolean conscryptRegistered = java.security.Security.getProvider("Conscrypt") != null;
    if (conscryptRegistered) {
      assertThat(defaultDelegate.getClass().getName().toLowerCase(java.util.Locale.ROOT))
          .contains("conscrypt");
    }

    // Verify TrackingSslSocketFactory wraps delegate SSLSocket cleanly and delegates ALPN on JDK
    // 9+ (and throws UnsupportedOperationException on legacy JDK 8 without ALPN backport).
    TrackingSslSocketFactory trackingFactory = new TrackingSslSocketFactory(defaultDelegate);
    TrackingSslSocket wrapped = (TrackingSslSocket) trackingFactory.createSocket();
    try {
      SSLSocket raw = wrapped.getDelegate();
      assertThat(raw).isNotNull();
      try {
        Object rawAlpn = SSLSocket.class.getMethod("getApplicationProtocol").invoke(raw);
        Object rawHandshakeAlpn =
            SSLSocket.class.getMethod("getHandshakeApplicationProtocol").invoke(raw);
        assertThat(wrapped.getApplicationProtocol()).isEqualTo(rawAlpn);
        assertThat(wrapped.getHandshakeApplicationProtocol()).isEqualTo(rawHandshakeAlpn);
      } catch (NoSuchMethodException jdk8WithoutAlpn) {
        assertThrows(UnsupportedOperationException.class, wrapped::getApplicationProtocol);
      }
    } finally {
      wrapped.close();
    }
  }
}
