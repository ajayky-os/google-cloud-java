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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.net.InetAddress;
import java.net.SocketAddress;
import java.net.SocketException;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.function.BiFunction;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import javax.net.ssl.SSLSocket;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Delegating {@link SSLSocket} wrapper that registers itself with the calling thread's {@link
 * HedgingAttemptContext} across blocking {@code connect}, {@code startHandshake}, and {@code
 * InputStream.read} calls so aborted attempts can close the socket directly without contending on
 * {@code sun.net.www.MeteredStream.lock}.
 *
 * <p>Java 9+ ALPN methods are delegated via public {@link MethodHandle}s so the module compiles
 * cleanly against Java 8 while preserving full ALPN behavior on JDK 11+.
 */
final class TrackingSslSocket extends SSLSocket {

  private static final @Nullable MethodHandle GET_APP_PROTOCOL =
      findPublicMethod("getApplicationProtocol", MethodType.methodType(String.class));
  private static final @Nullable MethodHandle GET_HANDSHAKE_APP_PROTOCOL =
      findPublicMethod("getHandshakeApplicationProtocol", MethodType.methodType(String.class));
  private static final @Nullable MethodHandle SET_HANDSHAKE_APP_PROTOCOL_SELECTOR =
      findPublicMethod(
          "setHandshakeApplicationProtocolSelector",
          MethodType.methodType(void.class, BiFunction.class));
  private static final @Nullable MethodHandle GET_HANDSHAKE_APP_PROTOCOL_SELECTOR =
      findPublicMethod(
          "getHandshakeApplicationProtocolSelector", MethodType.methodType(BiFunction.class));

  private final SSLSocket delegate;
  private volatile boolean poisoned;

  TrackingSslSocket(SSLSocket delegate) {
    this.delegate = delegate;
  }

  SSLSocket getDelegate() {
    return delegate;
  }

  private static @Nullable MethodHandle findPublicMethod(String name, MethodType type) {
    try {
      return MethodHandles.publicLookup().findVirtual(SSLSocket.class, name, type);
    } catch (NoSuchMethodException | IllegalAccessException ignore) {
      return null;
    }
  }

  @Override
  public InputStream getInputStream() throws IOException {
    final InputStream raw = delegate.getInputStream();
    return new FilterInputStream(raw) {
      @Override
      public int read() throws IOException {
        if (poisoned) {
          throw new SocketException("Hedging attempt aborted");
        }
        HedgingAttemptContext ctx = HedgingAttemptContext.current();
        if (ctx == null) {
          return in.read();
        }
        ctx.enterBlockingSocket(delegate);
        boolean exited = false;
        try {
          int b = in.read();
          exited = true;
          if (ctx.exitBlockingSocket(delegate)) {
            poisonAndClose();
            throw new SocketException("Hedging attempt aborted");
          }
          return b;
        } catch (Throwable t) {
          if (!exited && ctx.exitBlockingSocket(delegate)) {
            poisonAndClose();
          }
          throw t;
        }
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        if (poisoned) {
          throw new SocketException("Hedging attempt aborted");
        }
        HedgingAttemptContext ctx = HedgingAttemptContext.current();
        if (ctx == null) {
          return in.read(b, off, len);
        }
        ctx.enterBlockingSocket(delegate);
        boolean exited = false;
        try {
          int n = in.read(b, off, len);
          exited = true;
          if (ctx.exitBlockingSocket(delegate)) {
            poisonAndClose();
            throw new SocketException("Hedging attempt aborted");
          }
          return n;
        } catch (Throwable t) {
          if (!exited && ctx.exitBlockingSocket(delegate)) {
            poisonAndClose();
          }
          throw t;
        }
      }
    };
  }

  private void poisonAndClose() {
    poisoned = true;
    HedgingAttemptContext.closeQuietly(delegate);
  }

  @Override
  public OutputStream getOutputStream() throws IOException {
    if (poisoned) {
      throw new SocketException("Hedging attempt aborted");
    }
    return delegate.getOutputStream();
  }

  @Override
  public void connect(SocketAddress endpoint) throws IOException {
    if (poisoned) {
      throw new SocketException("Hedging attempt aborted");
    }
    HedgingAttemptContext ctx = HedgingAttemptContext.current();
    if (ctx == null) {
      delegate.connect(endpoint);
      return;
    }
    ctx.enterBlockingSocket(delegate);
    boolean exited = false;
    try {
      delegate.connect(endpoint);
      exited = true;
      if (ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
        throw new SocketException("Hedging attempt aborted");
      }
    } catch (Throwable t) {
      if (!exited && ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
      }
      throw t;
    }
  }

  @Override
  public void connect(SocketAddress endpoint, int timeout) throws IOException {
    if (poisoned) {
      throw new SocketException("Hedging attempt aborted");
    }
    HedgingAttemptContext ctx = HedgingAttemptContext.current();
    if (ctx == null) {
      delegate.connect(endpoint, timeout);
      return;
    }
    ctx.enterBlockingSocket(delegate);
    boolean exited = false;
    try {
      delegate.connect(endpoint, timeout);
      exited = true;
      if (ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
        throw new SocketException("Hedging attempt aborted");
      }
    } catch (Throwable t) {
      if (!exited && ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
      }
      throw t;
    }
  }

  @Override
  public void startHandshake() throws IOException {
    if (poisoned) {
      throw new SocketException("Hedging attempt aborted");
    }
    HedgingAttemptContext ctx = HedgingAttemptContext.current();
    if (ctx == null) {
      delegate.startHandshake();
      return;
    }
    ctx.enterBlockingSocket(delegate);
    boolean exited = false;
    try {
      delegate.startHandshake();
      exited = true;
      if (ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
        throw new SocketException("Hedging attempt aborted");
      }
    } catch (Throwable t) {
      if (!exited && ctx.exitBlockingSocket(delegate)) {
        poisonAndClose();
      }
      throw t;
    }
  }

  // Java 9+ ALPN delegation (compiled under --release 8 without @Override).
  public String getApplicationProtocol() {
    if (GET_APP_PROTOCOL == null) {
      throw new UnsupportedOperationException();
    }
    try {
      return (String) GET_APP_PROTOCOL.invokeWithArguments(delegate);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  public String getHandshakeApplicationProtocol() {
    if (GET_HANDSHAKE_APP_PROTOCOL == null) {
      throw new UnsupportedOperationException();
    }
    try {
      return (String) GET_HANDSHAKE_APP_PROTOCOL.invokeWithArguments(delegate);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  public void setHandshakeApplicationProtocolSelector(
      BiFunction<SSLSocket, List<String>, String> selector) {
    if (SET_HANDSHAKE_APP_PROTOCOL_SELECTOR == null) {
      throw new UnsupportedOperationException();
    }
    try {
      SET_HANDSHAKE_APP_PROTOCOL_SELECTOR.invokeWithArguments(delegate, selector);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  @SuppressWarnings("unchecked")
  public BiFunction<SSLSocket, List<String>, String> getHandshakeApplicationProtocolSelector() {
    if (GET_HANDSHAKE_APP_PROTOCOL_SELECTOR == null) {
      throw new UnsupportedOperationException();
    }
    try {
      return (BiFunction<SSLSocket, List<String>, String>)
          GET_HANDSHAKE_APP_PROTOCOL_SELECTOR.invokeWithArguments(delegate);
    } catch (RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  @Override
  public void bind(SocketAddress bindpoint) throws IOException {
    delegate.bind(bindpoint);
  }

  @Override
  public InetAddress getInetAddress() {
    return delegate.getInetAddress();
  }

  @Override
  public InetAddress getLocalAddress() {
    return delegate.getLocalAddress();
  }

  @Override
  public int getPort() {
    return delegate.getPort();
  }

  @Override
  public int getLocalPort() {
    return delegate.getLocalPort();
  }

  @Override
  public SocketAddress getRemoteSocketAddress() {
    return delegate.getRemoteSocketAddress();
  }

  @Override
  public SocketAddress getLocalSocketAddress() {
    return delegate.getLocalSocketAddress();
  }

  @Override
  public SocketChannel getChannel() {
    return delegate.getChannel();
  }

  @Override
  public void setTcpNoDelay(boolean on) throws SocketException {
    delegate.setTcpNoDelay(on);
  }

  @Override
  public boolean getTcpNoDelay() throws SocketException {
    return delegate.getTcpNoDelay();
  }

  @Override
  public void setSoLinger(boolean on, int linger) throws SocketException {
    delegate.setSoLinger(on, linger);
  }

  @Override
  public int getSoLinger() throws SocketException {
    return delegate.getSoLinger();
  }

  @Override
  public void sendUrgentData(int data) throws IOException {
    delegate.sendUrgentData(data);
  }

  @Override
  public void setOOBInline(boolean on) throws SocketException {
    delegate.setOOBInline(on);
  }

  @Override
  public boolean getOOBInline() throws SocketException {
    return delegate.getOOBInline();
  }

  @Override
  public synchronized void setSoTimeout(int timeout) throws SocketException {
    delegate.setSoTimeout(timeout);
  }

  @Override
  public synchronized int getSoTimeout() throws SocketException {
    return delegate.getSoTimeout();
  }

  @Override
  public synchronized void setSendBufferSize(int size) throws SocketException {
    delegate.setSendBufferSize(size);
  }

  @Override
  public synchronized int getSendBufferSize() throws SocketException {
    return delegate.getSendBufferSize();
  }

  @Override
  public synchronized void setReceiveBufferSize(int size) throws SocketException {
    delegate.setReceiveBufferSize(size);
  }

  @Override
  public synchronized int getReceiveBufferSize() throws SocketException {
    return delegate.getReceiveBufferSize();
  }

  @Override
  public void setKeepAlive(boolean on) throws SocketException {
    delegate.setKeepAlive(on);
  }

  @Override
  public boolean getKeepAlive() throws SocketException {
    return delegate.getKeepAlive();
  }

  @Override
  public void setTrafficClass(int tc) throws SocketException {
    delegate.setTrafficClass(tc);
  }

  @Override
  public int getTrafficClass() throws SocketException {
    return delegate.getTrafficClass();
  }

  @Override
  public void setReuseAddress(boolean on) throws SocketException {
    delegate.setReuseAddress(on);
  }

  @Override
  public boolean getReuseAddress() throws SocketException {
    return delegate.getReuseAddress();
  }

  @Override
  public synchronized void close() throws IOException {
    delegate.close();
  }

  @Override
  public void shutdownInput() throws IOException {
    delegate.shutdownInput();
  }

  @Override
  public void shutdownOutput() throws IOException {
    delegate.shutdownOutput();
  }

  @Override
  public String toString() {
    return delegate.toString();
  }

  @Override
  public boolean isConnected() {
    return delegate.isConnected();
  }

  @Override
  public boolean isBound() {
    return delegate.isBound();
  }

  @Override
  public boolean isClosed() {
    return delegate.isClosed();
  }

  @Override
  public boolean isInputShutdown() {
    return delegate.isInputShutdown();
  }

  @Override
  public boolean isOutputShutdown() {
    return delegate.isOutputShutdown();
  }

  @Override
  public void setPerformancePreferences(int connectionTime, int latency, int bandwidth) {
    delegate.setPerformancePreferences(connectionTime, latency, bandwidth);
  }

  @Override
  public String[] getSupportedCipherSuites() {
    return delegate.getSupportedCipherSuites();
  }

  @Override
  public String[] getEnabledCipherSuites() {
    return delegate.getEnabledCipherSuites();
  }

  @Override
  public void setEnabledCipherSuites(String[] suites) {
    delegate.setEnabledCipherSuites(suites);
  }

  @Override
  public String[] getSupportedProtocols() {
    return delegate.getSupportedProtocols();
  }

  @Override
  public String[] getEnabledProtocols() {
    return delegate.getEnabledProtocols();
  }

  @Override
  public void setEnabledProtocols(String[] protocols) {
    delegate.setEnabledProtocols(protocols);
  }

  @Override
  public SSLSession getSession() {
    return delegate.getSession();
  }

  @Override
  public SSLSession getHandshakeSession() {
    return delegate.getHandshakeSession();
  }

  @Override
  public void addHandshakeCompletedListener(HandshakeCompletedListener listener) {
    delegate.addHandshakeCompletedListener(listener);
  }

  @Override
  public void removeHandshakeCompletedListener(HandshakeCompletedListener listener) {
    delegate.removeHandshakeCompletedListener(listener);
  }

  @Override
  public void setUseClientMode(boolean mode) {
    delegate.setUseClientMode(mode);
  }

  @Override
  public boolean getUseClientMode() {
    return delegate.getUseClientMode();
  }

  @Override
  public void setNeedClientAuth(boolean need) {
    delegate.setNeedClientAuth(need);
  }

  @Override
  public boolean getNeedClientAuth() {
    return delegate.getNeedClientAuth();
  }

  @Override
  public void setWantClientAuth(boolean want) {
    delegate.setWantClientAuth(want);
  }

  @Override
  public boolean getWantClientAuth() {
    return delegate.getWantClientAuth();
  }

  @Override
  public void setEnableSessionCreation(boolean flag) {
    delegate.setEnableSessionCreation(flag);
  }

  @Override
  public boolean getEnableSessionCreation() {
    return delegate.getEnableSessionCreation();
  }

  @Override
  public SSLParameters getSSLParameters() {
    return delegate.getSSLParameters();
  }

  @Override
  public void setSSLParameters(SSLParameters params) {
    delegate.setSSLParameters(params);
  }
}
