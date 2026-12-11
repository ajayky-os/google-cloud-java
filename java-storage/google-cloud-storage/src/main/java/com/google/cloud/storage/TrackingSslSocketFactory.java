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

import static java.util.Objects.requireNonNull;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.http.HttpTransportFactory;
import com.google.cloud.PlatformInformation;
import com.google.cloud.http.HttpTransportOptions;
import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketException;
import java.security.GeneralSecurityException;
import java.security.Provider;
import java.security.Security;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Package-private {@link SSLSocketFactory} wrapper that returns {@link TrackingSslSocket} instances
 * so losing HTTP read hedging attempts can be preempted immediately via {@link SSLSocket#close()}.
 *
 * <p>Installed only when hedging is enabled and the caller uses the SDK's default {@link
 * HttpTransportOptions.DefaultHttpTransportFactory} outside GAE Standard 7, preserving Conscrypt
 * when active and leaving any user-supplied {@link HttpTransportFactory} completely untouched.
 */
final class TrackingSslSocketFactory extends SSLSocketFactory {

  // Mirrors HttpJsonConscryptUtils.DEFAULT_CONSCRYPT_NAMED_GROUPS so Conscrypt sockets retain
  // post-quantum key exchange parity before being wrapped in TrackingSslSocket.
  private static final String[] DEFAULT_CONSCRYPT_NAMED_GROUPS = {
    "X25519MLKEM768", "MLKEM1024", "X25519", "secp256r1", "secp384r1"
  };

  private static final @Nullable Method CONSCRYPT_IS_CONSCRYPT;
  private static final @Nullable Method CONSCRYPT_SET_NAMED_GROUPS;

  static {
    Method isConscrypt = null;
    Method setNamedGroups = null;
    try {
      Class<?> cls = Class.forName("org.conscrypt.Conscrypt");
      isConscrypt = cls.getMethod("isConscrypt", SSLSocket.class);
      setNamedGroups = cls.getMethod("setNamedGroups", SSLSocket.class, String[].class);
    } catch (ReflectiveOperationException | LinkageError | RuntimeException ignore) {
      // Conscrypt optional at runtime; silently skip PQC named-group configuration when absent.
    }
    CONSCRYPT_IS_CONSCRYPT = isConscrypt;
    CONSCRYPT_SET_NAMED_GROUPS = setNamedGroups;
  }

  private final SSLSocketFactory delegate;

  TrackingSslSocketFactory(SSLSocketFactory delegate) {
    this.delegate = requireNonNull(delegate, "delegate must be non null");
  }

  SSLSocketFactory getDelegate() {
    return delegate;
  }

  /**
   * Returns a transport-wrapped copy of {@code options} when hedging is enabled on the default
   * transport factory outside GAE Standard 7; otherwise returns {@code options} unchanged.
   */
  static HttpStorageOptions maybeWrapOptionsForRpc(HttpStorageOptions options) {
    if (!options.getReadHedgingConfig().isEnabled()) {
      return options;
    }
    if (PlatformInformation.isOnGAEStandard7()) {
      return options;
    }
    if (!(options.getTransportOptions() instanceof HttpTransportOptions)) {
      return options;
    }
    HttpTransportOptions transportOptions = (HttpTransportOptions) options.getTransportOptions();
    HttpTransportFactory factory = transportOptions.getHttpTransportFactory();
    if (factory == null
        || factory.getClass() != HttpTransportOptions.DefaultHttpTransportFactory.class) {
      return options;
    }
    HttpTransportOptions wrappedTransportOptions =
        transportOptions.toBuilder().setHttpTransportFactory(newDefaultTransportFactory()).build();
    return options.toBuilder().setTransportOptions(wrappedTransportOptions).build();
  }

  static HttpTransportFactory newDefaultTransportFactory() {
    return new HedgingNetHttpTransportFactory();
  }

  /**
   * Creates the delegate {@link SSLSocketFactory} matching {@link
   * HttpTransportOptions.DefaultHttpTransportFactory}, preserving Conscrypt when available on the
   * classpath and falling back to the JDK default otherwise.
   */
  static SSLSocketFactory createDefaultDelegate() {
    Provider conscrypt = findConscryptProvider();
    if (conscrypt != null) {
      try {
        SSLContext ctx = SSLContext.getInstance("TLS", conscrypt);
        ctx.init(null, null, null);
        return ctx.getSocketFactory();
      } catch (GeneralSecurityException | RuntimeException ignore) {
        // Fall through to JDK default SSLSocketFactory.
      }
    }
    return HttpsURLConnection.getDefaultSSLSocketFactory();
  }

  private static @Nullable Provider findConscryptProvider() {
    Provider registered = Security.getProvider("Conscrypt");
    if (registered != null) {
      return registered;
    }
    try {
      Class<?> cls = Class.forName("org.conscrypt.Conscrypt");
      Method isAvailable = cls.getMethod("isAvailable");
      if (Boolean.TRUE.equals(isAvailable.invoke(null))) {
        Method newProvider = cls.getMethod("newProvider");
        return (Provider) newProvider.invoke(null);
      }
    } catch (ReflectiveOperationException | LinkageError | RuntimeException ignore) {
      // Conscrypt not on classpath or unsupported platform.
    }
    return null;
  }

  private static void configureConscryptNamedGroups(SSLSocket rawSocket) {
    if (CONSCRYPT_IS_CONSCRYPT == null || CONSCRYPT_SET_NAMED_GROUPS == null) {
      return;
    }
    try {
      if (Boolean.TRUE.equals(CONSCRYPT_IS_CONSCRYPT.invoke(null, rawSocket))) {
        CONSCRYPT_SET_NAMED_GROUPS.invoke(null, rawSocket, (Object) DEFAULT_CONSCRYPT_NAMED_GROUPS);
      }
    } catch (ReflectiveOperationException | RuntimeException ignore) {
      // Fall back to Conscrypt default TLS groups, matching HttpJsonConscryptUtils.
    }
  }

  private Socket wrap(Socket socket) throws SocketException {
    if (socket instanceof SSLSocket && !(socket instanceof TrackingSslSocket)) {
      SSLSocket rawSsl = (SSLSocket) socket;
      configureConscryptNamedGroups(rawSsl);
      TrackingSslSocket wrapped = new TrackingSslSocket(rawSsl);
      HedgingAttemptContext ctx = HedgingAttemptContext.current();
      if (ctx != null && ctx.isAborted()) {
        HedgingAttemptContext.closeQuietly(wrapped);
        throw new SocketException("Hedging attempt aborted");
      }
      return wrapped;
    }
    return socket;
  }

  @Override
  public String[] getDefaultCipherSuites() {
    return delegate.getDefaultCipherSuites();
  }

  @Override
  public String[] getSupportedCipherSuites() {
    return delegate.getSupportedCipherSuites();
  }

  @Override
  public Socket createSocket() throws IOException {
    return wrap(delegate.createSocket());
  }

  @Override
  public Socket createSocket(Socket s, String host, int port, boolean autoClose)
      throws IOException {
    return wrap(delegate.createSocket(s, host, port, autoClose));
  }

  @Override
  public Socket createSocket(String host, int port) throws IOException {
    return wrap(delegate.createSocket(host, port));
  }

  @Override
  public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
      throws IOException {
    return wrap(delegate.createSocket(host, port, localHost, localPort));
  }

  @Override
  public Socket createSocket(InetAddress host, int port) throws IOException {
    return wrap(delegate.createSocket(host, port));
  }

  @Override
  public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
      throws IOException {
    return wrap(delegate.createSocket(address, port, localAddress, localPort));
  }

  private static final class HedgingNetHttpTransportFactory
      implements HttpTransportFactory, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public HttpTransport create() {
      // Single TrackingSslSocketFactory instance per client preserves JDK KeepAliveCache reuse.
      TrackingSslSocketFactory factory = new TrackingSslSocketFactory(createDefaultDelegate());
      return new NetHttpTransport.Builder().setSslSocketFactory(factory).build();
    }
  }
}
