package io.zmux;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;

/** Network and handshake settings for one dial. Credentials belong to the opening operation. */
public final class DialOptions {
    public static final DialOptions DEFAULT = from(ZmuxConfig.defaults());
    final ZmuxConfig config;
    private final CarrierCredential credential;
    private final SocketSetup socketSetup;

    private DialOptions(ZmuxConfig config, CarrierCredential credential, SocketSetup socketSetup) {
        this.config = Objects.requireNonNull(config);
        this.credential = Objects.requireNonNull(credential);
        this.socketSetup = Objects.requireNonNull(socketSetup);
    }

    /** Reuse the event loops, handshake bound, clock, budget and ALPN of a session configuration. */
    public static DialOptions from(ZmuxConfig config) { return new DialOptions(config, CarrierCredential.NONE, socket -> {}); }

    public DialOptions withCredential(CarrierCredential value) { return new DialOptions(config, value, socketSetup); }
    public CarrierCredential credential() { return credential; }

    /** Runs on each TCP socket of a dial before it connects; see {@link SocketSetup#prepare}. */
    public DialOptions withSocketSetup(SocketSetup value) { return new DialOptions(config, credential, value); }
    /** The socket setup; unless one was set, it does nothing. */
    public SocketSetup socketSetup() { return socketSetup; }

    private static CarrierOpener.Opened handoff(OpenRequest request, ZmuxFuture<io.zmux.carrier.PipeIo> dial)
            throws java.io.IOException {
        // The opening attempt owns the cancellation; the opener only registers with it.
        //noinspection resource
        return request.setup().within(() -> dial.cancel(true),
                registration -> new CarrierOpener.Opened(List.of(Zmux.await(dial))));
    }

    /** Calls {@code tcp} with {@code DialOptions.DEFAULT}. */
    public static CarrierOpener tcp(InetSocketAddress address) {
        return tcp(address, DEFAULT);
    }

    /** A TCP opener dialing with options; the request's credential replaces theirs. */
    public static CarrierOpener tcp(InetSocketAddress address, DialOptions options) {
        Objects.requireNonNull(options);
        return request -> handoff(request, Zmux.dialAsync(address, options.withCredential(request.credential())));
    }

    /** Calls {@code tls} with {@code DialOptions.DEFAULT}. */
    public static CarrierOpener tls(InetSocketAddress address, TlsOptions tls) {
        return tls(address, tls, DEFAULT);
    }

    /** A TLS opener dialing with options; the request's credential replaces theirs. */
    public static CarrierOpener tls(InetSocketAddress address, TlsOptions tls, DialOptions options) {
        Objects.requireNonNull(options);
        return request -> handoff(request, Zmux.dialTlsAsync(address, tls, options.withCredential(request.credential())));
    }
}
