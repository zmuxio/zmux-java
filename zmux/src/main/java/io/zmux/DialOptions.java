package io.zmux;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;

/** Network and handshake settings for one dial. Credentials belong to the opening operation. */
public final class DialOptions {
    public static final DialOptions DEFAULT = from(ZmuxConfig.defaults());
    final ZmuxConfig config;
    private final CarrierCredential credential;

    private DialOptions(ZmuxConfig config, CarrierCredential credential) {
        this.config = Objects.requireNonNull(config);
        this.credential = Objects.requireNonNull(credential);
    }

    /** Reuse the event loops, handshake bound, clock, budget and ALPN of a session configuration. */
    public static DialOptions from(ZmuxConfig config) { return new DialOptions(config, CarrierCredential.NONE); }

    public DialOptions withCredential(CarrierCredential value) { return new DialOptions(config, value); }
    public CarrierCredential credential() { return credential; }

    private static CarrierOpener.Opened handoff(OpenRequest request, ZmuxFuture<io.zmux.carrier.PipeIo> dial)
            throws java.io.IOException {
        // The opening attempt owns the cancellation; the opener only registers with it.
        //noinspection resource
        return request.setup().within(() -> dial.cancel(true),
                registration -> new CarrierOpener.Opened(List.of(Zmux.await(dial))));
    }

    /** A TCP opener using the request's credential. */
    public static CarrierOpener tcp(InetSocketAddress address) {
        return request -> handoff(request, Zmux.dialAsync(address, DEFAULT.withCredential(request.credential())));
    }

    /** A TLS opener using the request's credential. */
    public static CarrierOpener tls(InetSocketAddress address, TlsOptions tls) {
        return request -> handoff(request, Zmux.dialTlsAsync(address, tls, DEFAULT.withCredential(request.credential())));
    }
}
