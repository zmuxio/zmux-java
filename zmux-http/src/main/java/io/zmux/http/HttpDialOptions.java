package io.zmux.http;

import io.zmux.CarrierCredential;
import io.zmux.PipeOptions;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Selects a streaming, paired or upgraded request with immutable request metadata. */
public final class HttpDialOptions {
    enum Mode { STREAMING, SPLIT, WEB_SOCKET }
    final Mode mode;
    final Map<String, List<String>> headers;
    final PipeOptions.Direction direction;
    final List<String> protocols;
    final CarrierCredential credential;

    private HttpDialOptions(Mode mode, Map<String, List<String>> headers, PipeOptions.Direction direction,
                            List<String> protocols, CarrierCredential credential) {
        this.mode = mode;
        var copy = new java.util.LinkedHashMap<String, List<String>>();
        headers.forEach((key, values) -> copy.put(Objects.requireNonNull(key), List.copyOf(values)));
        this.headers = java.util.Collections.unmodifiableMap(copy);
        this.direction = Objects.requireNonNull(direction);
        this.protocols = List.copyOf(protocols);
        this.credential = Objects.requireNonNull(credential);
    }

    public static HttpDialOptions streaming(Map<String, List<String>> headers, PipeOptions.Direction direction) {
        return new HttpDialOptions(Mode.STREAMING, headers, direction, List.of(), CarrierCredential.NONE);
    }

    public static HttpDialOptions split(Map<String, List<String>> headers) {
        return new HttpDialOptions(Mode.SPLIT, headers, PipeOptions.Direction.BIDIRECTIONAL, List.of(), CarrierCredential.NONE);
    }

    public static HttpDialOptions webSocket(Map<String, List<String>> headers, List<String> protocols) {
        return new HttpDialOptions(Mode.WEB_SOCKET, headers, PipeOptions.Direction.BIDIRECTIONAL, protocols, CarrierCredential.NONE);
    }

    public HttpDialOptions withCredential(CarrierCredential value) {
        return new HttpDialOptions(mode, headers, direction, protocols, value);
    }
}
