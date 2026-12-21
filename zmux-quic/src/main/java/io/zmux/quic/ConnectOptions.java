package io.zmux.quic;

import io.zmux.CarrierCredential;
import io.zmux.ZmuxConfig;
import io.zmux.carrier.PipeIo;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Private QUIC session setup, including optional first-stream transformation. */
public final class ConnectOptions {
    final ZmuxConfig config;
    final boolean registered;
    final CarrierCredential credential;
    final Function<PipeIo, CompletionStage<PipeIo>> layer;

    private ConnectOptions(ZmuxConfig config, CarrierCredential credential, Function<PipeIo, CompletionStage<PipeIo>> layer) {
        this.config = config;
        registered = config == null;
        this.credential = credential;
        this.layer = layer;
    }

    public static ConnectOptions standalone(ZmuxConfig config) {
        return new ConnectOptions(Objects.requireNonNull(config), null, null);
    }

    /** Use the client's bound listener for configuration, credential defaults and registration. */
    public static ConnectOptions registered() { return new ConnectOptions(null, null, null); }

    public ConnectOptions withCredential(CarrierCredential value) {
        return new ConnectOptions(config, Objects.requireNonNull(value), layer);
    }

    public ConnectOptions withLayer(Function<PipeIo, CompletionStage<PipeIo>> value) {
        return new ConnectOptions(config, credential, Objects.requireNonNull(value));
    }
}
