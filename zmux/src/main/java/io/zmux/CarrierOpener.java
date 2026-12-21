package io.zmux;

import io.zmux.carrier.PipeIo;
import java.io.IOException;
import java.util.List;

/** Opens carriers for a session attempt. Returned carriers transfer to the executor even on failure. */
@FunctionalInterface
public interface CarrierOpener {
    Opened open(OpenRequest request) throws IOException;

    /** A layer owns each supplied input on entry and releases it if setup fails. */
    @FunctionalInterface
    interface Layer {
        PipeIo apply(PipeIo input) throws IOException;
    }

    /** Applies a layer to every returned carrier, preserving ownership on a partial failure. */
    default CarrierOpener withLayer(Layer layer) {
        java.util.Objects.requireNonNull(layer);
        return request -> {
            var opened = open(request);
            if (opened.failure() != null) return opened;
            var carriers = new java.util.ArrayList<>(opened.carriers());
            for (int i = 0; i < carriers.size(); i++) {
                try {
                    carriers.set(i, java.util.Objects.requireNonNull(layer.apply(carriers.get(i))));
                } catch (IOException | RuntimeException failure) {
                    carriers.remove(i);
                    return new Opened(carriers, failure);
                }
            }
            return new Opened(carriers);
        };
    }

    /** The stage for which the executor needs the returned carriers. */
    enum Stage { BOOTSTRAP, JOIN }

    /** The resources opened by the callback and any failure obtained while opening them. */
    record Opened(List<PipeIo> carriers, Throwable failure) {
        public Opened { carriers = List.copyOf(carriers); }
        public Opened(List<PipeIo> carriers) { this(carriers, null); }
    }
}
