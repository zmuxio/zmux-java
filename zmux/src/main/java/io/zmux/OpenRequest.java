package io.zmux;

import io.zmux.internal.util.Seq;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/** One carrier opening. Setup ends on handoff. Lifetime ends when the owner releases the carrier. */
public final class OpenRequest {
    private final Cancellation setup;
    private final long attempt;
    private final CarrierOpener.Stage stage;
    private final Directions need;
    private final List<AttachmentSpec> layout;
    private final CarrierCredential credential;
    private final Duration timeout;
    private final Cancellation lifetime;
    private final Attempt.Cause cause;
    private final boolean standalone;

    public OpenRequest(Cancellation setup, long attempt, CarrierOpener.Stage stage, Directions need,
                       List<AttachmentSpec> layout, CarrierCredential credential, Duration timeout,
                       Cancellation lifetime, Attempt.Cause cause) {
        this(setup, attempt, stage, need, layout, credential, timeout, lifetime, cause, false);
    }

    private OpenRequest(Cancellation setup, long attempt, CarrierOpener.Stage stage, Directions need,
                       List<AttachmentSpec> layout, CarrierCredential credential, Duration timeout,
                       Cancellation lifetime, Attempt.Cause cause, boolean standalone) {
        this.setup = Objects.requireNonNull(setup);
        this.attempt = attempt;
        this.stage = Objects.requireNonNull(stage);
        this.need = Objects.requireNonNull(need);
        this.layout = List.copyOf(layout);
        this.credential = Objects.requireNonNull(credential);
        this.timeout = Objects.requireNonNull(timeout);
        this.lifetime = Objects.requireNonNull(lifetime);
        this.cause = Objects.requireNonNull(cause);
        this.standalone = standalone;
    }

    public Cancellation setup() { return setup; }
    public long attempt() { return attempt; }
    public CarrierOpener.Stage stage() { return stage; }
    public Directions need() { return need; }
    public List<AttachmentSpec> layout() { return layout; }
    public CarrierCredential credential() { return credential; }
    public Duration timeout() { return timeout; }
    public Cancellation lifetime() { return lifetime; }
    public Attempt.Cause cause() { return cause; }

    /** A delegated operation owns its credential, including an explicit absence. */
    public CarrierCredential poolCredential(CarrierCredential poolDefault) {
        return standalone ? Objects.requireNonNull(poolDefault) : credential;
    }

    /** A standalone duplex request. A standalone pool supplies its own credential. */
    public static OpenRequest bidi() {
        return new OpenRequest(new Cancellation(), 0, CarrierOpener.Stage.BOOTSTRAP, Directions.BOTH,
                List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults())), CarrierCredential.NONE,
                Duration.ZERO, new Cancellation(), Attempt.Cause.MANUAL, true);
    }

    /** Checks a request at an adapter opening a single duplex carrier. */
    public void requireDuplex() {
        if (layout.size() != 1 || Seq.first(layout).directions() != Directions.BOTH) {
            throw new IllegalArgumentException("one duplex attachment required");
        }
    }
}
