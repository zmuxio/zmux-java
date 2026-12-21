package io.zmux;

import java.time.Duration;
import java.util.Objects;

/** Options for one logical datagram. An unset field inherits the next less specific default. */
public final class DatagramSendOptions {
    public static final DatagramSendOptions INHERIT = new DatagramSendOptions(null, null, null, null, null);

    private final Deadline deadline;
    private final Carriage carriage;
    private final Copies copies;
    private final Boolean urgent;
    private final Boolean distinct;

    private DatagramSendOptions(Deadline deadline, Carriage carriage, Copies copies, Boolean urgent, Boolean distinct) {
        this.deadline = deadline;
        this.carriage = carriage;
        this.copies = copies;
        this.urgent = urgent;
        this.distinct = distinct;
    }

    public Deadline deadline() { return deadline; }
    public Carriage carriage() { return carriage; }
    public Copies copies() { return copies; }
    public Boolean urgent() { return urgent; }
    public Boolean distinct() { return distinct; }

    @Override public boolean equals(Object other) {
        return other instanceof DatagramSendOptions that && Objects.equals(deadline, that.deadline)
                && carriage == that.carriage && Objects.equals(copies, that.copies)
                && Objects.equals(urgent, that.urgent) && Objects.equals(distinct, that.distinct);
    }

    @Override public int hashCode() { return Objects.hash(deadline, carriage, copies, urgent, distinct); }

    public static Builder builder() { return new Builder(); }

    /** Builds hop-local overrides. Omit any field to inherit it. */
    public static final class Builder {
        private Deadline deadline;
        private Carriage carriage;
        private Copies copies;
        private Boolean urgent;
        private Boolean distinct;

        private Builder() {}
        public Builder deadline(Deadline value) { deadline = Objects.requireNonNull(value); return this; }
        public Builder carriage(Carriage value) { carriage = Objects.requireNonNull(value); return this; }
        public Builder copies(Copies value) { copies = Objects.requireNonNull(value); return this; }
        public Builder urgent(boolean value) { urgent = value; return this; }
        public Builder distinct(boolean value) { distinct = value; return this; }

        public DatagramSendOptions build() {
            if (deadline == null && carriage == null && copies == null && urgent == null && distinct == null) return INHERIT;
            return new DatagramSendOptions(deadline, carriage, copies, urgent, distinct);
        }
    }

    /** Selects whether records can carry the datagram when there is no suitable native path. */
    public enum Carriage { PREFER_NATIVE, REQUIRE_NATIVE }

    /** Controls how many copies the sender may put on eligible paths. */
    public sealed interface Copies {
        /** Sends at most one copy. */
        enum Single implements Copies { INSTANCE }
        /** Lets the sender choose the number of copies from path feedback. */
        enum Adaptive implements Copies { INSTANCE }
        /** Requests up to count copies. */
        record Duplicate(int count) implements Copies {
            public Duplicate {
                if (count < 1) throw new IllegalArgumentException("Duplicate needs a positive copy count");
            }
        }
    }

    /** The local expiry of a datagram awaiting transmission. */
    public sealed interface Deadline {
        /** No application deadline. The queue still applies its normal sojourn policy. */
        enum None implements Deadline { INSTANCE }

        /** A lifetime starting when the local sender first submits the datagram. */
        record After(Duration ttl) implements Deadline {
            public After {
                Objects.requireNonNull(ttl);
                if (ttl.isNegative()) throw new IllegalArgumentException("negative datagram lifetime");
            }
        }

        /** An absolute deadline measured by the sending session's {@link ClockDomain#now()}. */
        record At(long nanoTime) implements Deadline {
            public At {
                if (nanoTime < 0 || nanoTime == Long.MAX_VALUE) throw new IllegalArgumentException("datagram deadline out of range");
            }
        }
    }

    /** Applies a less specific set of options. */
    public DatagramSendOptions inheriting(DatagramSendOptions defaults) {
        if (this == INHERIT) return defaults;
        if (defaults == INHERIT) return this;
        return new DatagramSendOptions(deadline != null ? deadline : defaults.deadline,
                carriage != null ? carriage : defaults.carriage,
                copies != null ? copies : defaults.copies,
                urgent != null ? urgent : defaults.urgent,
                distinct != null ? distinct : defaults.distinct);
    }
}
