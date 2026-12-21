package io.zmux;

import java.util.Objects;

/** Immutable security settings for a session. */
public final class SecurityConfig {
    final RecordPolicy recordPolicy;
    final AllowRecordMode allowRecordMode;
    final EpochPolicy epochPolicy;

    private SecurityConfig(Builder b) {
        recordPolicy = b.recordPolicy;
        allowRecordMode = b.allowRecordMode;
        epochPolicy = b.epochPolicy;
    }

    public EpochPolicy epochPolicy() { return epochPolicy; }
    public static Builder builder() { return new Builder(); }

    public Builder toBuilder() {
        var b = new Builder();
        b.recordPolicy = recordPolicy;
        b.allowRecordMode = allowRecordMode;
        b.epochPolicy = epochPolicy;
        return b;
    }

    /** Builds immutable {@link SecurityConfig} values. */
    public static final class Builder {
        private RecordPolicy recordPolicy;
        private AllowRecordMode allowRecordMode;
        private EpochPolicy epochPolicy = EpochPolicy.builder().build();

        private Builder() {}

        /** Chooses the record mode of each carrier this endpoint joins; null (the default): Sealed. */
        public Builder recordPolicy(RecordPolicy p) { recordPolicy = p; return this; }

        /** The acceptor's check of a Hello's mode; null (the default): only Sealed passes. */
        public Builder allowRecordMode(AllowRecordMode a) { allowRecordMode = a; return this; }

        public Builder epochPolicy(EpochPolicy value) { epochPolicy = Objects.requireNonNull(value); return this; }
        public SecurityConfig build() { return new SecurityConfig(this); }
    }
}
