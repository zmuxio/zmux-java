package io.zmux;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** A capacity change against the policy revision and observation of a session. */
public final class ChangeRequest {
    private final long policyRevision;
    private final long observed;
    private final Duration timeout;
    private final List<MemberSpec> add;
    private final Set<MemberId> drain;
    private final long minEpoch;
    private final CarrierCredential credential;

    private ChangeRequest(Builder builder) {
        if (builder.timeout.isNegative() || builder.timeout.isZero() || builder.minEpoch < 0) {
            throw new IllegalArgumentException("invalid change deadline or epoch");
        }
        policyRevision = builder.policyRevision;
        observed = builder.observed;
        timeout = builder.timeout;
        add = builder.add;
        drain = builder.drain;
        minEpoch = builder.minEpoch;
        credential = builder.credential;
    }

    public long policyRevision() { return policyRevision; }
    public long observed() { return observed; }
    public Duration timeout() { return timeout; }
    public List<MemberSpec> add() { return add; }
    public Set<MemberId> drain() { return drain; }
    public long minEpoch() { return minEpoch; }
    public CarrierCredential credential() { return credential; }

    @Override public boolean equals(Object other) {
        return other instanceof ChangeRequest that
                && policyRevision == that.policyRevision
                && observed == that.observed
                && Objects.equals(timeout, that.timeout)
                && Objects.equals(add, that.add)
                && Objects.equals(drain, that.drain)
                && minEpoch == that.minEpoch
                && Objects.equals(credential, that.credential);
    }

    @Override public int hashCode() {
        return Objects.hash(policyRevision, observed, timeout, add, drain, minEpoch, credential);
    }

    public static Builder builder(long policyRevision, long observed, Duration timeout) { return new Builder(policyRevision, observed, timeout); }

    /** Builds an immutable {@link ChangeRequest}. */
    public static final class Builder {
        private final long policyRevision;
        private final long observed;
        private final Duration timeout;
        private List<MemberSpec> add = List.of();
        private Set<MemberId> drain = Set.of();
        private long minEpoch;
        private CarrierCredential credential = CarrierCredential.NONE;

        private Builder(long policyRevision, long observed, Duration timeout) {
            this.policyRevision = policyRevision;
            this.observed = observed;
            this.timeout = Objects.requireNonNull(timeout);
        }
        public Builder add(List<MemberSpec> value) { add = List.copyOf(value); return this; }
        public Builder drain(Set<MemberId> value) { drain = Set.copyOf(value); return this; }
        public Builder minEpoch(long value) { minEpoch = value; return this; }
        public Builder credential(CarrierCredential value) { credential = Objects.requireNonNull(value); return this; }
        public ChangeRequest build() { return new ChangeRequest(this); }
    }

}
