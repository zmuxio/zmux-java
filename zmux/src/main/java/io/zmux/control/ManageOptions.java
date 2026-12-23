package io.zmux.control;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** The existing pipes a controller takes over as members when it binds a session. */
@SuppressWarnings("ClassCanBeRecord") // Built like the other options, so a new setting does not change a constructor.
public final class ManageOptions {
    public static final ManageOptions DEFAULT = builder().build();
    private final List<MemberClaim> claims;

    private ManageOptions(Builder b) { claims = List.copyOf(b.claims); }
    public List<MemberClaim> claims() { return claims; }
    public static Builder builder() { return new Builder(); }

    /** Builds immutable {@link ManageOptions} values. */
    public static final class Builder {
        private final List<MemberClaim> claims = new ArrayList<>();

        private Builder() {}

        /** Adds a claim. Every claim applies in the same step as the binding, so the first plan counts its member. */
        public Builder claim(MemberClaim claim) {
            claims.add(Objects.requireNonNull(claim));
            return this;
        }

        public ManageOptions build() { return new ManageOptions(this); }
    }
}
