package io.zmux.control;

/** Attribution of the existing bootstrap pipe when binding a controller. */
@SuppressWarnings("ClassCanBeRecord") // Built like the other options, so a new setting does not change a constructor.
public final class ManageOptions {
    public static final ManageOptions DEFAULT = builder().build();
    private final String bootstrapCandidate;

    private ManageOptions(Builder b) { bootstrapCandidate = b.bootstrapCandidate; }
    public String bootstrapCandidate() { return bootstrapCandidate; }
    public static Builder builder() { return new Builder(); }

    /** Builds immutable {@link ManageOptions} values. */
    public static final class Builder {
        private String bootstrapCandidate = "";

        private Builder() {}

        public Builder bootstrapCandidate(String id) {
            bootstrapCandidate = java.util.Objects.requireNonNull(id);
            return this;
        }

        public ManageOptions build() { return new ManageOptions(this); }
    }
}
