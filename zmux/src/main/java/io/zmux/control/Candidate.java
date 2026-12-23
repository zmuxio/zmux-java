package io.zmux.control;

import io.zmux.AttachmentSpec;
import io.zmux.CarrierKind;
import io.zmux.CarrierOpener;
import io.zmux.Directions;
import io.zmux.HttpTarget;
import io.zmux.MemberSpec;
import io.zmux.PipeOptions;

import io.zmux.internal.util.Lists;
import java.util.List;
import java.util.Objects;

/**
 * A carrier registration. Identity is independent of transport kind and variant.
 *
 * <p>A {@linkplain #claimOnly(String, CarrierKind) claim-only} candidate has no opener: its members come from
 * {@link MemberClaim}s alone. Quotas list and rank it like any other, but nothing is ever started for it.
 */
public final class Candidate {
    private static final List<AttachmentSpec> DUPLEX = List.of(new AttachmentSpec(Directions.BOTH, PipeOptions.defaults()));

    private final String id;
    private final String cacheKey;
    private final CarrierKind kind;
    private final String variant;
    private final long tier;
    private final boolean standby;
    private final boolean canStart;
    private final List<AttachmentSpec> attachments;
    private final CarrierOpener opener;
    private final HttpTarget target;

    private Candidate(String id, String cacheKey, CarrierKind kind, String variant, long tier, boolean standby,
                        boolean canStart, List<AttachmentSpec> attachments, CarrierOpener opener, HttpTarget target) {
        if (Objects.requireNonNull(id).isEmpty() || Objects.requireNonNull(cacheKey).isEmpty()
                || tier < 0 || tier > io.zmux.internal.wire.VarInt.MAX) {
            throw new IllegalArgumentException("candidate has no identity or cache key");
        }
        Objects.requireNonNull(kind);
        Objects.requireNonNull(variant);
        if (opener == null && canStart) throw new IllegalArgumentException("claim-only candidate " + id + " cannot start a session");
        this.id = id;
        this.cacheKey = cacheKey;
        this.kind = kind;
        this.variant = variant;
        this.tier = tier;
        this.standby = standby;
        this.canStart = canStart;
        this.attachments = List.copyOf(opener == null && attachments.isEmpty() ? DUPLEX : attachments);
        this.opener = opener;
        this.target = target;
    }

    public String id() { return id; }
    public String cacheKey() { return cacheKey; }
    public CarrierKind kind() { return kind; }
    public String variant() { return variant; }
    public long tier() { return tier; }
    public boolean standby() { return standby; }
    public boolean canStart() { return canStart; }
    public List<AttachmentSpec> attachments() { return attachments; }
    /** The opener; empty for a claim-only candidate. */
    public java.util.Optional<CarrierOpener> opener() { return java.util.Optional.ofNullable(opener); }
    public java.util.Optional<HttpTarget> target() { return java.util.Optional.ofNullable(target); }

    @Override public boolean equals(Object other) {
        return other instanceof Candidate that && id.equals(that.id) && cacheKey.equals(that.cacheKey)
                && kind == that.kind && variant.equals(that.variant) && tier == that.tier && standby == that.standby
                && canStart == that.canStart && attachments.equals(that.attachments) && Objects.equals(opener, that.opener)
                && Objects.equals(target, that.target);
    }

    @Override public int hashCode() {
        return Objects.hash(id, cacheKey, kind, variant, tier, standby, canStart, attachments, opener, target);
    }

    List<Directions> registeredLayout() {
        return attachments.isEmpty() ? List.of(Directions.BOTH) : attachments.stream().map(AttachmentSpec::directions).collect(Lists.toList());
    }

    MemberSpec member() { return new MemberSpec(id, attachments); }

    Candidate withCacheKey(String key) {
        return new Candidate(id, key, kind, variant, tier, standby, canStart, attachments, opener, target);
    }

    SessionTarget.Preferences preferences(SessionTarget.Quota quota) {
        var found = quota == null ? null : quota.preferences().get(id);
        var defaults = new SessionTarget.PathPreference(tier, standby, 1);
        return new SessionTarget.Preferences(found == null || found.send() == null ? defaults : found.send(),
                found == null || found.receive() == null ? defaults : found.receive());
    }

    MemberSpec member(SessionTarget.Quota quota) { return member(quota, false); }

    /** The member a quota starts; {@code standby} marks every direction standby. */
    MemberSpec member(SessionTarget.Quota quota, boolean standby) {
        var prefs = standby ? preferences(quota).asStandby() : preferences(quota);
        return new MemberSpec(id, attachments.stream().map(spec -> {
            var options = spec.options().toBuilder();
            if (spec.directions().sends()) {
                var send = prefs.send();
                options.sendPriority(send.tier()).sendStandby(send.standby()).weight(send.weight());
            }
            if (spec.directions().receives()) {
                var receive = prefs.receive();
                options.receivePriority(receive.tier()).receiveStandby(receive.standby());
            }
            return new AttachmentSpec(spec.directions(), options.build());
        }).collect(Lists.toList()));
    }

    public static Builder builder(String id, CarrierKind kind, CarrierOpener opener) {
        return new Builder(id, kind, Objects.requireNonNull(opener));
    }

    /** A candidate without an opener, for connections that only the host can make. */
    public static Builder claimOnly(String id, CarrierKind kind) { return new Builder(id, kind, null).canStart(false); }

    /** Builds a candidate registration. */
    public static final class Builder {
        private final String id;
        private final CarrierKind kind;
        private final CarrierOpener opener;
        private String key, variant = "";
        private long tier;
        private HttpTarget target;
        private boolean standby, canStart = true;
        private List<AttachmentSpec> layout = DUPLEX;

        private Builder(String id, CarrierKind kind, CarrierOpener opener) {
            this.id = id;
            key = id;
            this.kind = kind;
            this.opener = opener;
        }

        public Builder cacheKey(String value) { key = value; return this; }
        public Builder variant(String value) { variant = value; return this; }
        public Builder target(HttpTarget value) { target = Objects.requireNonNull(value); return this; }
        public Builder tier(long value) { tier = value; return this; }
        public Builder standby(boolean value) { standby = value; return this; }
        public Builder canStart(boolean value) { canStart = value; return this; }
        public Builder layout(List<AttachmentSpec> value) { layout = List.copyOf(value); return this; }
        public Candidate build() { return new Candidate(id, key, kind, variant, tier, standby, canStart, layout, opener, target); }
    }
}
