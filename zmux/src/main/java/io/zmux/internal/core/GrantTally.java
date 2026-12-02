package io.zmux.internal.core;

import io.zmux.shaping.GrantStats;

final class GrantTally {
    private long granted, used, expired, ongoing;

    void grant(long bytes) { granted = WireMeter.addSat(granted, bytes); }
    void expire(long bytes) { expired = WireMeter.addSat(expired, bytes); }

    void prove(long fromGrants, long fromWindow) {
        used = WireMeter.addSat(used, fromGrants);
        ongoing = WireMeter.addSat(ongoing, fromWindow);
    }

    GrantStats snapshot() { return new GrantStats(granted, used, expired, ongoing); }
}
