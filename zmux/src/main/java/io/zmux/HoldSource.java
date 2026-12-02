package io.zmux;

/** The endpoint whose hold keeps an attachment from serving session traffic. */
public enum HoldSource {
    LOCAL, PEER;

    static java.util.EnumSet<HoldSource> sources(boolean local, boolean peer) {
        var sources = java.util.EnumSet.noneOf(HoldSource.class);
        if (local) sources.add(LOCAL);
        if (peer) sources.add(PEER);
        return sources;
    }
}
