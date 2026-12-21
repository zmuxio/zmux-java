package io.zmux;

/** No stream credit now (tryOpenBi). */
public final class StreamLimitException extends StreamException {
    public StreamLimitException() {
        super("stream limit reached", -1);
    }
}
