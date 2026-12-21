package io.zmux.helper;

import java.util.Objects;

/**
 * A cumulative completion snapshot of one splice direction ({@link SpliceOptions.Builder#progress}):
 * the same units as {@link SpliceDirection#bytes()} and {@link SpliceDirection#datagramBytes()},
 * counted when the target accepts the bytes or the datagram. Both values only grow; the one
 * notification with {@code last} set carries the direction's final result values.
 *
 * @param direction the direction counted
 * @param bytes reliable payload completed: stream bytes in a byte splice, the Value of capsules
 *     other than DATAGRAM in a packet splice; never a capsule header
 * @param datagramBytes payload of completed datagrams, also of those carried as DATAGRAM capsules
 * @param last whether this is the direction's final notification
 */
public record SpliceProgress(SpliceUnit.Direction direction, long bytes, long datagramBytes, boolean last) {
    public SpliceProgress {
        Objects.requireNonNull(direction);
        if (bytes < 0 || datagramBytes < 0) throw new IllegalArgumentException("negative progress");
    }
}
