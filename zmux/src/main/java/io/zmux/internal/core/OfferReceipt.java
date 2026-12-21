package io.zmux.internal.core;

/**
 * What a carrier already bears of the session that adopts it: its parameters record. The record holds the first
 * positions of pipe 0 whatever wrote it; only a record the listener wrote itself has payments of its own, as a secure
 * handshake's message pays for what it carries.
 *
 * @param positions the position bytes the record holds
 * @param records the records written
 * @param earned the own bytes the writer proved, without padding
 * @param ordinary the bytes at the carrier without padding
 * @param extra the padding bytes
 * @param clipped the padding the record asked for and its charge did not admit
 * @param payment what the padding paid; null without any
 * @param dispatchedAt the clock time of the write
 * @param delay how long shaping held the write, in nanoseconds
 */
public record OfferReceipt(long positions, long records, long earned, long ordinary, int extra, long clipped, ShapingReceipt payment,
                           long dispatchedAt, long delay) {
    /** The carrier bears nothing yet: the session writes its parameters itself. */
    public static final OfferReceipt NONE = new OfferReceipt(0, 0, 0, 0, 0, 0, null, Time.NEVER, 0);

    public OfferReceipt {
        if ((extra == 0) != (payment == null)) throw new IllegalArgumentException("parameters padding without its payment");
    }

    /** Parameters of size bytes, without their Size, that a handshake message carried and paid for. */
    public static OfferReceipt carried(int size) {
        return new OfferReceipt(Batch.positionBytes(size), 1, 0, 0, 0, 0, null, Time.NEVER, 0);
    }

    /** Whether the accounts of the session have something to take over besides the ordinary bytes. */
    boolean shaped() { return extra != 0 || clipped != 0 || delay != 0; }
}
