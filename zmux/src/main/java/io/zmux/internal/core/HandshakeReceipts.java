package io.zmux.internal.core;

import io.zmux.carrier.HandshakeCost;
import io.zmux.internal.join.Sealer;
import io.zmux.internal.util.Seq;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;

/** The written messages of the handshakes run on a carrier before its session, each once, in the order they were dispatched. */
public final class HandshakeReceipts implements HandshakeCost {
    public static final HandshakeReceipts NONE = new HandshakeReceipts(List.of());

    /**
     * One written message.
     *
     * @param dispatchNanoTime when it was handed to the carrier, on the System.nanoTime clock
     * @param ordinaryBytes its encoded length without the padding; what the carrier adds to a write is not in it
     * @param extraBytes its padding
     * @param allowance the most padding the message was allowed
     * @param delayNanos how long shaping held it
     * @param payment what the padding paid; null without any
     */
    public record Message(long dispatchNanoTime, long ordinaryBytes, int extraBytes, int allowance, long delayNanos, ShapingReceipt payment) {
        public Message {
            if (ordinaryBytes < 0 || extraBytes < 0 || delayNanos < 0 || extraBytes > allowance || allowance > Sealer.MESSAGE_FLOOR
                    || (extraBytes == 0) != (payment == null)) {
                throw new IllegalArgumentException("invalid handshake receipt");
            }
        }
    }

    private final List<Message> messages;

    private HandshakeReceipts(List<Message> messages) { this.messages = messages; }

    public static HandshakeReceipts of(List<Message> messages) {
        if (messages.isEmpty()) return NONE;
        var once = Collections.newSetFromMap(new IdentityHashMap<Message, Boolean>(messages.size()));
        var ordered = new ArrayList<Message>(messages.size());
        for (Message message : messages) if (once.add(message)) ordered.add(message);
        long origin = Seq.first(ordered).dispatchNanoTime();
        ordered.sort(java.util.Comparator.comparingLong(message -> message.dispatchNanoTime() - origin));
        return new HandshakeReceipts(Collections.unmodifiableList(ordered));
    }

    /** The receipts behind a carrier's cost. */
    public static HandshakeReceipts of(HandshakeCost cost) {
        return switch (cost) {
            case HandshakeReceipts receipts -> receipts;
        };
    }

    /** The messages of both; one that both hold, as two views of one carrier do, counts once. */
    public static HandshakeReceipts join(HandshakeCost first, HandshakeCost second) {
        var a = of(first);
        var b = of(second);
        if (a == b || b.messages.isEmpty()) return a;
        if (a.messages.isEmpty()) return b;
        var all = new ArrayList<>(a.messages);
        all.addAll(b.messages);
        return of(all);
    }

    public List<Message> messages() { return messages; }
}
