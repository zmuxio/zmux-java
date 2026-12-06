package io.zmux;

import io.zmux.internal.core.CarrierAdmission;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The parameters record a listener that takes new sessions writes on every new bidirectional
 * carrier before it is classified (SPEC.md Section 13.2 rule 7): the one record a refused or
 * unanswered Join may still read.
 */
final class LeadingParameters {
    private LeadingParameters() {}

    /** Reads exactly the leading parameters record from ch, which must start with one. */
    static void skip(ReadableByteChannel ch) throws IOException {
        ByteBuffer b = ByteBuffer.allocate(4096);
        while (true) {
            var cl = CarrierAdmission.classify(b, 0, b.position(), 65535);
            if (cl.kind() == CarrierAdmission.Kind.SESSION && cl.firstRecordLength() > 0) {
                assertEquals(cl.firstRecordLength(), b.position(), "nothing beyond the parameters record");
                return;
            }
            if (cl.kind() != CarrierAdmission.Kind.MORE && cl.kind() != CarrierAdmission.Kind.SESSION) {
                throw new AssertionError("no leading parameters record");
            }
            ByteBuffer one = b.slice(b.position(), 1); // one byte at a time: nothing past the record is taken
            if (ch.read(one) < 0) throw new AssertionError("ended within the leading parameters record");
            b.position(b.position() + 1);
        }
    }

    /** Whether the written bytes are the listener's parameters record, on either framing. */
    static boolean isParameters(java.nio.ByteBuffer all, io.zmux.carrier.Framing framing) {
        if (framing == io.zmux.carrier.Framing.MESSAGES) {
            byte[] prefix = io.zmux.internal.wire.Records.transportParametersPrefix();
            if (all.remaining() < prefix.length) return false;
            for (int i = 0; i < prefix.length; i++) if (all.get(all.position() + i) != prefix[i]) return false;
            return true;
        }
        var cl = CarrierAdmission.classify(all, all.position(), all.limit(), 65535);
        return cl.kind() == CarrierAdmission.Kind.SESSION && cl.firstRecordLength() > 0;
    }

    /** The bytes of b[0, n) after at most one leading parameters record. */
    static int after(byte[] b, int n) {
        var cl = CarrierAdmission.classify(ByteBuffer.wrap(b), 0, n, 65535);
        return cl.kind() == CarrierAdmission.Kind.SESSION && cl.firstRecordLength() > 0 ? n - cl.firstRecordLength() : n;
    }
}
