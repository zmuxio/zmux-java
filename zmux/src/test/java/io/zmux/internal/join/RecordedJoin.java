package io.zmux.internal.join;

import io.zmux.internal.wire.TransportParams;
import io.zmux.seal.SecureCarrierException;
import java.util.HashSet;
import java.util.Set;

/** Reads every payload type, including unknown optional items, from a recorded controller Join. */
public final class RecordedJoin {
    private RecordedJoin() {}

    public static Set<Long> payloadTypes(byte[] wire, TransportParams client, TransportParams peer, byte[] exporter)
            throws SecureCarrierException {
        Hello hello = Hello.parse(wire, 0, wire.length, Framing.STREAM);
        byte[] secret = Kdf.sessionSecret(client.sessionNonce, peer.sessionNonce, exporter, new byte[0]);
        byte[] crypto = SessionCrypto.session(client.sessionCrypto, peer.sessionCrypto);
        var schedule = new Schedule(hello.suite(), hello.mode(), Framing.STREAM,
                Kdf.joinPsk(hello.suite(), secret, true, crypto));
        schedule.ri = hello.r();
        schedule.begin(hello.clear(), new byte[0]);
        var types = new HashSet<Long>();
        Tlv.parse(schedule.open1(schedule.k0, hello.ciphertext()), (type, value) -> types.add(type));
        return types;
    }
}
