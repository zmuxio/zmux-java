package io.zmux.seal;

import static io.zmux.internal.join.Framing.STREAM;
import static io.zmux.internal.join.VectorFiles.*;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.join.Frames;
import io.zmux.internal.join.Hello;
import io.zmux.internal.join.Suite;
import io.zmux.internal.join.VectorFiles;
import org.junit.jupiter.api.Test;

/** No prefix ending inside a sealed flight may be dispatched as a complete handshake unit. */
public class CutSealedTest {
    CutSealedTest() {}
    public static io.zmux.ZmuxFuture<io.zmux.carrier.PipeIo> establish(
            io.zmux.carrier.PipeIo pipe, ClientConfig config, io.zmux.ClockDomain clock) {
        return Seal.establish(pipe, config, clock);
    }

    private interface Decoder {
        int consumed(byte[] data, int length) throws SecureCarrierException;
    }

    private static int frame(byte[] data, int length) throws SecureCarrierException {
        return Frames.cut(data, 0, length, STREAM).consumed();
    }

    private static int check(String name, int step, byte[] data, Decoder decoder) throws Exception {
        assertTrue(data.length > 0);
        assertEquals(data.length, decoder.consumed(data, data.length));
        for (int n = 0; n < data.length; n++) {
            try {
                decoder.consumed(data, n);
            } catch (SecureCarrierException e) {
                if (e.kind() == SecureCarrierException.Kind.INCOMPLETE && e.need() > n && e.need() <= data.length) continue;
                throw new AssertionError("Java " + name + " flight=" + step + " from=" + step % 2 + " EOF byte=" + n, e);
            }
            fail("Java " + name + " flight=" + step + " from=" + step % 2 + " premature delivery at EOF byte=" + n);
        }
        return data.length;
    }

    @Test void establish() throws Exception {
        int count = 0;
        int flights = 0;
        for (var v : VectorFiles.list("handshake.json")) {
            if (num(v, "mode") != 0) continue;
            int step = 0;
            for (var message : items(v, "messages")) {
                Decoder decoder = step == 0 ? (b, n) -> EstablishHello.parseExact(b, 0, n, STREAM).consumed()
                        : CutSealedTest::frame;
                count += check(str(v, "name"), step, hex(message, "wire_stream"), decoder);
                flights++;
                step++;
            }
        }
        assertTrue(flights > 0);
        System.out.printf("Java sealed Establish flights=%d prefixes=%d%n", flights, count);
    }

    @Test void join() throws Exception {
        int count = 0;
        int flights = 0;
        for (var v : VectorFiles.list("join.json")) {
            if (num(v, "mode") != 0) continue;
            String name = str(v, "name");
            var suite = Suite.lookup(num(v, "suite"));
            count += check(name, 0, hex(v, "hello_stream"), (b, n) -> Hello.parseExact(b, 0, n, STREAM).consumed());
            count += check(name, 1, hex(v, "reply_stream"), (b, n) -> Frames.cutReply(b, 0, n, STREAM, suite).consumed());
            count += check(name, 2, hex(v, "confirm_stream"), CutSealedTest::frame);
            flights += 3;
        }
        assertTrue(flights > 0);
        System.out.printf("Java sealed Join flights=%d prefixes=%d%n", flights, count);
    }
}
