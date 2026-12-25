package io.zmux;

import static org.junit.jupiter.api.Assertions.*;

import io.zmux.carrier.Framing;
import io.zmux.carrier.MemoryPipe;
import io.zmux.carrier.PipeIo;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

/** The error of a carrier stays the cause of what the application gets for its pipe. */
@Timeout(60)
class CarrierErrorTest {
    private static final java.time.Duration WAIT = java.time.Duration.ofSeconds(20);
    private final IOException lost = new IOException("text of the carrier");

    private void checkGone(Throwable error) {
        assertEquals(PipeGoneException.class, error.getClass());
        assertSame(lost, error.getCause());
        assertFalse(error.getMessage().contains(lost.getMessage()), error.getMessage());
    }

    @Test void aJoinLostBeforeItsReplyKeepsTheError() throws Exception {
        try (var loops = EventLoops.create(2); var workers = Executors.newVirtualThreadPerTaskExecutor();
             var f = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var hello = TakeoverTest.reading(pair[1]);
            var adding = workers.submit(() -> f.client.addPipe(pair[0], PipeOptions.defaults()));
            assertNotNull(hello.poll(20, TimeUnit.SECONDS));
            pair[1].writer().abort(lost);
            checkGone(assertThrows(ExecutionException.class, () -> adding.get(20, TimeUnit.SECONDS)).getCause());
            pair[1].reader().close();
        }
    }

    @Test void aJoinLostBeforeItSettlesKeepsTheError() throws Exception {
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            var deliver = new CompletableFuture<Runnable>();
            var confirm = new SessionTestSupport.LateConfirm(pair[0].writer(), deliver::complete);
            f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
            var pipe = f.client.addPipe(PipeIo.of(pair[0].reader(), confirm), PipeOptions.builder().returnOnReply(true).build());
            var waiting = pipe.waitAttached();
            var late = deliver.get(20, TimeUnit.SECONDS);
            pair[1].writer().abort(lost);
            late.run();
            checkGone(assertThrows(ExecutionException.class, () -> waiting.get(20, TimeUnit.SECONDS)).getCause());
            pipe.awaitClosed(WAIT);
            checkGone(assertThrows(PipeGoneException.class, pipe::held));
        }
    }

    @Test void aPipeLostLaterKeepsTheErrorOnEveryHandle() throws Exception {
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
            var pipe = f.client.addPipe(pair[0], PipeOptions.defaults());
            var other = f.client.pipe(pipe.id().value());
            pair[1].writer().abort(lost);
            pipe.awaitClosed(WAIT);
            for (var handle : java.util.List.of(pipe, other)) {
                for (Executable call : java.util.List.<Executable>of(handle::held, handle::revalidate, () -> handle.awaitHeld(WAIT),
                        () -> handle.update(PipeUpdate.builder().weight(2).build()))) {
                    checkGone(assertThrows(PipeGoneException.class, call));
                }
            }
        }
    }

    /** What this endpoint ends has no error of a carrier, and a handle made before the abort reports it as well. */
    @Test void anAbortedPipeHasNoCause() throws Exception {
        try (var loops = EventLoops.create(2); var f = new SessionTestSupport.Fixture(SessionTestSupport.config(loops, 4))) {
            var pair = MemoryPipe.pair(Framing.BYTE_STREAM);
            f.listener.adapter().handle(pair[1], JoinHint.inBand(null));
            var pipe = f.client.addPipe(pair[0], PipeOptions.defaults());
            var other = f.client.pipe(pipe.id().value());
            pipe.abort();
            pipe.awaitClosed(WAIT);
            for (var handle : java.util.List.of(pipe, other)) {
                assertNull(assertThrows(PipeAbortedException.class, handle::held).getCause());
            }
        }
    }
}
