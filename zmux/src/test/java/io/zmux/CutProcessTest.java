package io.zmux;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

import java.io.File;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

@EnabledOnOs(OS.LINUX)
@Timeout(60)
class CutProcessTest {
    @Test void killedDuringEcho() throws Exception { interrupt(false); }
    @Test void stoppedDuringEcho() throws Exception { interrupt(true); }

    private static void interrupt(boolean stop) throws Exception {
        String launcher = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = String.join(File.pathSeparator, System.getProperty("java.class.path"), System.getProperty("jdk.module.path", ""));
        Process peer = new ProcessBuilder(launcher, "-cp", cp, InteropPeer.class.getName(), "server")
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        var loops = EventLoops.create(1);
        try (loops; var output = peer.inputReader(US_ASCII)) {
            String line = output.readLine();
            assertNotNull(line);
            assertTrue(line.startsWith("LISTEN "));
            int separator = line.lastIndexOf(':');
            var address = new InetSocketAddress(line.substring(7, separator), Integer.parseInt(line.substring(separator + 1)));
            var cfg = ZmuxConfig.builder().runtime(RuntimeConfig.builder().eventLoops(loops).build())
                    .timeouts(Timeouts.builder().maxIdleTimeout(Duration.ofSeconds(1)).build()).build();
            try (var session = Zmux.start(Zmux.dial(address), Role.CLIENT, cfg);
                 var stream = session.openBi(Preamble.builder().openInfo("echo".getBytes(US_ASCII)).build())) {
                stream.write(new byte[] {7});
                var echo = ByteBuffer.allocate(1);
                assertEquals(1, stream.read(echo));
                assertEquals(7, echo.get(0));
                var accept = session.acceptUniAsync();
                if (stop) {
                    Process signal = new ProcessBuilder("kill", "-STOP", Long.toString(peer.pid())).start();
                    assertEquals(0, signal.waitFor());
                } else {
                    peer.destroyForcibly();
                }
                var error = session.awaitClosed(Duration.ofSeconds(15));
                if (stop) assertEquals(new SessionError.IdleTimeout(false), error);
                else assertInstanceOf(SessionError.PipesLost.class, error);
                assertInstanceOf(SessionClosedException.class,
                        assertThrows(ExecutionException.class, () -> accept.get(5, TimeUnit.SECONDS)).getCause());
                assertThrows(SessionClosedException.class, () -> stream.read(echo.clear()));
                var stats = session.stats();
                assertEquals(0, stats.streamsActive() | stats.recvBuffered() | stats.sendBuffered() | stats.retained());
            }
        } finally {
            assertTrue(peer.destroyForcibly().waitFor(10, TimeUnit.SECONDS));
        }
        assertEquals(0, loops.liveThreads());
        assertEquals(0, loops.outstandingBuffers());
    }
}
