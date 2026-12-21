package examples;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

final class ExamplesTest {
    @Test void multipath() throws Exception {
        verify(Multipath.class, "2 pipes" + System.lineSeparator() + "before during after");
    }

    @Test void tls() throws Exception { verify(Tls.class, "hello"); }
    @Test void datagrams() throws Exception { verify(Datagrams.class, "temperature=21"); }
    @Test void relay() throws Exception { verify(Relay.class, "service: hello"); }
    @Test void webSocket() throws Exception { verify(WebSocket.class, "hello"); }
    @Test void quic() throws Exception { verify(Quic.class, "hello"); }
    @Test void shutdown() throws Exception { verify(Shutdown.class, "drained hello"); }

    private static void verify(Class<?> example, String expected) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var process = new ProcessBuilder(java.toString(), "--enable-native-access=ALL-UNNAMED",
                "-cp", classpath, example.getName()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            assertTrue(process.waitFor(15, TimeUnit.SECONDS), () -> example.getSimpleName() + " did not exit");
            String output = new String(process.getInputStream().readAllBytes(), UTF_8);
            assertEquals(0, process.exitValue(), output);
            assertEquals(expected + System.lineSeparator(), output);
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
