package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import java.io.EOFException;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class InteropProcessTest {
    private static InteropProcess child(String mode) throws IOException {
        return new InteropProcess(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), Child.class.getName(), mode);
    }
    @Test void rejectsUnterminatedOversizedLine() throws Exception {
        try (var process = child("oversize")) {
            var failure = assertThrows(IOException.class, () -> process.expect("DONE"));
            assertTrue(failure.getMessage().contains("output failed"));
        }
    }
    @Test void aFullOutputQueueStillReportsEof() throws Exception {
        var input = new StringBuilder();
        for (int i = 0; i < 64; i++) input.append("LINE ").append(i).append('\n');
        var output = new InteropProcess.Output();
        output.read(new StringReader(input.toString()), () -> false, () -> fail("output reader failed"));
        for (int i = 0; i < 64; i++) assertEquals(Integer.toString(i), output.expect("LINE "));
        assertThrows(EOFException.class, () -> output.expect("LINE "));
    }
    @Test void interruptedCloseStillReapsChild() throws Exception {
        var process = child("wait");
        try (process) {
            process.expect("READY");
            Thread.currentThread().interrupt();
            try {
                process.close();
                assertTrue(Thread.currentThread().isInterrupted(), "interrupt must be restored");
                assertFalse(process.isAlive());
            } finally {
                boolean unused = Thread.interrupted();
            }
        }
    }
    public static final class Child {
        public static void main(String[] args) throws Exception {
            if (args[0].equals("oversize")) {
                for (int i = 0; i < 128; i++) System.out.print("x".repeat(1024));
                System.out.flush();
            } else System.out.println("READY");
            System.in.read(); // Either a byte or EOF releases the child.
        }
    }
}
