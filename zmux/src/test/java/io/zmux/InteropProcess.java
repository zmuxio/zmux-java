package io.zmux;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Bounded, owned child process for explicitly selected interop tests. */
final class InteropProcess implements AutoCloseable {
    private final Process process;
    private final Output output = new Output();
    private final Thread reader;
    private volatile boolean closing;
    static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank() || !Files.isExecutable(Path.of(value)))
            throw new IllegalStateException(name + " must name a built executable (no skipped interop cases)");
        return value;
    }
    InteropProcess(String executable, String... arguments) throws IOException {
        var command = new ArrayList<String>(); command.add(executable); command.addAll(List.of(arguments));
        process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        reader = Thread.ofVirtual().name("interop-output").start(() ->
                output.read(process.inputReader(StandardCharsets.UTF_8), () -> closing, process::destroyForcibly));
    }

    /** The bounded stdout stream, with one queue slot reserved for EOF. */
    static final class Output {
        private static final String EOF = "\u0000";
        private final BlockingQueue<String> lines = new ArrayBlockingQueue<>(65);
        private final AtomicReference<IOException> failure = new AtomicReference<>();

        void read(Reader input, java.util.function.BooleanSupplier closing, Runnable failed) {
            try (input) {
                var line = new StringBuilder();
                for (int ch; (ch = input.read()) != -1;) {
                    if (ch == '\n') {
                        enqueue(line.toString());
                        line.setLength(0);
                    } else {
                        if (line.length() == 65536) throw new IOException("peer output line exceeded its bound");
                        line.append((char) ch);
                    }
                }
                if (!line.isEmpty()) enqueue(line.toString());
            } catch (IOException error) {
                if (!closing.getAsBoolean()) {
                    failure.set(error);
                    failed.run();
                }
            } finally {
                lines.add(EOF);
            }
        }

        private void enqueue(String line) throws IOException {
            // The reader is the only producer; consumers can only increase the available space.
            if (lines.remainingCapacity() <= 1) throw new IOException("peer output queue exceeded its bound");
            lines.add(line);
        }

        void checkFailure() throws IOException {
            IOException error = failure.get();
            if (error != null) throw new IOException("peer output failed", error);
        }

        String expect(String prefix) throws IOException, InterruptedException {
            for (int skipped = 0; skipped < 2; skipped++) {
                String line = lines.poll(15, TimeUnit.SECONDS);
                checkFailure();
                if (line == null) throw new IOException("timed out waiting for " + prefix);
                if (line.equals(EOF)) throw new EOFException("peer ended before " + prefix);
                if (prefix.stripTrailing().equals("CLOSED") && line.startsWith("RTT ")) continue;
                if (!line.startsWith(prefix)) throw new IOException("expected " + prefix + ", got " + line);
                return line.substring(prefix.length()).trim();
            }
            throw new IOException("no " + prefix);
        }
    }

    String expect(String prefix) throws IOException, InterruptedException { return output.expect(prefix); }

    void awaitExit() throws Exception {
        if (!process.waitFor(5, TimeUnit.SECONDS)) throw new IOException("peer did not exit");
        if (process.exitValue() != 0) throw new IOException("peer exit code " + process.exitValue());
        reader.join(2000);
        if (reader.isAlive()) throw new IOException("peer output reader did not terminate");
        output.checkFailure();
    }
    boolean isAlive() { return process.isAlive(); }

    @Override public void close() throws IOException {
        closing = true;
        boolean interrupted = Thread.interrupted();
        IOException error = null;
        try {
            for (int attempt = 0; attempt < 2 && process.isAlive(); attempt++) {
                boolean force = attempt != 0;
                if (force) process.destroyForcibly();
                else process.destroy();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(force ? 3 : 2);
                while (process.isAlive() && System.nanoTime() < deadline) {
                    try { process.waitFor(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS); }
                    catch (InterruptedException ignored) { interrupted = true; }
                }
            }
            if (process.isAlive()) error = new IOException("peer did not terminate");
        } finally {
            try { process.getInputStream().close(); }
            catch (IOException closeError) { if (error == null) error = closeError; else error.addSuppressed(closeError); }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (reader.isAlive() && System.nanoTime() < deadline) {
                try { reader.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()))); }
                catch (InterruptedException ignored) { interrupted = true; }
            }
            if (reader.isAlive()) {
                var readerError = new IOException("peer output reader did not terminate");
                if (error == null) error = readerError; else error.addSuppressed(readerError);
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
        if (error != null) throw error;
    }
}
