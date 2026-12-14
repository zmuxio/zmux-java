package io.zmux.internal.core;

import static io.zmux.internal.core.TraceFrames.getU;
import static io.zmux.internal.core.TraceFrames.list;
import static io.zmux.internal.core.TraceFrames.map;
import static org.junit.jupiter.api.Assertions.*;

import io.zmux.internal.buffer.ReadBuf;
import io.zmux.internal.memory.MemoryBudget;
import io.zmux.testutil.HostContractFixtures;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

final class WriteAdmissionContractTest {
    @TestFactory java.util.stream.Stream<DynamicTest> cases() throws Exception {
        return HostContractFixtures.cases("write-admission", WriteAdmissionContractTest::execute, Map.of());
    }

    static void execute(Map<String, Object> test) throws Exception {
        var f = new Fixture(map(test.get("setup")));
        try {
            for (Object step : list(test.get("steps"))) f.step(map(step));
        } finally {
            f.close();
        }
    }

    private static final class Fixture {
        private final MemoryBudget budget = new MemoryBudget(Long.MAX_VALUE, null);
        private final Session session = new Session(CoreConfig.builder().budget(budget).build(), 0);
        private final Stream stream = new Stream(true, true);
        private final StreamSend send = session.sending();
        private final Map<String, Map<String, Object>> results = new HashMap<>();
        private final ReadBuf root;
        private final SendBacking backing;
        private final long baseline, rootCharges;
        private long held;
        private int pending;
        private long calls;
        private String waiter;
        private int waiting;
        private final boolean handoff;
        private boolean ready;

        Fixture(Map<String, Object> setup) throws Exception {
            handoff = "python".equals(setup.get("binding"));
            assertEquals(handoff, setup.containsKey("binding"));
            int block = setup.containsKey("copy_block_bytes") ? size(setup, "copy_block_bytes") : SendBacking.BLOCK_BYTES;
            int descriptor = size(setup, "descriptor_bytes");
            backing = new SendBacking(session.conn, session.conn.receiveAccount(), 0,
                    new SendBacking.Layout(block, block, descriptor));
            stream.snd.backing(backing);
            int tail = size(setup, "tail_bytes");
            if (tail > 0) {
                int used = block - tail;
                assertEquals(used, send.write(stream, ByteBuffer.allocate(used), false));
                send.dataWritten(stream, used, false);
            }
            int capacity = size(setup, "funded_capacity_bytes");
            long before = budget.used();
            root = capacity == 0 ? null : new ReadBuf(ByteBuffer.allocate(capacity), null);
            if (root != null) assertTrue(root.cover(backing));
            rootCharges = capacity == 0 ? 0 : (budget.used() - before) / capacity;
            held = getU(setup, "releasable_hold_bytes");
            if (held > 0) assertTrue(budget.tryCharge(held));
            baseline = budget.used();
            if (setup.containsKey("free_bytes")) budget.limit(baseline + getU(setup, "free_bytes"));
        }

        private static int size(Map<String, Object> args, String key) {
            return Math.toIntExact(getU(args, key));
        }

        private void shared(String id, int bytes) throws Exception {
            int n = send.writeChunk(stream, root.data().slice(0, bytes), root, false);
            results.put(id, Map.of("written", (long) n, "pending", n == 0));
            if (n == 0) {
                waiter = id;
                waiting = bytes;
                backing.waitForBacking(backing.minimum(root), () -> ready = true);
            }
        }

        private int reserve(int max, int min) {
            calls++;
            return send.reservePrefix(stream, max, min, stream.snd.q().tailRoom(), null);
        }

        private void commit(int bytes, boolean release) {
            stream.snd.q().writeGranted(ByteBuffer.allocate(bytes), bytes);
            pending -= bytes;
            send.settle(stream, bytes, release ? pending : 0, true);
            if (release && stream.snd.q().tailRoom() > 0) {
                assertTrue(send.writable(stream, stream.snd.q().tailRoom()) >= stream.snd.q().tailRoom());
            }
            if (release) pending = 0;
        }

        void step(Map<String, Object> step) throws Exception {
            String target = (String) step.get("target");
            if ("expect".equals(step.get("op"))) {
                var expected = new HashMap<>(map(step.get("values")));
                if (handoff && "memory".equals(target)) {
                    // Java holds one grant through both Python handoff cuts. Fold only the
                    // expected fields, and compare the actual core ledger without adjustment.
                    long outstanding = (long) expected.get("reserved_uncommitted")
                            + (long) expected.remove("asyncio_queued") + (long) expected.remove("asyncio_flushing");
                    expected.put("reserved_uncommitted", outstanding);
                }
                expected.forEach((key, value) -> assertEquals(value, observed(target, key), target + "." + key));
                return;
            }
            var args = step.containsKey("args") ? map(step.get("args")) : Map.<String, Object>of();
            String id = (String) args.get("id");
            int bytes = size(args, "bytes");
            switch ((String) step.get("action")) {
                case "wait_writable" -> results.put(id, Map.of("room", send.writable(stream, stream.snd.q().tailRoom())));
                case "try_write_copy" -> results.put(id, Map.of("written", (long) send.write(stream, ByteBuffer.allocate(bytes), false)));
                case "write_shared" -> shared(id, bytes);
                case "release_hold" -> { held -= bytes; budget.release(bytes); }
                case "quiesce" -> {
                    if (ready) {
                        ready = false;
                        shared(waiter, waiting);
                    }
                }
                case "reserve_prefix" -> {
                    assertEquals("copy", args.get("input"));
                    long before = calls;
                    pending = reserve(size(args, "max"), size(args, "min"));
                    results.put(id, Map.of("core_calls", calls - before, "length", (long) pending,
                            "outcome", pending == 0 ? "temporarily_short" : "granted"));
                }
                case "commit" -> commit(bytes, Boolean.TRUE.equals(args.get("release_suffix")));
                case "start_write" -> pending = reserve(bytes, bytes);
                case "accept", "start_flush" -> { /* No transfer of the Java grant. */ }
                case "admit_prefix" -> commit(Math.min(size(args, "max"), pending), false);
                case "resume_flush" -> commit(pending, false);
                default -> throw new IllegalArgumentException(step.toString());
            }
        }

        private Object observed(String target, String key) {
            if (results.containsKey(target)) return results.get(target).get(key);
            var memory = session.conn.receiveAccount().snapshot();
            return switch (key) {
                case "reserved_uncommitted" -> memory.reservedUncommitted();
                case "send_buffered" -> memory.sendBuffered();
                case "direction_held" -> stream.snd.heldBytes();
                case "session_held" -> session.conn.sendHeld();
                case "committed_delta" -> budget.used() - baseline;
                case "root_charges" -> rootCharges;
                case "bytes_written" -> stream.snd.queueEnd();
                default -> throw new IllegalArgumentException(key);
            };
        }

        void close() {
            backing.cancelWait();
            backing.refundBlocks();
            stream.snd.dropQueue();
            if (root != null) root.unref();
            if (held > 0) budget.release(held);
            session.finishUnstarted();
            assertEquals(0, budget.used());
        }
    }
}
