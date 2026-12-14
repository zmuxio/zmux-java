package io.zmux.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Guards the core's structural rules: it depends on nothing above it, takes no locks, touches no channels,
 * and every mutable field is private to the class that writes it.
 */
class CoreStructureTest {
    private static final Path CORE = Path.of("src/main/java/io/zmux/internal/core");
    private static final Path CORE_CLASSES = Path.of("target/classes/io/zmux/internal/core");

    /**
     * Mutable fields that may stay visible inside the package, each with the reason. Everything else that
     * changes after construction is private: other classes read it through accessors and change it through
     * the owner's methods. A private field set by its own class's transition method (a monotonic flag such as
     * {@code Pipe.InDir.end()}, {@code Pipe.OutDir.fail()}, {@code Pipe.attach()/restart()}, or the
     * {@code Stream.replayable} setter) needs no entry.
     */
    private static final Map<String, String> VISIBLE_MUTABLE = Map.ofEntries(
            Map.entry("CompactStore.Slab.count", "session loop: slab occupancy updated by CompactStore"),
            Map.entry("Datagrams.Incoming.bytes", "session loop: receive queue byte total maintained by Datagrams"),
            Map.entry("Datagrams.Incoming.stream", "session loop: destination assigned when Datagrams creates the queue"),
            Map.entry("LongRing.values", "session loop: backing array shared with the primitive ring implementations"),
            Map.entry("Pipe.OutDir.q", "session loop: quality observations shared with QualityMonitor"),
            Map.entry("Pipe.OutLane.bound", "session loop: bindings lazily allocated by Lanes and discarded on pipe reset"),
            Map.entry("Pipe.carrierMinimum", "session loop: carrier reservation installed on attachment"),
            Map.entry("Pipe.observedClass", "session loop: previous tier observation for scheduler changes"),
            Map.entry("Pipe.observedPriority", "session loop: previous tier observation for scheduler changes"),
            Map.entry("QualityEvidence.Samples.Page.expires", "session loop: sample page lifetime and append position maintained by Samples"),
            Map.entry("QualityEvidence.Samples.Page.size", "session loop: sample page lifetime and append position maintained by Samples"),
            Map.entry("RecordWriter.touched", "session loop: streams in the current batch shared with assembly"),
            Map.entry("Stream.accepted", "session loop: open and accept transitions shared with StreamTable"),
            Map.entry("Stream.cq", "session loop: intrusive membership in control and stream scheduling queues"),
            Map.entry("Stream.discarded", "session loop: receive discard and rejection transitions"),
            Map.entry("Stream.drainUnread", "session loop: receive discard and rejection transitions"),
            Map.entry("Stream.held", "any application thread publishes the latest setting by volatile write, session loop applies it"),
            Map.entry("Stream.heldWindow", "any application thread publishes the latest setting by volatile write, session loop applies it"),
            Map.entry("Stream.id", "session loop: identity assigned by the stream table before publication"),
            Map.entry("Stream.idSet", "session loop: identity assigned by the stream table before publication"),
            Map.entry("Stream.incremental", "session loop: priority updates shared with the scheduler"),
            Map.entry("Stream.keepDatagrams", "session loop: receive queue lifetime after stream termination"),
            Map.entry("Stream.offered", "session loop: open and accept transitions shared with StreamTable"),
            Map.entry("Stream.openWant", "session loop: open and accept transitions shared with StreamTable"),
            Map.entry("Stream.opened", "session loop: open and accept transitions shared with StreamTable"),
            Map.entry("Stream.pinned", "session loop: StreamTable pins the allocated ID before scheduling the open"),
            Map.entry("Stream.pre", "session loop: preamble shared by stream setup and framing"),
            Map.entry("Stream.prioApplied", "session loop: priority updates shared with the scheduler"),
            Map.entry("Stream.prioSeqApplied", "session loop: priority updates shared with the scheduler"),
            Map.entry("Stream.releasedRecv", "session loop: per-direction terminal accounting"),
            Map.entry("Stream.releasedSend", "session loop: per-direction terminal accounting"),
            Map.entry("Stream.sch", "session loop: intrusive membership in control and stream scheduling queues"),
            Map.entry("Stream.stackReject", "session loop: receive discard and rejection transitions"),
            Map.entry("Stream.urgency", "session loop: priority updates shared with the scheduler"),
            Map.entry("StreamSend.SendPart.refill", "session loop: send refill evidence shared with path metrics"),
            Map.entry("Waiter.list", "intrusive membership: written only by WaitList"),
            Map.entry("Waiter.next", "intrusive link: written only by WaitList (O(1) withdrawal)"),
            Map.entry("Waiter.prev", "intrusive link: written only by WaitList (O(1) withdrawal)"),
            Map.entry("Waiter.queued", "intrusive: set and cleared by Outbox when it queues and delivers the waiter"),
            Map.entry("Waiter.retrying", "session loop: waiter retry state across outbox callbacks"),
            Map.entry("WriteHandoff.abandons", "session loop: record evidence transferred from assembly to dispatch"),
            Map.entry("WriteHandoff.descs", "session loop: record evidence transferred from assembly to dispatch"));
    // Immutable protocol observations and send options have one representation shared with the API.
    private static final java.util.Set<String> CORE_VALUES = java.util.Set.of(
            "CapacityLimits", "CapacitySnapshot", "Directions", "MemberId", "DatagramSendOptions", "DatagramSendOptions.Carriage", "Direction", "DirectionHealth",
            "DirectionHealth.ProofKind", "DirectionHealth.Reason", "DirectionHealth.State", "JoinTimeoutException", "PipeHealth",
            "PeerReceiveQuality", "PipeHealthChange", "PipeId", "QualityReference", "SessionTarget");

    // Existing qualified dependencies outside the shared protocol value imports.
    private static final java.util.Set<String> QUALIFIED_CORE_VALUES = java.util.Set.of(
            "CarrierKind", "DatagramCopyPolicy", "Liveness", "PipeGoneException", "PipeState", "PipeStats",
            "SessionTarget", "StreamStats", "ZmuxConfig");
    private static final Pattern PUBLIC_TYPE = Pattern.compile("\\bio\\.zmux\\.([A-Z](?:[A-Za-z0-9_]|\\.[A-Z])*+)");
    private static final Pattern FORBIDDEN = Pattern.compile(
            "\\bio\\.zmux\\.internal\\.(loop|runtime|host|transport|listener)\\b"
                    + "|java\\.nio\\.channels|java\\.util\\.concurrent\\.locks|\\bsynchronized\\b|\\bnew Thread\\b");

    private static boolean forbiddenDependency(String line) {
        if (FORBIDDEN.matcher(line).find()) return true;
        return PUBLIC_TYPE.matcher(line).results().anyMatch(match -> {
            String type = match.group(1);
            if (line.startsWith("import ")) return !CORE_VALUES.contains(type);
            int nested = type.indexOf('.');
            String owner = nested < 0 ? type : type.substring(0, nested);
            return !CORE_VALUES.contains(owner) && !QUALIFIED_CORE_VALUES.contains(owner);
        });
    }

    @Test
    void rejectsFullyQualifiedUpwardDependencies() {
        assertTrue(forbiddenDependency("return new io.zmux.DatagramPathFeedback("));
        assertTrue(forbiddenDependency("io.zmux.internal.runtime.Owner owner;"));
    }

    @Test
    void coreHasNoUpwardDependencyLockOrChannel() throws IOException {
        List<String> bad = new ArrayList<>();
        try (Stream<Path> files = Files.list(CORE)) {
            for (Path f : files.filter(p -> p.toString().endsWith(".java")).sorted().toList()) {
                List<String> lines = Files.readAllLines(f);
                for (int i = 0; i < lines.size(); i++) {
                    String l = lines.get(i).strip();
                    if (l.startsWith("*") || l.startsWith("//") || l.startsWith("/*")) continue;
                    if (forbiddenDependency(l)) bad.add(f.getFileName() + ":" + (i + 1) + ": " + l);
                }
            }
        }
        assertEquals(List.of(), bad);
    }

    @Test
    void mutableFieldsArePrivateToTheirWriter() throws Exception {
        Map<String, String> visible = new TreeMap<>();
        try (Stream<Path> files = Files.list(CORE_CLASSES)) {
            for (Path f : files.filter(p -> p.toString().endsWith(".class")).sorted().toList()) {
                String name = f.getFileName().toString().replace(".class", "");
                Class<?> c = Class.forName("io.zmux.internal.core." + name, false, getClass().getClassLoader());
                if (c.isSynthetic() || c.isAnonymousClass()) continue;
                for (Field fd : c.getDeclaredFields()) {
                    int m = fd.getModifiers();
                    if (fd.isSynthetic() || Modifier.isStatic(m) || Modifier.isFinal(m) || Modifier.isPrivate(m)) continue;
                    visible.put(name.replace('$', '.') + "." + fd.getName(), fd.getType().getSimpleName());
                }
            }
        }
        assertEquals(new TreeMap<>(VISIBLE_MUTABLE).keySet(), visible.keySet(),
                "non-private mutable fields must be listed with a reason (and listed ones must still exist)");
    }
}
