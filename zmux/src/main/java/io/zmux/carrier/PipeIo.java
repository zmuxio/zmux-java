package io.zmux.carrier;

import io.zmux.CarrierKind;
import io.zmux.RecordMode;
import io.zmux.internal.join.RecordProtection;
import io.zmux.internal.spi.CarrierBudget;
import io.zmux.internal.loop.PipeIoAccess;
import io.zmux.internal.wire.VarInt;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/**
 * A pipe input: at most one receiving and one sending half (at least one), owned by zmux and closed under the {@link PipeWriter} linger contract, with
 * optional properties of the carrier. Immutable: each {@code with} method returns a new input.
 *
 * <p>{@link #framing()} says how records travel on the carrier. {@link #label()} is a name for statistics and logs,
 * or null. {@link #carrierConn()} is the identity of the multi-stream connection the pipe is a stream of (compared
 * by identity), or null; an adapter that wraps another pipe input keeps it. {@link #carrier()} is the kind of
 * carrier the pipe runs over, or null (raw TCP or TLS, or unknown); the pipe's events, statistics and
 * {@link io.zmux.shaping.ShapedPipe} report it. {@link #variant()} is a short label of the host for the transform the
 * carrier runs, "" for none, set by a {@link io.zmux.control.Candidate}, a {@link io.zmux.Admission.Decision} or the host;
 * zmux only reports it, in statistics, {@link io.zmux.shaping.ShapedPipe} and {@link io.zmux.control.CarrierCache} keys.
 *
 * <p>Use {@link #split} when the underlying transport needs a separate stream in each direction.
 * A capability on one half only applies to that half unless the split contract combines it.
 * Keep the connection identity when wrapping a stream that shares an underlying connection
 * with other carriers. Where the transport provides a stable fate group, set it in the
 * capabilities so joins can inherit it when the application leaves the group unset.
 * Use {@link PipeChannel} to adapt blocking channels. Use {@link io.zmux.ZmuxSession#openPipeStream}
 * or {@link io.zmux.Zmux#streamPipe} to hand a bidirectional stream over as a nested carrier.
 * Closing the nested session leaves the outer session available.
 */
public final class PipeIo {
    /** Application error used when a carrier fails without a graceful end. */
    public static final int CARRIER_FAILED = 0x5a4d0003;

    /** The smallest nonzero {@link Capabilities#maxRecord()}: the carrier record floor, so every unsplittable frame fits one record. */
    public static final int MIN_RECORD = 8192;

    /** The largest {@link Capabilities#writeOverhead()}. */
    public static final int MAX_WRITE_OVERHEAD = 65535;

    static {
        PipeIoAccess.set(new PipeIoAccess.Access() {
            @Override
            public PipeIo withEstablished(PipeIo io, RecordMode mode, Exporter exporter, RecordProtection records, Object peer) {
                Objects.requireNonNull(mode, "mode");
                Capabilities c = io.capabilities.toBuilder().exporter(Objects.requireNonNull(exporter, "exporter")).build();
                return new PipeIo(io.reader, io.writer, io.framing, io.label, io.carrierConn, c, io.carrier, io.variant, mode, peer,
                        mode == RecordMode.SEALED ? Objects.requireNonNull(records, "records") : null);
            }

            @Override
            public PipeIo withCarrierPeer(PipeIo io, Object peer) {
                return new PipeIo(io.reader, io.writer, io.framing, io.label, io.carrierConn, io.capabilities, io.carrier, io.variant,
                        io.recordMode, peer, io.records);
            }

            @Override public RecordMode recordMode(PipeIo io) { return io.recordMode; }

            @Override public Object carrierPeer(PipeIo io) { return io.peer; }

            @Override public Object sendingConnection(PipeIo io) {
                return io.carrierConn instanceof SplitConnection pair ? pair.outbound : io.carrierConn;
            }

            @Override public java.util.List<Object> physicalConnections(PipeIo io) {
                return switch (io.carrierConn) {
                    case SplitConnection pair -> pair.physicalConnections();
                    case null -> java.util.List.of();
                    default -> java.util.List.of(CarrierBudget.physical(io.carrierConn));
                };
            }

            @Override public RecordProtection records(PipeIo io) { return io.records; }
        });
    }

    private final PipeReader reader;
    private final PipeWriter writer;
    private final Framing framing;
    private final String label;
    private final Object carrierConn;
    private final Capabilities capabilities;
    private final CarrierKind carrier;
    private final String variant;
    // Set by an Establish that ran on the carrier: the first pipe's record mode, the session's host value, and the
    // record protection of a Sealed carrier.
    private final RecordMode recordMode;
    private final Object peer;
    private final RecordProtection records;

    /** Absent receiving half for a send-only input. */
    public static final PipeReader NO_READER = new PipeReader() {
        @Override public void start(Sink sink) { throw new IllegalStateException("send-only input"); }
        @Override public void close() {}
    };

    /** Absent sending half for a receive-only input. */
    public static final PipeWriter NO_WRITER = new PipeWriter() {
        @Override public void write(OutboundBatch batch, Completion done) { throw new IllegalStateException("receive-only input"); }
        @Override public void close() {}
    };

    /** Creates an input with explicit framing, connection identity and capabilities. */
    public static PipeIo of(PipeReader reader, PipeWriter writer, Framing framing, String label, Object carrierConn,
                            Capabilities capabilities) {
        return new PipeIo(Objects.requireNonNull(reader), Objects.requireNonNull(writer), framing, label, carrierConn,
                capabilities, null, "", null, null, null);
    }

    private PipeIo(PipeReader reader, PipeWriter writer, Framing framing, String label, Object carrierConn, Capabilities capabilities,
                   CarrierKind carrier, String variant, RecordMode recordMode, Object peer, RecordProtection records) {
        if (reader == NO_READER) reader = null;
        if (writer == NO_WRITER) writer = null;
        if (reader == null && writer == null) throw new IllegalArgumentException("a pipe input needs a half");
        this.reader = reader;
        this.writer = writer;
        this.framing = Objects.requireNonNull(framing, "framing");
        this.label = label;
        this.carrierConn = carrierConn;
        this.capabilities = Objects.requireNonNull(capabilities, "capabilities");
        this.carrier = carrier;
        this.variant = variant == null ? "" : variant;
        this.recordMode = recordMode;
        this.peer = peer;
        this.records = records;
    }

    /** A byte stream. Use {@link #NO_READER} or {@link #NO_WRITER} for an absent half. */
    public static PipeIo of(PipeReader reader, PipeWriter writer) {
        return of(reader, writer, Framing.BYTE_STREAM, null, null, Capabilities.NONE);
    }

    public PipeReader reader() { return reader; }

    public PipeWriter writer() { return writer; }

    public Framing framing() { return framing; }

    public String label() { return label; }

    public Object carrierConn() { return carrierConn; }

    public Capabilities capabilities() { return capabilities; }

    public CarrierKind carrier() { return carrier; }

    public String variant() { return variant; }

    /** Whether this carrier declares the Bound contract ({@link PipeIo.Capabilities.Builder#carrierSecure}). */
    public boolean isCarrierSecure() { return capabilities.isCarrierSecure(); }

    /** Whether this process terminates this carrier's completed TLS or QUIC handshake ({@link PipeIo.Capabilities.Builder#terminatedTls}). */
    public boolean isTerminatedTls() { return capabilities.isTerminatedTls(); }

    private PipeIo with(Framing f, String l, Object conn, Capabilities c, CarrierKind k, String v) {
        return new PipeIo(reader, writer, f, l, conn, c, k, v, recordMode, peer, records);
    }

    /**
     * This pipe input with other halves (one of them non-null) and all else kept: an adapter's way to wrap the halves
     * of another input.
     */
    public PipeIo withHalves(PipeReader reader, PipeWriter writer) {
        return new PipeIo(reader, writer, framing, label, carrierConn, capabilities, carrier, variant, recordMode, peer, records);
    }

    public PipeIo withFraming(Framing f) { return with(f, label, carrierConn, capabilities, carrier, variant); }

    public PipeIo withLabel(String l) { return with(framing, l, carrierConn, capabilities, carrier, variant); }

    public PipeIo withCarrierConn(Object c) { return with(framing, label, c, capabilities, carrier, variant); }

    /** This pipe input with carrier kind k (null: undeclared). */
    public PipeIo withCarrier(CarrierKind k) { return with(framing, label, carrierConn, capabilities, k, variant); }

    /** This pipe input with the host's label of the transform its carrier runs ("" or null: none). */
    public PipeIo withVariant(String v) { return with(framing, label, carrierConn, capabilities, carrier, v); }

    /** This pipe input with capabilities c. */
    public PipeIo withCapabilities(Capabilities c) { return with(framing, label, carrierConn, c, carrier, variant); }

    /** Applies a group of capability changes to a copy, preserving all other capabilities. */
    public PipeIo withCapabilities(java.util.function.Consumer<Capabilities.Builder> configure) {
        var builder = capabilities.toBuilder();
        configure.accept(builder);
        return withCapabilities(builder.build());
    }

    @Override
    public String toString() {
        return "PipeIo[" + framing + (label == null ? "" : ", " + label) + (carrier == null ? "" : ", " + carrier)
                + (variant.isEmpty() ? "" : ", " + variant) + (reader == null ? ", send only" : writer == null ? ", receive only" : "") + "]";
    }

    /** Synthetic identity for charging and nesting a split across connections, with its sender identified separately. */
    // Identity matters: two splits over the same sender are distinct connections, so this is not a record.
    private static final class SplitConnection {
        final Object outbound;
        private final Object incomingResource, outgoingResource;

        SplitConnection(PipeIo inbound, PipeIo outbound) {
            this.outbound = outbound.carrierConn;
            incomingResource = inbound.carrierConn == null ? inbound.reader : inbound.carrierConn;
            outgoingResource = outbound.carrierConn == null ? outbound.writer : outbound.carrierConn;
        }

        java.util.List<Object> physicalConnections() {
            return incomingResource == outgoingResource ? java.util.List.of(incomingResource)
                    : java.util.List.of(incomingResource, outgoingResource);
        }
    }

    /**
     * Whether uplink and downlink are opposite one-way halves (one only reads, the other only writes) with the same
     * framing and application protocol.
     */
    private static boolean complementary(PipeIo uplink, PipeIo downlink) {
        boolean upReads = uplink.reader != null && uplink.writer == null;
        boolean upWrites = uplink.reader == null && uplink.writer != null;
        boolean downReads = downlink.reader != null && downlink.writer == null;
        boolean downWrites = downlink.reader == null && downlink.writer != null;
        return (upReads || upWrites) && upReads == downWrites && upWrites == downReads
                && uplink.framing == downlink.framing
                && uplink.capabilities.applicationProtocol().equals(downlink.capabilities.applicationProtocol());
    }

    /**
     * Combines complementary confidential halves; arguments are in initiator uplink/downlink order. What describes the
     * writing goes with the half this end writes on; the fate group, label and variant are the uplink's.
     */
    public static PipeIo split(PipeIo uplink, PipeIo downlink) {
        Objects.requireNonNull(uplink);
        Objects.requireNonNull(downlink);
        if (!complementary(uplink, downlink)) {
            throw new IllegalArgumentException("split bootstrap needs complementary halves with matching framing and protocol");
        }
        boolean upReads = uplink.reader != null, upWrites = uplink.writer != null; // exactly one holds
        Capabilities uc = uplink.capabilities, dc = downlink.capabilities;
        // One connection has one value; two connections give the uplink's value followed by the downlink's.
        Exporter up = uc.exporter(), down = dc.exporter();
        Exporter exporter = up == null && down == null ? null : (label, context, length) -> {
            byte[] u = up == null ? null : up.export(label, context, length);
            if (up != null && u == null) return null;
            byte[] d = down == null ? null : down.export(label, context, length);
            if (down != null && d == null) return null;
            if (u == null) return d;
            if (d == null || Arrays.equals(u, d)) return u;
            byte[] joined = Arrays.copyOf(u, u.length + d.length);
            System.arraycopy(d, 0, joined, u.length, d.length);
            return joined;
        };
        boolean same = uplink.carrierConn == downlink.carrierConn;
        long memory = same ? Math.max(uc.receiveMemory(), dc.receiveMemory()) : Math.addExact(uc.receiveMemory(), dc.receiveMemory());
        Capabilities caps = Capabilities.builder().exporter(exporter).receiveMemory(memory).applicationProtocol(uc.applicationProtocol())
                .serverName(uc.serverName()).fateGroup(uc.fateGroup()).writeOverhead((upWrites ? uc : dc).writeOverhead()).maxRecord((upWrites ? uc : dc).maxRecord())
                .terminatedTls(uc.isTerminatedTls() && dc.isTerminatedTls())
                .carrierSecure(uc.isCarrierSecure() && dc.isCarrierSecure() && up != null && down != null)
                // Both halves must report it: a plain half (a raw connection) can stall silently beside one that does.
                .reportsFailure(uc.reportsFailure() && dc.reportsFailure())
                .handshakeCost(io.zmux.internal.core.HandshakeReceipts.join(uc.handshakeCost(), dc.handshakeCost()))
                .accountingSources((upReads ? uc : dc).receiveSource(), (upWrites ? uc : dc).sendSource()).build();
        return new PipeIo(upReads ? uplink.reader : downlink.reader, upWrites ? uplink.writer : downlink.writer,
                uplink.framing, uplink.label, same && uplink.carrierConn != null ? uplink.carrierConn
                        : new SplitConnection(upReads ? uplink : downlink, upWrites ? uplink : downlink), caps, CarrierKind.SPLIT, uplink.variant,
                null, null, null);
    }

    /**
     * Opens an independent, send-only lane on the same carrier connection. A lane is a sending half, so the opener
     * returns its writer; the lane shares the pipe's framing and connection.
     */
    @FunctionalInterface
    public interface LaneOpener {
        CompletionStage<PipeWriter> open();
    }

    /**
     * The exporter of the carrier's innermost end-to-end handshake (RFC 8446): the one source of its
     * keying material, read when it is needed (a session reads it when the peer's parameters arrive, a join on its
     * own carrier). It returns null while that handshake is incomplete, may be called from any thread, and must not
     * block.
     */
    @FunctionalInterface
    public interface Exporter {
        byte[] export(String label, byte[] context, int length);
    }

    /**
     * Optional capabilities of a carrier; {@link #builder()} starts from none. The receive-memory estimate is shared
     * by connection identity, not per stream. Immutable.
     */
    public static final class Capabilities {
        public static final Capabilities NONE = new Builder().build();

        private final LaneOpener laneOpener;
        private final Exporter exporter;
        private final long receiveMemory;
        private final String applicationProtocol;
        private final String serverName;
        private final long fateGroup;
        private final int writeOverhead;
        private final int maxRecord;
        private final boolean terminatedTls;
        private final io.zmux.Admission.OuterSecurity outerSecurity;
        private final boolean secure;
        private final boolean reportsFailure;
        private final HandshakeCost handshakeCost;
        private final CarrierChannel datagramChannel;
        private final CarrierHalfSource receiveSource, sendSource;

        private Capabilities(Builder b) {
            laneOpener = b.laneOpener;
            exporter = b.exporter;
            receiveMemory = b.receiveMemory;
            applicationProtocol = b.applicationProtocol;
            serverName = b.serverName;
            fateGroup = b.fateGroup;
            writeOverhead = b.writeOverhead;
            maxRecord = b.maxRecord;
            terminatedTls = b.terminatedTls;
            outerSecurity = b.outerSecurity;
            secure = b.secure;
            reportsFailure = b.reportsFailure;
            handshakeCost = b.handshakeCost;
            datagramChannel = b.datagramChannel;
            receiveSource = b.receiveSource;
            sendSource = b.sendSource;
        }

        public static Builder builder() { return new Builder(); }

        /** A builder holding these capabilities. */
        public Builder toBuilder() {
            Builder b = new Builder();
            b.laneOpener = laneOpener;
            b.exporter = exporter;
            b.receiveMemory = receiveMemory;
            b.applicationProtocol = applicationProtocol;
            b.serverName = serverName;
            b.fateGroup = fateGroup;
            b.writeOverhead = writeOverhead;
            b.maxRecord = maxRecord;
            b.terminatedTls = terminatedTls;
            b.outerSecurity = outerSecurity;
            b.secure = secure;
            b.reportsFailure = reportsFailure;
            b.handshakeCost = handshakeCost;
            b.datagramChannel = datagramChannel;
            b.receiveSource = receiveSource;
            b.sendSource = sendSource;
            return b;
        }

        /** Opens further lanes on the carrier's connection; null: none. */
        public LaneOpener laneOpener() { return laneOpener; }

        /** The exporter of the carrier's innermost end-to-end handshake; null: none. */
        public Exporter exporter() { return exporter; }

        /** The receive memory the reader declares, in bytes: what it may deliver before earlier batches are released. */
        public long receiveMemory() { return receiveMemory; }

        /** The application protocol the carrier's TLS or QUIC handshake negotiated; "" without one. */
        public String applicationProtocol() { return applicationProtocol; }

        /** The server name (SNI) the client sent in the carrier's TLS or QUIC handshake; "" without one. */
        public String serverName() { return serverName; }

        /** The default wire fate group of a pooled connection; 0: none. */
        public long fateGroup() { return fateGroup; }

        /**
         * The fixed number of bytes each write on the carrier adds below it, 0 to {@link #MAX_WRITE_OVERHEAD}: a hint
         * zmux hands to shaping ({@link io.zmux.shaping.ShapedPipe#writeOverhead()}) and does not check.
         */
        public int writeOverhead() { return writeOverhead; }

        /** The largest record Size the carrier takes, 0 or at least {@link #MIN_RECORD}; 0: the carrier's default. */
        public int maxRecord() { return maxRecord; }

        /** See {@link PipeIo.Capabilities.Builder#terminatedTls}. */
        public boolean isTerminatedTls() { return terminatedTls; }

        /** See {@link PipeIo.Capabilities.Builder#outerSecurity}. */
        public io.zmux.Admission.OuterSecurity outerSecurity() { return outerSecurity; }

        /** See {@link PipeIo.Capabilities.Builder#carrierSecure}. */
        public boolean isCarrierSecure() { return secure; }

        /** See {@link PipeIo.Capabilities.Builder#reportsFailure}. */
        public boolean reportsFailure() { return reportsFailure; }

        public HandshakeCost handshakeCost() { return handshakeCost; }

        public CarrierChannel datagramChannel() { return datagramChannel; }

        public CarrierHalfSource receiveSource() { return receiveSource; }
        public CarrierHalfSource sendSource() { return sendSource; }

        /** Builds {@link Capabilities}; every setting starts at none. */
        public static final class Builder {
            private LaneOpener laneOpener;
            private Exporter exporter;
            private long receiveMemory;
            private String applicationProtocol = "";
            private String serverName = "";
            private long fateGroup;
            private int writeOverhead;
            private int maxRecord;
            private boolean terminatedTls;
            private io.zmux.Admission.OuterSecurity outerSecurity = io.zmux.Admission.OuterSecurity.CLEAR;
            private boolean secure;
            private boolean reportsFailure;
            private HandshakeCost handshakeCost = HandshakeCost.none();
            private CarrierChannel datagramChannel;
            private CarrierHalfSource receiveSource, sendSource;

            public Builder accountingSources(CarrierHalfSource receive, CarrierHalfSource send) {
                receiveSource = receive;
                sendSource = send;
                return this;
            }

            private Builder() {}

            public Builder laneOpener(LaneOpener o) { laneOpener = o; return this; }

            public Builder exporter(Exporter e) { exporter = e; return this; }

            /**
             * The carrier's receive memory in bytes.
             *
             * @throws IllegalArgumentException when negative
             */
            public Builder receiveMemory(long bytes) {
                if (bytes < 0) throw new IllegalArgumentException("negative receiveMemory");
                receiveMemory = bytes;
                return this;
            }

            public Builder applicationProtocol(String p) { applicationProtocol = Objects.requireNonNull(p, "applicationProtocol"); return this; }

            public Builder serverName(String n) { serverName = Objects.requireNonNull(n, "serverName"); return this; }

            /**
             * The carrier's fate group.
             *
             * @throws IllegalArgumentException outside a varint62
             */
            public Builder fateGroup(long g) {
                if (g < 0 || g > VarInt.MAX) throw new IllegalArgumentException("fateGroup exceeds varint62");
                fateGroup = g;
                return this;
            }

            /**
             * The bytes the carrier adds to each write.
             *
             * @throws IllegalArgumentException outside [0, {@link #MAX_WRITE_OVERHEAD}]
             */
            public Builder writeOverhead(int bytes) {
                if (bytes < 0 || bytes > MAX_WRITE_OVERHEAD)
                    throw new IllegalArgumentException("writeOverhead " + bytes + " outside [0, " + MAX_WRITE_OVERHEAD + "]");
                writeOverhead = bytes;
                return this;
            }

            /**
             * The largest record Size the carrier takes; 0: the carrier's default.
             *
             * @throws IllegalArgumentException neither 0 nor at least {@link #MIN_RECORD}
             */
            public Builder maxRecord(int bytes) {
                if (bytes != 0 && bytes < MIN_RECORD)
                    throw new IllegalArgumentException("maxRecord " + bytes + " is neither 0 nor at least " + MIN_RECORD);
                maxRecord = bytes;
                return this;
            }

            public Builder terminatedTls(boolean on) { terminatedTls = on; return this; }

            public Builder outerSecurity(io.zmux.Admission.OuterSecurity security) {
                outerSecurity = Objects.requireNonNull(security, "outerSecurity");
                return this;
            }

            public Builder carrierSecure(boolean on) { secure = on; return this; }

            public Builder reportsFailure(boolean on) { reportsFailure = on; return this; }

            /** What the handshakes that ran on the carrier before this input wrote and paid for, as the layer below reports it. */
            public Builder handshakeCost(HandshakeCost cost) {
                handshakeCost = Objects.requireNonNull(cost, "cost");
                return this;
            }

            public Builder datagramChannel(CarrierChannel channel) { datagramChannel = channel; return this; }

            public Capabilities build() { return new Capabilities(this); }
        }
    }
}
