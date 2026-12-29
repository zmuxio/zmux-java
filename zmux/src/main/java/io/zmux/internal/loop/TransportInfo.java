package io.zmux.internal.loop;

import io.zmux.carrier.CarrierChannel;

import io.zmux.internal.core.CarrierInfo;

/**
 * The immutable properties of a transport.
 *
 * @param carrier what the core needs: framing, TLS record sizes, lanes
 * @param applicationProtocol the authenticated application protocol, "" when none
 * @param connection the identity of the multi-stream connection the transport is a stream of, or null
 * @param receiveMemory the receive memory the carrier declared, charged once per connection
 * @param fateGroup the connection's default wire fate group, 0 when none
 */
public record TransportInfo(CarrierInfo carrier, String applicationProtocol, Object connection, long receiveMemory,
                            long fateGroup) {

    /** These properties with the carrier's datagram channel ch, which the core sees through them. */
    public TransportInfo withChannel(CarrierChannel ch) {
        if (ch == null) return this;
        var view = new io.zmux.internal.core.DatagramChannel() {
            @Override public long channelStreamId() { return ch.channelStreamId(); }
            @Override public int maxChannelDatagram() { return ch.maxChannelDatagram(); }
            @Override public int channelDatagramLimit(int room) { return ch.channelDatagramLimit(room); }
        };
        return new TransportInfo(carrier.withChannel(view), applicationProtocol, connection, receiveMemory, fateGroup);
    }

    /** The properties of a pipe input's carrier, as its capabilities declare them. */
    public static TransportInfo of(io.zmux.carrier.PipeIo pipe) {
        var caps = pipe.capabilities();
        boolean messages = pipe.framing() == io.zmux.carrier.Framing.MESSAGES;
        return new TransportInfo(new CarrierInfo(messages ? io.zmux.internal.core.Framing.RECORDS : io.zmux.internal.core.Framing.BYTES,
                false, false, caps.laneOpener() != null,
                pipe.writer() instanceof io.zmux.internal.spi.AdapterPorts.BoundedSender sender && sender.boundsUnsent()).withKind(pipe.carrier()).withLabel(pipe.label())
                .withWriteOverhead(caps.writeOverhead()).withVariant(pipe.variant()).withMaxRecord(caps.maxRecord())
                .withOwnFailure(caps.reportsFailure()), caps.applicationProtocol(), pipe.carrierConn(),
                caps.receiveMemory(), caps.fateGroup());
    }
}
