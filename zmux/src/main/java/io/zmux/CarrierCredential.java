package io.zmux;

import java.io.IOException;
import java.util.Objects;

/**
 * What a client presents to a server's {@link Admission} on a carrier it opens: the client
 * side of an admission. {@link PrefixAuth} is one.
 *
 * <p>Dialers present the operation's credential once, after the handshake and before
 * the first record. Use {@link Zmux#presentPipe} for a raw byte-stream carrier.
 *
 * <p>info describes the carrier as the server's admission sees it: {@link
 * Admission.CarrierInfo#source()} is the server's address, the exporter that of the
 * carrier's handshake (null without TLS), and {@link Admission.CarrierInfo#stage()} is {@link Admission.Stage#HEAD} for
 * {@link #header}. The methods may be called concurrently, on an event loop: they must not
 * block. An exception fails the dial.
 *
 * <p>For a prepared carrier, set credentials on its dial options. For a raw carrier,
 * {@link Zmux#presentPipe} borrows it to write the presentation and the caller retains
 * responsibility for release on failure. A controller or capacity change passes the
 * chosen credential through {@link OpenRequest#credential()} to the opener.
 * An HTTP credential is presented when the request is created.
 */
public interface CarrierCredential {
    /** No credential presentation. */
    CarrierCredential NONE = new CarrierCredential() {
        @Override public byte[] prefix(Admission.CarrierInfo info) { return null; }
        @Override public HeaderField header(Admission.CarrierInfo info) { return null; }
    };

    /**
     * The bytes a carrier starts with, before any zmux record: a byte stream (TCP, TLS), an
     * HTTP request body, a QUIC connection's first bidirectional stream.
     */
    byte[] prefix(Admission.CarrierInfo info) throws IOException;

    /**
     * The request header field of a carrier decided on its HTTP request head: an HTTP upgrade
     * (WebSocket, WebTransport), or an HTTP request without a body. info's exporter is that of
     * the connection carrying the request.
     */
    HeaderField header(Admission.CarrierInfo info) throws IOException;

    /** A request header field. */
    record HeaderField(String name, String value) {
        public HeaderField {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(value, "value");
        }
    }
}
