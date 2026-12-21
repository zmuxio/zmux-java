package io.zmux;

import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.Optional;

/**
 * Authorizes an authenticated inbound Join off the session loop. The local record-mode check
 * ({@link SecurityConfig.Builder#allowRecordMode}) runs first; a Join it rejects never reaches the authorizer.
 */
@FunctionalInterface
public interface AuthorizeJoin {
    /**
     * The direction is relative to the accepting endpoint. {@code admitted} is the admission value of the carrier
     * carrying this Join (for a split carrier, its upstream half): the same object {@link ZmuxPipe#admitted()} returns
     * once it attaches.
     */
    record Request(long authGeneration, SessionId session, PipeId pipe, long epoch, PipeOptions.Direction direction,
                   RecordMode mode, CarrierKind carrier, InetSocketAddress source, int firstBatchBytes,
                   Optional<Object> admitted) {
        public Request {
            Objects.requireNonNull(admitted, "admitted");
        }

    }

    boolean authorize(Request request);
}
