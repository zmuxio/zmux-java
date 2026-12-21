package io.zmux.internal.loop;

import io.zmux.internal.util.Hex;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Finds the session a join names. A locator names the ticket of its session, which is entered before the peer can see
 * the locator and is resolved once: published, when the session is the host's to accept, or ended without that.
 * Thread-safe.
 */
final class SessionRegistry {
    private final ConcurrentHashMap<String, Ticket> tickets = new ConcurrentHashMap<>();

    /** A new session's one place in the registry. */
    static final class Ticket {
        private final List<Consumer<SessionRuntime>> waiters = new ArrayList<>();
        private SessionRuntime session;
        private boolean resolved, published;

        /** The session, registered but not necessarily published; null before. */
        synchronized SessionRuntime session() { return session; }

        /** The published session, or null. */
        synchronized SessionRuntime published() { return published ? session : null; }

        /** Gives waiter the published session, or null once there will be none; false when that is already decided. */
        synchronized boolean await(Consumer<SessionRuntime> waiter) {
            if (resolved) return false;
            waiters.add(waiter);
            return true;
        }

        synchronized void cancel(Consumer<SessionRuntime> waiter) { waiters.remove(waiter); }

        private synchronized int waiting() { return waiters.size(); }

        private synchronized void register(SessionRuntime driver) { session = driver; }

        private void resolve(boolean publish) {
            List<Consumer<SessionRuntime>> due;
            SessionRuntime to;
            synchronized (this) {
                if (resolved) return;
                resolved = true;
                published = publish;
                to = publish ? session : null;
                due = List.copyOf(waiters);
                waiters.clear();
            }
            for (var w : due) w.accept(to);
        }
    }

    /** Enters the ticket of a session whose parameters are about to go out; locator is empty for one that takes no joins. */
    Ticket present(byte[] locator) {
        var ticket = new Ticket();
        if (locator.length != 0 && !bind(ticket, Hex.format(locator))) throw new IllegalStateException("duplicate session routing key");
        return ticket;
    }

    void register(Ticket ticket, SessionRuntime driver) { ticket.register(driver); }

    /** The session is the host's to accept. */
    void publish(Ticket ticket) { ticket.resolve(true); }

    /** Ends a presentation that reaches no host; its locator names nothing from now. */
    void drop(Ticket ticket, byte[] locator) {
        if (locator.length != 0) tickets.remove(Hex.format(locator), ticket);
        ticket.resolve(false);
    }

    /** Makes a locator of a later epoch name ticket too; false when it names another session. */
    boolean bind(Ticket ticket, String locator) { return tickets.putIfAbsent(locator, ticket) == null; }

    void unbind(Ticket ticket, String locator) { tickets.remove(locator, ticket); }

    /** The ticket locator names, or null. */
    Ticket find(String locator) { return tickets.get(locator); }

    /** The joins waiting for a session to be published; for tests of the order. */
    int waiting() {
        int n = 0;
        for (var t : tickets.values()) n += t.waiting();
        return n;
    }

    void clear() { tickets.clear(); }
}
