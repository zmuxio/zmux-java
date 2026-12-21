package io.zmux.internal.loop;

import io.zmux.internal.core.CoreException;
import io.zmux.internal.core.PacketSend.Entry;
import io.zmux.internal.core.Session.DatagramAdmission;
import io.zmux.internal.core.Session.DatagramOptions;
import io.zmux.internal.core.Stream;
import java.util.ArrayDeque;

/** A packet stream's funded submissions awaiting the owner. Payloads obey the stream queue limits. */
public final class PacketQueue {
    private final ArrayDeque<Entry> entries = new ArrayDeque<>();
    private long bytes;

    public void submit(SessionRuntime driver, Stream stream, Entry entry, int maxPacket,
                       DatagramOptions options, DatagramAdmission form) throws CoreException {
        var config = driver.core.config();
        long limit = config.datagramStreamBytes();
        synchronized (entries) {
            while (!entries.isEmpty() && (entries.size() >= config.datagramStreamQueue()
                    || (limit >= 0 && entry.length() > limit - bytes))) {
                var old = entries.remove();
                bytes -= old.length();
                old.discard();
            }
            entries.add(entry);
            bytes += entry.length();
            if (!driver.mailbox().offer(new Mailbox.Command() {
                @Override public void run() {
                    boolean retained = take(entry);
                    if (!stream.hasPacketFlow()) driver.lanes.hostOwnSend(stream);
                    driver.core.transferPacket(stream, entry, maxPacket, options, form, retained);
                }

                @Override public void abandon(Throwable failure) {
                    if (take(entry)) entry.discard();
                }
            })) {
                if (take(entry)) entry.discard();
                throw CoreException.session(driver.terminal());
            }
        }
    }

    private boolean take(Entry entry) {
        synchronized (entries) {
            if (!entry.holdsBacking()) return false;
            entries.remove(entry);
            bytes -= entry.length();
            return true;
        }
    }
}
