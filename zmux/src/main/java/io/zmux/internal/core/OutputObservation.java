package io.zmux.internal.core;

import io.zmux.carrier.HandshakeCost;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntToLongFunction;

/** Proved attachment output and the possible output of its machine windows. */
public final class OutputObservation {
    private IdentityHashMap<HandshakeCost.Unit, Boolean> transferred;
    private final Window initialWindow = new Window(0);
    private Window defaultWindow = initialWindow;
    private Map<Integer, Window> windows = Map.of();
    private List<Window> activeWindows = List.of(initialWindow);
    private long proved;
    /** The attachment's account scope, which lives as long as this observation; null until its first planned unit. */
    private Accounts.Scope accounts;

    public Accounts.Scope accounts() { return accounts; }
    public void accounts(Accounts.Scope scope) { accounts = scope; }

    private static final class Window {
        private final long id;
        private long proved, pending;

        Window(long id) { this.id = id; }
    }

    public long proved() { return proved; }

    public IntToLongFunction snapshotWindows() {
        long common = defaultWindow.proved;
        if (windows.isEmpty()) return owner -> common;
        var snapshot = new HashMap<Integer, Long>();
        windows.forEach((owner, w) -> snapshot.put(owner, w.proved));
        return owner -> snapshot.getOrDefault(owner, common);
    }

    private Window window(int owner, long id) {
        Window window = windows.getOrDefault(owner, defaultWindow);
        return window.id == id ? window : null;
    }

    public long proved(int owner, long id) {
        Window w = window(owner, id);
        return w == null ? 0 : w.proved;
    }

    public long pending(int owner, long id) {
        Window w = window(owner, id);
        return w == null ? 0 : w.pending;
    }

    /** Opens the new instance's windows on the same outbound attachment. */
    public void resetWindows() {
        defaultWindow = new Window(0);
        windows = Map.of();
        activeWindows = List.of(defaultWindow);
    }

    public void reset(int owner, long id) {
        if (windows.isEmpty()) windows = new HashMap<>();
        windows.put(owner, new Window(id));
        var active = new ArrayList<Window>(windows.size() + 1);
        active.add(defaultWindow);
        active.addAll(windows.values());
        activeWindows = List.copyOf(active);
    }

    public Dispatch submit(long bytes) {
        for (Window w : activeWindows) w.pending += bytes;
        return new Dispatch(activeWindows, bytes);
    }

    /** Tracks the original dispatch window across partial progress and budget replacement. */
    public final class Dispatch {
        private final List<Window> originalWindows;
        private long possible;
        private boolean closed;

        private Dispatch(List<Window> originalWindows, long possible) {
            this.originalWindows = originalWindows;
            this.possible = possible;
        }

        public void progress(long bytes, boolean terminal) {
            if (closed) return;
            closed = terminal;
            long drop = terminal ? possible : Math.min(possible, bytes);
            possible -= drop;
            proved = BalanceMeter.addSat(proved, bytes);
            for (Window w : originalWindows) {
                w.proved = BalanceMeter.addSat(w.proved, bytes);
                w.pending -= drop;
            }
        }
    }

    /** Whether the unit's bytes were transferred here already. */
    boolean transferred(HandshakeCost.Unit unit) { return transferred != null && transferred.containsKey(unit); }

    boolean transfer(HandshakeCost.Unit unit) {
        if (transferred == null) transferred = new IdentityHashMap<>(1);
        if (transferred.put(unit, Boolean.TRUE) != null) return false;
        long bytes = BalanceMeter.addSat(unit.baselineBytes(), unit.extraBytes());
        proved = BalanceMeter.addSat(proved, bytes);
        initialWindow.proved = BalanceMeter.addSat(initialWindow.proved, bytes);
        return true;
    }
}
