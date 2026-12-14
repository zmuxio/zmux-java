package io.zmux.internal.loop;

import io.zmux.AccountingPolicy;
import io.zmux.PipeAccounting;
import io.zmux.PipeId;
import io.zmux.carrier.CarrierHalfSource;
import io.zmux.internal.core.Action;
import io.zmux.internal.core.Time;
import io.zmux.internal.util.Futures;
import io.zmux.internal.util.Lists;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class PipeLedger implements PipeAccounting.Ticket {
    private static final class Totals {
        private long active, retired, records, partial, authenticationFailed;
        private boolean imprecise;

        PipeAccounting.Half snapshot(CarrierHalfSource source) {
            return new PipeAccounting.Half(source, active, retired, records, partial, imprecise, authenticationFailed);
        }
    }

    final class Segment {
        private final Totals totals;
        private long active;
        private boolean retired;

        private Segment(Totals totals) { this.totals = totals; }

        void add(long n, int count, long tail, boolean uncertain) { add(n, count, tail, uncertain, 0); }

        /** A whole record of n framed bytes failed authentication: complete I/O, attributed to the failure. */
        void authenticationFailed(long n) { add(n, 1, 0, false, 1); }

        private void add(long n, int count, long tail, boolean uncertain, long failed) {
            synchronized (lock) {
                if (retired) totals.retired = Time.add(totals.retired, n);
                else {
                    active = Time.add(active, n);
                    totals.active = Time.add(totals.active, n);
                }
                totals.records = Time.add(totals.records, count);
                totals.partial = Time.add(totals.partial, tail);
                totals.imprecise |= uncertain;
                totals.authenticationFailed = Time.add(totals.authenticationFailed, failed);
            }
        }

        void retire() {
            synchronized (lock) {
                if (retired) return;
                retired = true;
                totals.active -= active;
                totals.retired = Time.add(totals.retired, active);
            }
        }
    }

    private final Object lock = new Object();
    private final PipeId pipe;
    private final AccountingPolicy policy;
    private final Set<CarrierHalfSource> sources;
    private final LinkedHashMap<CarrierHalfSource, Totals> send = new LinkedHashMap<>(), receive = new LinkedHashMap<>();
    private final CompletableFuture<PipeAccounting> done = new CompletableFuture<>();

    PipeLedger(long pipe, AccountingPolicy policy) {
        this.pipe = PipeId.of(pipe);
        this.policy = policy;
        sources = policy.sourceLimit() > 0 ? new HashSet<>() : null;
    }

    boolean admits(Transport carrier, int directions) {
        boolean receiving = (directions & Action.DIR_IN) != 0;
        boolean sending = (directions & Action.DIR_OUT) != 0;
        var read = receiving ? carrier.receiveSource() : null;
        var write = sending ? carrier.sendSource() : null;
        if (policy.strict() && ((receiving && read == null) || (sending && write == null))) return false;
        if (sources == null) return true;
        synchronized (lock) {
            int extra = read != null && !sources.contains(read) ? 1 : 0;
            if (write != null && !write.equals(read) && !sources.contains(write)) extra++;
            return extra <= policy.sourceLimit() - sources.size();
        }
    }

    Segment half(CarrierHalfSource source, boolean sending) {
        synchronized (lock) {
            if (sources != null && source != null) sources.add(source);
            return new Segment((sending ? send : receive).computeIfAbsent(source, ignored -> new Totals()));
        }
    }

    void finishAfter(CompletionStage<Void> release) {
        release.whenCompleteAsync((value, failure) -> done.complete(snapshot()), Callbacks.EXECUTOR);
    }

    @Override public PipeAccounting snapshot() {
        synchronized (lock) {
            return new PipeAccounting(pipe, snapshot(send), snapshot(receive));
        }
    }

    private static List<PipeAccounting.Half> snapshot(LinkedHashMap<CarrierHalfSource, Totals> halves) {
        return halves.entrySet().stream().map(e -> e.getValue().snapshot(e.getKey())).collect(Lists.toList());
    }

    @Override public CompletableFuture<PipeAccounting> completion() { return Futures.copy(done); }
}
