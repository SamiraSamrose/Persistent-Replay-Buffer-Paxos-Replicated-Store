package rb.chaos;

import rb.buffer.ReplayState;
import rb.paxos.*;
import rb.snap.*;
import rb.store.*;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** In-process N-replica cluster over LocalNet (real wire encoding, real disks, injectable faults). Used by tests, bench and chaos. */
public final class Cluster implements AutoCloseable {
    public static final class Member { public PaxosNode node; public ReplayState sm; public ReplicatedBuffer buf; }

    public final LocalNet net = new LocalNet();
    public final int n;
    private final Path base; private final String mode; private final long cacheBytes; private final int capacity; private final boolean fsync;
    private final PaxosNode.Config cfg; private final SnapshotStore snaps;
    private final List<Integer> ids = new ArrayList<>();
    public final Member[] m; public final boolean[] up;
    /** slot -> {result, node} of the first applier; any later applier (other node, or same node after a restart) with a different result is a divergence. */
    private final java.util.concurrent.ConcurrentHashMap<Long, long[]> traceFirst = new java.util.concurrent.ConcurrentHashMap<>();
    public record Ev(int node, long slot, byte type, long target, long uuid, long result, boolean deduped, long restarts, int size, boolean replay) {}
    public final java.util.concurrent.ConcurrentLinkedQueue<Ev> events = new java.util.concurrent.ConcurrentLinkedQueue<>();
    /** All PUSH/DELETE applications relevant to one item id: its push (slot == id), copies of that push command, and deletes targeting it. */
    public String history(long id) {
        long uuid = 0; boolean found = false;
        for (Ev e : events) if (e.type() == rb.buffer.Cmd.PUSH && !e.deduped() && e.slot() == id) { uuid = e.uuid(); found = true; break; }
        StringBuilder sb = new StringBuilder();
        for (Ev e : events) {
            boolean rel = (found && e.type() == rb.buffer.Cmd.PUSH && e.uuid() == uuid) || (e.type() == rb.buffer.Cmd.DELETE && e.target() == id);
            if (rel) sb.append(String.format("{n%d s%d %s res=%d%s%s sz=%d} ", e.node(), e.slot(), e.type() == rb.buffer.Cmd.PUSH ? "PUSH" : "DEL", e.result(), e.deduped() ? " DEDUP" : "", e.replay() ? " REPLAY" : "", e.size()));
        }
        return found ? sb.toString() : "(no fresh PUSH applied at slot " + id + "!) " + sb;
    }
    public int distinctDeleteSlots(long id) { java.util.Set<Long> sl = new java.util.HashSet<>(); for (Ev e : events) if (e.type() == rb.buffer.Cmd.DELETE && e.target() == id && !e.deduped()) sl.add(e.slot()); return sl.size(); }
    /** Earliest slot at which two replicas' index sizes differ right after applying it (ignores replays after a restart). */
    public String firstSizeMismatch() {
        java.util.TreeMap<Long, java.util.Map<Integer, Ev>> bySlot = new java.util.TreeMap<>();
        for (Ev e : events) if (!e.replay()) bySlot.computeIfAbsent(e.slot(), k -> new java.util.HashMap<>()).put(e.node(), e);
        for (var en : bySlot.entrySet()) {
            java.util.Set<Integer> sizes = new java.util.HashSet<>(); for (Ev e : en.getValue().values()) sizes.add(e.size());
            if (sizes.size() > 1) {
                StringBuilder sb = new StringBuilder("first size mismatch at slot " + en.getKey() + ": ");
                for (Ev e : en.getValue().values()) sb.append(String.format("{n%d %s target=%d res=%d dedup=%b size=%d} ", e.node(), e.type() == rb.buffer.Cmd.PUSH ? "PUSH" : "DEL", e.target(), e.result(), e.deduped(), e.size()));
                long prev = en.getKey() - 1; var pe = bySlot.get(prev);
                if (pe != null) { sb.append(" | slot ").append(prev).append(": "); for (Ev e : pe.values()) sb.append(String.format("{n%d size=%d} ", e.node(), e.size())); }
                return sb.toString();
            }
        }
        return "no size mismatch among never-restarted applications";
    }
    public String dump(long from, long to) {
        StringBuilder sb = new StringBuilder();
        for (Ev e : events) if (e.slot() >= from && e.slot() <= to) sb.append(String.format("[n%d s%d %s t=%d r=%d%s%s sz=%d] ", e.node(), e.slot(), e.type() == rb.buffer.Cmd.PUSH ? "PUSH" : "DEL", e.target(), e.result(), e.deduped() ? " DEDUP" : "", e.replay() ? " REPLAY" : "", e.size()));
        return sb.toString();
    }
    public final java.util.concurrent.atomic.AtomicLong fatalApplyErrors = new java.util.concurrent.atomic.AtomicLong();
    private final long[] maxApplied;
    private final boolean[] traceStarted = new boolean[16];
    private final long[] recoveredAt, restartCount, restoresAtStart;
    public final java.util.List<String> divergences = java.util.Collections.synchronizedList(new ArrayList<>());

    public Cluster(int n, Path base, String mode, long cacheBytes, int capacity, boolean fsync, PaxosNode.Config cfg) throws IOException {
        this(n, base, mode, cacheBytes, capacity, fsync, cfg, new LocalSnapshotStore(base.resolve("snapshots")));
    }

    public Cluster(int n, Path base, String mode, long cacheBytes, int capacity, boolean fsync, PaxosNode.Config cfg, SnapshotStore snaps) throws IOException {
        this.n = n; this.base = base; this.mode = mode; this.cacheBytes = cacheBytes; this.capacity = capacity; this.fsync = fsync; this.cfg = cfg;
        this.snaps = snaps;
        for (int i = 0; i < n; i++) ids.add(i);
        m = new Member[n]; up = new boolean[n]; maxApplied = new long[n]; java.util.Arrays.fill(maxApplied, -1); recoveredAt = new long[n]; restartCount = new long[n]; restoresAtStart = new long[n];
        for (int i = 0; i < n; i++) start(i);
    }

    public synchronized void start(int i) throws IOException {
        Engine eng = mode.equals("memory") ? null : Engines.open("log", base.resolve("node" + i));
        long cb = mode.equals("memory") ? Long.MAX_VALUE : mode.equals("disk") ? 0 : cacheBytes;
        TieredStore ts = new TieredStore(eng, cb, 100);
        Member mem = new Member();
        mem.sm = new ReplayState(ts, capacity, 0.6);
        final int node = i;
        mem.sm.trace = (slot, res, cmd, deduped) -> {
            boolean replay;
            synchronized (maxApplied) { replay = slot <= maxApplied[node]; if (!replay) maxApplied[node] = slot; }
            events.add(new Ev(node, slot, cmd.type, cmd.target, cmd.lo, res, deduped, restartCount[node], mem.sm.size(), replay));
            if (deduped || replay) return;
            long[] prev = traceFirst.putIfAbsent(slot, new long[]{res, node});
            if (prev != null && prev[0] != res) divergences.add("slot=" + slot + " cmd=" + (cmd.type == rb.buffer.Cmd.DELETE ? "DEL(target=" + cmd.target + ")" : "PUSH") + " node" + prev[1] + "=" + prev[0] + " vs node" + node + "=" + res);
        };
        mem.node = new PaxosNode(i, ids, net.endpoint(i), base.resolve("node" + i).resolve("paxos"), fsync, mem.sm, snaps, cfg);
        mem.buf = new ReplicatedBuffer(mem.node, mem.sm, Math.max(1, capacity / 10));
        mem.node.onFatal = () -> { fatalApplyErrors.incrementAndGet(); crash(i); };
        net.register(i, mem.node::handle);
        m[i] = mem; up[i] = true;
        recoveredAt[i] = mem.node.applied(); if (traceStarted[i]) restartCount[i]++; traceStarted[i] = true;
    }

    /** kill -9: unregister from the network, drop the dirty cache, no flush. */
    public synchronized void crash(int i) { if (!up[i]) return; net.unregister(i); m[i].buf.kill(); up[i] = false; }
    public synchronized void restart(int i) throws IOException { if (!up[i]) start(i); }

    public synchronized int leader() { for (int i = 0; i < n; i++) if (up[i] && m[i].node.isLeading()) return i; return -1; }
    public synchronized int anyUp(java.util.Random r) { for (int t = 0; t < 50; t++) { int i = r.nextInt(n); if (up[i]) return i; } return -1; }
    public synchronized int upCount() { int c = 0; for (boolean b : up) if (b) c++; return c; }

    @Override public synchronized void close() { for (int i = 0; i < n; i++) if (up[i]) { net.unregister(i); m[i].buf.close(); up[i] = false; } }
}
