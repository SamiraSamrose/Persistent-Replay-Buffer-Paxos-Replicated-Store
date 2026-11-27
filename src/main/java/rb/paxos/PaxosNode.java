package rb.paxos;

import rb.buffer.Cmd;
import rb.buffer.ReplayState;
import rb.snap.SnapshotStore;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Multi-Paxos replica: acceptor + learner + proposer in one object, driving the ReplayState machine.
 *  - Any node may propose; a stable ballot (phase 1 once) lets the leader pipeline phase 2 per slot. Followers forward to the last-seen leader.
 *  - Commands carry a UUID; apply() de-duplicates, so client retries / re-proposals after leader change are exactly-once.
 *  - Reads are linearized by committing a BARRIER through the log (see ReplicatedBuffer).
 *  - The durable log is truncated only after a snapshot (local dir or HDFS) covers the prefix; laggards beyond the truncation point restore from the snapshot.
 */
public final class PaxosNode implements AutoCloseable {
    public static final class Config {
        public long snapEvery = 50_000;      // applied commands between snapshots (0 = off)
        public int retain = 1000;            // log slots kept after truncation
        public long opTimeoutMs = 5000;      // per-command deadline
        public int chunk = 256;              // entries per FETCH reply
        public long catchUpMs = 150;         // catch-up poll period
        public long quorumTimeoutMs = 2000;  // max wait for a quorum of replies
        public long leaderHintMs = 1500;     // how long a seen leader is trusted for forwarding
        public int snapKeep = 3;             // snapshots retained in the store
        public long snapRetryMs = 30_000;    // back-off after a failed snapshot attempt (log is not truncated meanwhile)
    }
    record Acc(long ballot, byte[] data) {}

    private static final byte[] NOOP = Cmd.noop().encode();
    private static final Msg FAIL = new Msg((byte) 0, -1);

    public final int id;
    private final List<Integer> all;
    private final int majority;
    private final Transport tx;
    private final DurableLog log;
    private final ReplayState sm;
    private final SnapshotStore snaps;
    private final Config cfg;
    // Bounded pools (an unbounded cached pool exhausted native threads at 64 concurrent clients). Two pools so waiting
    // proposer threads can never starve the short RPC tasks they wait on: `pool` blocks on quorums, `ioPool` only does single RPCs.
    private final ExecutorService pool, ioPool;
    private static ExecutorService bounded(int n, String name) {
        java.util.concurrent.atomic.AtomicInteger c = new java.util.concurrent.atomic.AtomicInteger();
        ThreadPoolExecutor e = new ThreadPoolExecutor(n, n, 20, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), r -> { Thread t = new Thread(r, name + "-" + c.incrementAndGet()); t.setDaemon(true); return t; });
        e.allowCoreThreadTimeOut(true);
        return e;
    }
    private final Object lock = new Object(), applyLock = new Object();

    private long promised, maxSeen, myBallot, nextSlot, first;
    private final TreeMap<Long, Acc> accepted;
    private final TreeMap<Long, byte[]> chosen;
    private volatile long applied = -1;
    private volatile boolean leading, closed;
    private volatile int leaderHint = -1; private volatile long hintAt;
    private volatile long lastSnap;
    private final AtomicBoolean snapping = new AtomicBoolean();
    private final ConcurrentHashMap<ReplayState.Key, CompletableFuture<Long>> pending = new ConcurrentHashMap<>();
    private final Thread catchUp;
    /** Crash-only design: if applying a chosen command fails, the replica stops (the process exits in NodeMain) and recovers from its log, rather than continuing with unknown state. */
    public volatile Runnable onFatal = () -> { };
    public final AtomicLong fatalErrors = new AtomicLong();
    public final AtomicLong phase1Count = new AtomicLong(), forwards = new AtomicLong(), snapshots = new AtomicLong(), restores = new AtomicLong();

    public PaxosNode(int id, List<Integer> all, Transport tx, Path logDir, boolean fsync, ReplayState sm, SnapshotStore snaps, Config cfg) throws IOException {
        this.pool = bounded(256, "paxos-drive-" + id); this.ioPool = bounded(96, "paxos-io-" + id);
        this.id = id; this.all = List.copyOf(all); this.majority = all.size() / 2 + 1; this.tx = tx; this.sm = sm; this.snaps = snaps; this.cfg = cfg;
        this.log = new DurableLog(logDir, fsync);
        DurableLog.State st = log.load();
        promised = st.promised; first = st.first; accepted = st.accepted; chosen = st.chosen;
        for (Acc a : accepted.values()) promised = Math.max(promised, a.ballot());
        maxSeen = promised;
        long c = sm.recover();
        if (c < first - 1) {
            if (!restoreLatest(first - 1)) throw new IllegalStateException("log truncated before " + first + " but no snapshot covers it");
            c = applied;
        } else applied = c;
        lastSnap = c;
        long from0 = Math.max(first, c - cfg.retain);
        if (c >= from0) for (Map.Entry<Long, byte[]> e : chosen.subMap(from0, true, c, true).entrySet()) sm.primeDedup(e.getKey(), Cmd.decode(e.getValue()));
        advance();
        catchUp = new Thread(this::catchUpLoop, "catchup-" + id);
        catchUp.setDaemon(true); catchUp.start();
    }

    // ------------------------------------------------------------------ RPC handlers
    public Msg handle(Msg m) {
        if (closed) throw new IllegalStateException("closed");
        switch (m.type) {
            case Msg.PREPARE: return onPrepare(m);
            case Msg.ACCEPT: return onAccept(m);
            case Msg.COMMIT: {
                synchronized (lock) { markChosen(m.slot, m.data); hint(m.from); }
                advance();
                Msg r = new Msg(Msg.REPLY, id); r.ok = true; return r;
            }
            case Msg.FETCH: return onFetch(m);
            case Msg.FORWARD: return onForward(m);
            default: throw new IllegalArgumentException("bad type " + m.type);
        }
    }

    private void hint(int from) { leaderHint = from; hintAt = System.currentTimeMillis(); }

    private Msg onPrepare(Msg m) {
        synchronized (lock) {
            Msg r = new Msg(Msg.PROMISE, id);
            if (m.slot < first) { r.ok = false; r.ballot = promised; r.extra = first; return r; } // truncated: cannot vouch for slots < first; proposer must catch up
            if (m.ballot > promised) {
                promised = m.ballot; log.promise(promised);
                if (m.ballot > myBallot) leading = false;
                hint(m.from);
                TreeMap<Long, Msg.Ent> out = new TreeMap<>();
                for (Map.Entry<Long, Acc> e : accepted.tailMap(m.slot).entrySet()) out.put(e.getKey(), new Msg.Ent(e.getKey(), e.getValue().ballot(), e.getValue().data()));
                for (Map.Entry<Long, byte[]> e : chosen.tailMap(m.slot).entrySet()) out.put(e.getKey(), new Msg.Ent(e.getKey(), Long.MAX_VALUE, e.getValue()));
                r.ok = true; r.ents = new ArrayList<>(out.values());
            } else { r.ok = false; r.ballot = promised; }
            return r;
        }
    }

    private Msg onAccept(Msg m) {
        synchronized (lock) {
            Msg r = new Msg(Msg.ACCEPTED, id);
            if (m.slot < first) { r.ok = false; r.ballot = promised; r.extra = first; return r; }
            byte[] known = chosen.get(m.slot);
            if (known != null) { r.ok = Arrays.equals(known, m.data); r.ballot = promised; return r; } // chosen value is immutable
            if (m.ballot >= promised) {
                promised = m.ballot;
                if (m.ballot > myBallot) leading = false;
                if (m.slot > applied) { accepted.put(m.slot, new Acc(m.ballot, m.data)); log.accept(m.slot, m.ballot, m.data); }
                hint(m.from);
                r.ok = true;
            } else { r.ok = false; r.ballot = promised; }
            return r;
        }
    }

    private Msg onFetch(Msg m) {
        synchronized (lock) {
            Msg r = new Msg(Msg.CHUNK, id);
            if (m.slot < first) { r.ok = false; r.extra = first; return r; }
            List<Msg.Ent> l = new ArrayList<>();
            for (long s = m.slot; l.size() < cfg.chunk; s++) { byte[] d = chosen.get(s); if (d == null) break; l.add(new Msg.Ent(s, 0, d)); }
            r.ok = true; r.ents = l;
            return r;
        }
    }

    private Msg onForward(Msg m) {
        Msg r = new Msg(Msg.REPLY, id);
        try { r.extra = submit(Cmd.decode(m.data), false).get(cfg.opTimeoutMs, TimeUnit.MILLISECONDS); r.slot = applied; r.ok = true; } // r.slot: leader's applied index (>= the command's slot)
        catch (Exception e) { r.ok = false; }
        return r;
    }

    // ------------------------------------------------------------------ learner / state machine
    private void markChosen(long slot, byte[] d) { // lock held
        if (slot < first || slot <= applied || chosen.containsKey(slot)) return;
        chosen.put(slot, d); accepted.remove(slot); log.chosen(slot, d);
    }

    private void advance() {
        synchronized (applyLock) {
            while (!closed) {
                long next = applied + 1; byte[] d;
                synchronized (lock) { d = chosen.get(next); }
                if (d == null) break;
                Cmd c = Cmd.decode(d);
                long res;
                try { res = sm.apply(next, c); }
                catch (Throwable t) {
                    if (!closed) { fatalErrors.incrementAndGet(); closed = true; logSink.accept("fatal_apply_failure slot=" + next + " err=" + t); new Thread(onFatal, "fatal").start(); }
                    return;
                }
                applied = next;
                CompletableFuture<Long> f = pending.remove(ReplayState.key(c));
                if (f != null) f.complete(res);
            }
        }
        maybeSnapshot();
    }

    private void syncTo(int peer, long target, long deadlineNanos) {
        while (applied < target && !closed && System.nanoTime() < deadlineNanos) {
            try { fetchFrom(peer); } catch (IOException ignore) { }
            if (applied < target) { try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; } }
        }
    }

    private void fetchFrom(int peer) throws IOException {
        Msg m = new Msg(Msg.FETCH, id); m.slot = applied + 1;
        Msg r = tx.call(peer, m);
        if (!r.ok) { if (r.extra > 0 && restoreLatest(Math.max(r.extra - 1, applied + 1))) advance(); return; }
        synchronized (lock) { for (Msg.Ent e : r.ents) markChosen(e.slot(), e.data()); }
        advance();
    }

    private void catchUpLoop() {
        Random rnd = new Random(id * 7919L);
        while (!closed) {
            try {
                Thread.sleep(cfg.catchUpMs);
                List<Integer> others = new ArrayList<>(all); others.remove((Integer) id);
                if (others.isEmpty()) continue;
                fetchFrom(others.get(rnd.nextInt(others.size())));
            } catch (InterruptedException e) { return; } catch (Throwable ignore) { /* peer down: retry next tick */ }
        }
    }

    // ------------------------------------------------------------------ snapshots & log truncation
    private volatile long nextSnapAttemptMs;
    public final AtomicLong snapshotFailures = new AtomicLong();
    public volatile String lastSnapshotError = "";
    /** Receives human-readable operational events (snapshot failures, fatal errors); NodeServer routes it to structured logs. */
    public volatile java.util.function.Consumer<String> logSink = m -> { };

    private void maybeSnapshot() {
        if (snaps == null || cfg.snapEvery <= 0 || closed) return;
        if (applied - lastSnap < cfg.snapEvery || System.currentTimeMillis() < nextSnapAttemptMs) return;
        if (!snapping.compareAndSet(false, true)) return;
        try {
            pool.execute(() -> {
                try { doSnapshot(); nextSnapAttemptMs = 0; }
                catch (Exception e) {   // target unavailable: keep the log (no truncation), retry after snapRetryMs
                    snapshotFailures.incrementAndGet(); lastSnapshotError = String.valueOf(e);
                    nextSnapAttemptMs = System.currentTimeMillis() + cfg.snapRetryMs;
                    logSink.accept("snapshot_failed: " + e);
                } finally { snapping.set(false); }
            });
        } catch (RejectedExecutionException e) { snapping.set(false); }
    }

    public void doSnapshot() throws IOException {
        if (closed) return;
        Path tmp = Files.createTempFile("rbsnap", ".bin");
        try {
            long idx = sm.snapshotTo(tmp);
            if (closed) return;
            snaps.save(idx, tmp); snaps.prune(cfg.snapKeep);
            if (closed) return;
            sm.checkpoint();
            lastSnap = idx; snapshots.incrementAndGet();
            truncate(idx - cfg.retain + 1);
        } finally { Files.deleteIfExists(tmp); }
    }

    private void truncate(long keepFrom) {
        synchronized (lock) {
            if (closed) return;
            keepFrom = Math.min(keepFrom, applied + 1);
            if (keepFrom <= first) return;
            first = keepFrom;
            accepted.headMap(first).clear(); chosen.headMap(first).clear();
            DurableLog.State s = new DurableLog.State();
            s.promised = promised; s.first = first; s.accepted.putAll(accepted); s.chosen.putAll(chosen);
            log.rewrite(s);
        }
    }

    private boolean restoreLatest(long minIdx) {
        if (snaps == null) return false;
        Path tmp = null;
        try {
            tmp = Files.createTempFile("rbrest", ".bin");
            long idx = snaps.fetchLatest(tmp);
            if (idx < 0 || idx < minIdx) return false;
            synchronized (applyLock) {
                // Re-check under applyLock: advance() may have moved past this snapshot since we downloaded it, and
                // restoring then would ROLL BACK the replica (observed as missing items / wrong DELETE results under chaos).
                if (idx <= applied || closed) return false;
                sm.restoreFrom(tmp);
                synchronized (lock) {
                    restores.incrementAndGet(); // count before publishing the new applied index so observers never see one without the other
                    applied = idx;
                    chosen.headMap(idx + 1).clear(); accepted.headMap(idx + 1).clear();
                    first = Math.max(first, idx + 1);
                    DurableLog.State s = new DurableLog.State();
                    s.promised = promised; s.first = first; s.accepted.putAll(accepted); s.chosen.putAll(chosen);
                    log.rewrite(s);
                }
                lastSnap = idx;
            }
            sm.checkpoint();
            return true;
        } catch (IOException e) { return false; }
        finally { if (tmp != null) try { Files.deleteIfExists(tmp); } catch (IOException ignore) { } }
    }

    // ------------------------------------------------------------------ proposer
    public CompletableFuture<Long> submit(Cmd c) { return submit(c, true); }

    private CompletableFuture<Long> submit(Cmd c, boolean allowForward) {
        ReplayState.Key k = ReplayState.key(c);
        CompletableFuture<Long> f = new CompletableFuture<>();
        CompletableFuture<Long> ex = pending.putIfAbsent(k, f);
        if (ex != null) return ex;
        long deadline = System.nanoTime() + cfg.opTimeoutMs * 1_000_000L;
        pool.execute(() -> drive(c, f, deadline, allowForward));
        return f.orTimeout(cfg.opTimeoutMs, TimeUnit.MILLISECONDS).whenComplete((r, e) -> { if (e != null) pending.remove(k, f); });
    }

    private void drive(Cmd c, CompletableFuture<Long> f, long deadline, boolean allowForward) {
        byte[] enc = c.encode(); int attempt = 0;
        while (!f.isDone() && !closed && System.nanoTime() < deadline) {
            try {
                int h = leaderHint;
                if (allowForward && h >= 0 && h != id && !leading && System.currentTimeMillis() - hintAt < cfg.leaderHintMs) {
                    Msg m = new Msg(Msg.FORWARD, id); m.data = enc;
                    forwards.incrementAndGet();
                    Msg r = tx.call(h, m);
                    if (r.ok) {
                        if (c.type != Cmd.BARRIER) { f.complete(r.extra); return; }
                        // A read fence must not complete until THIS replica has applied the barrier's slot, or the read would be stale.
                        syncTo(h, r.slot, deadline);
                        if (applied >= r.slot) { f.complete(0L); return; }
                        continue;
                    }
                    leaderHint = -1; continue;
                }
                if (!leading && !phase1()) { backoff(attempt++); continue; }
                long slot, b;
                synchronized (lock) { if (!leading) continue; slot = nextSlot++; b = myBallot; }
                if (phase2(b, slot, enc)) return; // future completes when applied
                backoff(attempt++);
            } catch (IOException e) { leaderHint = -1; backoff(attempt++); }
            catch (RuntimeException e) { if (closed) return; backoff(attempt++); }
        }
    }

    private void backoff(int attempt) {
        try { Thread.sleep(ThreadLocalRandom.current().nextInt(5, 15 + Math.min(attempt, 8) * 12)); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private static final class Q { final List<Msg> oks = new ArrayList<>(); long maxReject; }

    private Q quorum(Msg m, int needed) {
        Q q = new Q();
        LinkedBlockingQueue<Msg> res = new LinkedBlockingQueue<>();
        for (int p : all) {
            if (p == id) continue;
            try { ioPool.execute(() -> { try { res.add(tx.call(p, m)); } catch (Throwable e) { res.add(FAIL); } }); } catch (RejectedExecutionException e) { res.add(FAIL); }
        }
        int got = 1, total = all.size();
        try { consume(q, handle(m)); } catch (RuntimeException e) { /* self failed */ }
        long end = System.nanoTime() + cfg.quorumTimeoutMs * 1_000_000L;
        while (got < total && q.oks.size() < needed) {
            Msg r;
            try { r = res.poll(Math.max(1, (end - System.nanoTime()) / 1_000_000), TimeUnit.MILLISECONDS); } catch (InterruptedException e) { break; }
            if (r == null) break;
            got++; consume(q, r);
        }
        return q;
    }

    private static void consume(Q q, Msg r) {
        if (r.type == 0) return;
        if (r.ok) q.oks.add(r); else q.maxReject = Math.max(q.maxReject, r.ballot);
    }

    private boolean phase1() {
        long b, from;
        synchronized (lock) {
            long base = Math.max(Math.max(promised, myBallot), maxSeen);
            b = (((base >> 10) + 1) << 10) | id;
            myBallot = b; leading = false;
            from = applied + 1;
            while (chosen.containsKey(from)) from++;
        }
        phase1Count.incrementAndGet();
        Msg m = new Msg(Msg.PREPARE, id); m.ballot = b; m.slot = from;
        Q q = quorum(m, majority);
        if (q.oks.size() < majority) { synchronized (lock) { maxSeen = Math.max(maxSeen, q.maxReject); } return false; }
        TreeMap<Long, Msg.Ent> best = new TreeMap<>();
        for (Msg r : q.oks) for (Msg.Ent e : r.ents) { Msg.Ent cur = best.get(e.slot()); if (cur == null || e.ballot() > cur.ballot()) best.put(e.slot(), e); }
        long maxSlot = best.isEmpty() ? from - 1 : Math.max(best.lastKey(), from - 1);
        synchronized (lock) { for (long s = from; s <= maxSlot; s++) { Msg.Ent e = best.get(s); if (e != null && e.ballot() == Long.MAX_VALUE) markChosen(s, e.data()); } }
        for (long s = from; s <= maxSlot; s++) {
            Msg.Ent e = best.get(s);
            if (e != null && e.ballot() == Long.MAX_VALUE) continue;
            if (!phase2(b, s, e != null ? e.data() : NOOP)) return false; // recovery is bounded by the pipeline depth of the previous leader
        }
        advance();
        synchronized (lock) {
            if (myBallot != b) return false;
            nextSlot = maxSlot + 1; leading = true;
        }
        hint(id);
        return true;
    }

    private boolean phase2(long b, long slot, byte[] v) {
        Msg m = new Msg(Msg.ACCEPT, id); m.ballot = b; m.slot = slot; m.data = v;
        Q q = quorum(m, majority);
        if (q.oks.size() >= majority) {
            synchronized (lock) { markChosen(slot, v); }
            Msg c = new Msg(Msg.COMMIT, id); c.slot = slot; c.data = v;
            for (int p : all) if (p != id) try { ioPool.execute(() -> { try { tx.call(p, c); } catch (Throwable ignore) { } }); } catch (RejectedExecutionException ignore) { }
            advance();
            return true;
        }
        synchronized (lock) { if (myBallot == b) leading = false; maxSeen = Math.max(maxSeen, q.maxReject); }
        return false;
    }

    // ------------------------------------------------------------------ introspection / lifecycle
    public long applied() { return applied; }
    public boolean isLeading() { return leading; }
    public long firstRetained() { synchronized (lock) { return first; } }
    public long ballot() { synchronized (lock) { return myBallot; } }
    public int retainedEntries() { synchronized (lock) { return chosen.size() + accepted.size(); } }
    public long logBytes() { return log.size(); }

    /** Graceful stop: no interrupts (interrupting a thread inside FileChannel IO closes the channel), drain pools. */
    @Override public void close() {
        closed = true;
        try { catchUp.join(1000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        pool.shutdown(); ioPool.shutdown();
        try { pool.awaitTermination(3, TimeUnit.SECONDS); ioPool.awaitTermination(3, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        pool.shutdownNow(); ioPool.shutdownNow();
        failPending();
        try { log.close(); } catch (IOException ignore) { }
    }

    /** Abrupt stop (simulates kill -9; used by fault injection). */
    public void kill() {
        closed = true; catchUp.interrupt(); pool.shutdownNow(); ioPool.shutdownNow();
        // Wait for in-flight tasks (snapshot, truncation, apply) so a restarted node never races a zombie on the same files.
        try { pool.awaitTermination(5, TimeUnit.SECONDS); ioPool.awaitTermination(5, TimeUnit.SECONDS); catchUp.join(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        failPending();
        try { log.close(); } catch (IOException ignore) { }
    }

    private void failPending() { for (CompletableFuture<Long> f : pending.values()) f.completeExceptionally(new IllegalStateException("node closed")); }
}
