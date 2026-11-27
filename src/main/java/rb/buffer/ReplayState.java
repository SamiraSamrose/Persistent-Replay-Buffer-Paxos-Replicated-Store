package rb.buffer;

import rb.store.LongLongMap;
import rb.store.TieredStore;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Deterministic replay-buffer state machine (applied identically on every replica) plus the sampling index.
 * Item ids are the Paxos slot of the PUSH, so every replica assigns the same id without extra coordination.
 * Capacity overflow evicts the oldest live item (FIFO) deterministically. Payload bytes live in the TieredStore;
 * only ~40 B/item of index (ids, priorities, positions, queue) stays on heap.
 *
 * Replay from an older checkpoint is idempotent (absolute per-key writes in log order), which is what makes
 * fuzzy snapshots and write-back caching safe.
 */
public final class ReplayState {
    public record Key(long hi, long lo) {}
    private static final int DEDUP_MAX = 200_000;
    private static final int SNAP_MAGIC = 0x52425331;

    private final TieredStore store;
    private final int capacity;
    private final double alpha;
    private final Random rng = new Random();
    private final ReentrantReadWriteLock restoreLock = new ReentrantReadWriteLock(); // readers exclude a snapshot restore in progress

    // ---- index (guarded by this) ----
    private long[] ids = new long[1024];
    private float[] pri = new float[1024];
    private int n;
    private final LongLongMap pos = new LongLongMap();
    private long[] q = new long[1024];           // circular FIFO of ids in push order (lazy deletion)
    private int qHead, qSize;
    private double[] bit, w;                      // lazy Fenwick tree for proportional sampling
    private long applied = -1;
    // ---- consistent-snapshot support: while a snapshot streams, ids captured at its index but not yet written are protected ----
    private final Object snapLock = new Object();
    private long[] snapSid; private boolean[] snapDone;                       // guarded by this
    private final Map<Long, byte[]> snapRetained = new HashMap<>();           // guarded by this
    private final LinkedHashMap<Key, Long> dedup = new LinkedHashMap<>() {
        @Override protected boolean removeEldestEntry(Map.Entry<Key, Long> e) { return size() > DEDUP_MAX; }
    };

    /** Test hook: called with (slot, result) for every freshly applied (non-deduplicated) PUSH/DELETE; used to detect replica divergence. */
    /** Diagnostic: snapshot found no payload for an id that is still live in the index (would silently drop the item from the snapshot). */
    public static final java.util.concurrent.atomic.AtomicLong NULL_LIVE = new java.util.concurrent.atomic.AtomicLong();
    public interface Trace { void on(long slot, long result, Cmd cmd, boolean deduped); }
    public volatile Trace trace;

    public ReplayState(TieredStore store, int capacity, double alpha) { this.store = store; this.capacity = capacity; this.alpha = alpha; }

    public static Key key(Cmd c) { return new Key(c.hi, c.lo); }
    public synchronized long applied() { return applied; }
    public synchronized int size() { return n; }
    public TieredStore store() { return store; }

    // ---------- state machine ----------
    public synchronized long apply(long slot, Cmd c) {
        long r = 0;
        switch (c.type) {
            case Cmd.PUSH -> {
                Long prev = dedup.get(key(c));
                if (prev != null) { r = prev; if (trace != null) trace.on(slot, r, c, true); break; }
                r = slot;
                store.put(slot, enc(c.priority, c.payload));
                if (pos.get(slot) == LongLongMap.NONE) idxAdd(slot, c.priority);
                while (n > capacity) { long old = popOldest(); if (old < 0) break; dropItem(old); }
                dedup.put(key(c), r);
                if (trace != null) trace.on(slot, r, c, false);
            }
            case Cmd.DELETE -> {
                Long prev = dedup.get(key(c));
                if (prev != null) { r = prev; if (trace != null) trace.on(slot, r, c, true); break; }
                r = dropItem(c.target) ? 1 : 0;
                dedup.put(key(c), r);
                if (trace != null) trace.on(slot, r, c, false);
            }
            default -> {}
        }
        applied = slot;
        return r;
    }

    /** Used after restart to re-learn recently applied command ids from the retained log. */
    public synchronized void primeDedup(long slot, Cmd c) {
        if (c.type == Cmd.PUSH) dedup.putIfAbsent(key(c), slot);
        else if (c.type == Cmd.DELETE) dedup.putIfAbsent(key(c), 1L);
    }

    /** Exception-safe: the store is touched first and the index last, so a failure leaves state untouched and a retry gives the right answer. */
    private boolean dropItem(long id) {
        if (pos.get(id) == LongLongMap.NONE) return false;
        if (snapSid != null) {                                               // a snapshot is streaming: keep what it still needs
            int k = Arrays.binarySearch(snapSid, id);
            if (k >= 0 && !snapDone[k]) { byte[] v = store.get(id); if (v != null) snapRetained.put(id, v); }
        }
        store.delete(id);
        idxRemove(id);
        return true;
    }

    private static byte[] enc(float p, byte[] data) { return ByteBuffer.allocate(4 + data.length).putFloat(p).put(data).array(); }

    // ---------- reads ----------
    public byte[] get(long id) {
        restoreLock.readLock().lock();
        try {
            synchronized (this) { if (pos.get(id) == LongLongMap.NONE) return null; }
            byte[] v = store.get(id);
            return v == null ? null : Arrays.copyOfRange(v, 4, v.length);
        } finally { restoreLock.readLock().unlock(); }
    }

    public List<Item> sample(int count, Strategy s, int window) {
        restoreLock.readLock().lock();
        try {
            long[] picked;
            synchronized (this) { picked = pick(count, s, window); }
            List<Item> out = new ArrayList<>(picked.length);
            for (long id : picked) {
                byte[] v = store.get(id);
                if (v == null) continue; // deleted concurrently
                out.add(new Item(id, ByteBuffer.wrap(v).getFloat(), Arrays.copyOfRange(v, 4, v.length)));
            }
            return out;
        } finally { restoreLock.readLock().unlock(); }
    }

    private long[] pick(int count, Strategy s, int window) {
        if (n == 0 || count <= 0) return new long[0];
        long[] out = new long[count];
        int got = 0;
        switch (s) {
            case UNIFORM -> { for (; got < count; got++) out[got] = ids[rng.nextInt(n)]; }
            case PRIORITIZED -> {
                ensureFenwick();
                double total = prefix(n - 1);
                for (; got < count; got++) {
                    int p = total <= 0 ? rng.nextInt(n) : Math.min(n - 1, find(rng.nextDouble() * total));
                    out[got] = ids[p];
                }
            }
            case RECENT -> {
                int win = Math.max(1, Math.min(window, qSize));
                int tries = count * 8 + 16;
                while (got < count && tries-- > 0) {
                    long id = q[(qHead + qSize - 1 - rng.nextInt(win)) & (q.length - 1)];
                    if (pos.get(id) != LongLongMap.NONE) out[got++] = id;
                }
            }
        }
        return got == count ? out : Arrays.copyOf(out, got);
    }

    // ---------- index internals ----------
    private double weight(float p) { return Math.pow(Math.max(p, 1e-6f), alpha); }

    private void idxAdd(long id, float p) {
        if (n == ids.length) { ids = Arrays.copyOf(ids, n * 2); pri = Arrays.copyOf(pri, n * 2); }
        ids[n] = id; pri[n] = p; pos.put(id, n);
        if (bit != null && n < w.length) setWeight(n, weight(p));
        n++;
        if (qSize == q.length) growQueue();
        q[(qHead + qSize++) & (q.length - 1)] = id;
        if (qSize > 2L * n + 4096) compactQueue();
    }

    private boolean idxRemove(long id) {
        long pv = pos.remove(id);
        if (pv == LongLongMap.NONE) return false;
        int p = (int) pv, last = n - 1;
        if (p != last) {
            ids[p] = ids[last]; pri[p] = pri[last]; pos.put(ids[p], p);
            if (bit != null) setWeight(p, w[last]);
        }
        if (bit != null) setWeight(last, 0);
        n--;
        return true;
    }

    private long popOldest() {
        while (qSize > 0) {
            long id = q[qHead]; qHead = (qHead + 1) & (q.length - 1); qSize--;
            if (pos.get(id) != LongLongMap.NONE) return id;
        }
        return -1;
    }

    private void growQueue() {
        long[] nq = new long[q.length * 2];
        for (int i = 0; i < qSize; i++) nq[i] = q[(qHead + i) & (q.length - 1)];
        q = nq; qHead = 0;
    }

    private void compactQueue() {
        long[] nq = new long[Math.max(1024, Integer.highestOneBit(Math.max(n, 1)) * 2)];
        int m = 0;
        for (int i = 0; i < qSize; i++) { long id = q[(qHead + i) & (q.length - 1)]; if (pos.get(id) != LongLongMap.NONE) nq[m++] = id; }
        q = nq; qHead = 0; qSize = m;
    }

    private void ensureFenwick() {
        if (bit != null) return;
        bit = new double[capacity + 4]; w = new double[capacity + 3];
        for (int p = 0; p < n; p++) setWeight(p, weight(pri[p]));
    }
    private void setWeight(int p, double nw) {
        double d = nw - w[p];
        if (d == 0) return;
        w[p] = nw;
        for (int i = p + 1; i < bit.length; i += i & -i) bit[i] += d;
    }
    private double prefix(int p) { double s = 0; for (int i = p + 1; i > 0; i -= i & -i) s += bit[i]; return s; }
    private int find(double r) {
        int p = 0;
        for (int pw = Integer.highestOneBit(bit.length - 1); pw > 0; pw >>= 1) {
            int nx = p + pw;
            if (nx < bit.length && bit[nx] <= r) { p = nx; r -= bit[nx]; }
        }
        return p;
    }

    // ---------- recovery / snapshots ----------
    /** Rebuild the index from the engine and return the engine's checkpoint (-1 if none). */
    public synchronized long recover() {
        long c = store.loadCheckpoint();
        List<long[]> items = new ArrayList<>();
        store.scan((k, v) -> items.add(new long[]{k, Float.floatToIntBits(ByteBuffer.wrap(v).getFloat())}));
        items.sort(Comparator.comparingLong(a -> a[0]));
        for (long[] it : items) idxAdd(it[0], Float.intBitsToFloat((int) it[1]));
        applied = c;
        return c;
    }

    public void checkpoint() { long idx; synchronized (this) { idx = applied; } store.checkpoint(idx); }

    /**
     * Exact snapshot as of the returned index. Only ids + dedup are copied under the lock; payloads stream afterwards without stalling
     * apply. A DELETE/eviction that races with streaming stashes the payload of any not-yet-written id first (see dropItem), so the
     * file is precisely the state at idx. (An earlier "fuzzy" version let a restored replica run slightly ahead of the log, which made it
     * return wrong DELETE results to waiting clients -- found by the chaos harness.)
     */
    public long snapshotTo(Path file) throws IOException {
        synchronized (snapLock) {
            long idx; long[] sid; float[] spri; List<Map.Entry<Key, Long>> dd;
            synchronized (this) {
                idx = applied;
                sid = Arrays.copyOf(ids, n); Arrays.sort(sid);
                spri = new float[n];
                for (int i = 0; i < n; i++) spri[i] = pri[(int) pos.get(sid[i])];
                dd = new ArrayList<>(dedup.entrySet());
                snapSid = sid; snapDone = new boolean[n]; snapRetained.clear();
            }
            try (DataOutputStream o = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(file), 1 << 16))) {
                o.writeInt(SNAP_MAGIC); o.writeLong(idx);
                o.writeInt(dd.size());
                for (var e : dd) { o.writeLong(e.getKey().hi()); o.writeLong(e.getKey().lo()); o.writeLong(e.getValue()); }
                o.writeInt(sid.length);
                for (int i = 0; i < sid.length; i++) {
                    byte[] v;
                    synchronized (this) { v = snapRetained.remove(sid[i]); if (v == null) v = store.get(sid[i]); snapDone[i] = true; }
                    o.writeLong(sid[i]); o.writeFloat(spri[i]);
                    if (v == null) { NULL_LIVE.incrementAndGet(); o.writeInt(-1); } else { o.writeInt(v.length - 4); o.write(v, 4, v.length - 4); }
                }
            } finally {
                synchronized (this) { snapSid = null; snapDone = null; snapRetained.clear(); }
            }
            return idx;
        }
    }

    /** Replace all state with the snapshot; returns the snapshot's index. */
    public long restoreFrom(Path file) throws IOException {
        restoreLock.writeLock().lock();
        try { return restoreLocked(file); } finally { restoreLock.writeLock().unlock(); }
    }

    private synchronized long restoreLocked(Path file) throws IOException {
        store.clear();
        n = 0; pos.clear(); qHead = qSize = 0; bit = null; w = null; dedup.clear();
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file), 1 << 16))) {
            if (in.readInt() != SNAP_MAGIC) throw new IOException("bad snapshot");
            long idx = in.readLong();
            int nd = in.readInt();
            for (int i = 0; i < nd; i++) dedup.put(new Key(in.readLong(), in.readLong()), in.readLong());
            int ni = in.readInt();
            for (int i = 0; i < ni; i++) {
                long id = in.readLong(); float p = in.readFloat(); int len = in.readInt();
                if (len < 0) continue;
                byte[] d = new byte[len]; in.readFully(d);
                store.put(id, enc(p, d));
                idxAdd(id, p);
            }
            applied = idx;
            return idx;
        }
    }

    /** Order-independent digest of live state (ids, priorities, payloads) for replica-convergence checks. */
    public String stateHash() {
        long[] sid; synchronized (this) { sid = Arrays.copyOf(ids, n); }
        Arrays.sort(sid);
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            for (long id : sid) {
                byte[] v = store.get(id);
                if (v == null) continue;
                md.update(ByteBuffer.allocate(8).putLong(id).array()); md.update(v);
            }
            return HexFormat.of().formatHex(md.digest()).substring(0, 16);
        } catch (Exception e) { throw new RuntimeException(e); }
    }
}
