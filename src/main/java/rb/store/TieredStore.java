package rb.store;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;

/**
 * Write-back LRU cache over an Engine.
 *  - backing == null            : MEMORY mode (unbounded heap map; the baseline that OOMs)
 *  - backing != null, bytes == 0: DISK mode (write-through, no cache)
 *  - backing != null, bytes  > 0: HYBRID mode (writes land in cache as dirty, flushed on eviction / periodic tick / checkpoint)
 * Write-back is safe here because the Paxos log is the WAL: after a crash the replica replays the log from its last checkpoint.
 */
public final class TieredStore implements AutoCloseable {
    private static final long META_KEY = -1; // checkpoint index lives in the engine under a negative key
    private static final int OVERHEAD = 64;

    private static final class Entry { final byte[] v; boolean dirty; Entry(byte[] v, boolean d) { this.v = v; this.dirty = d; } }

    private final Engine backing;
    private final long maxBytes;
    private final LinkedHashMap<Long, Entry> lru = new LinkedHashMap<>(1024, 0.75f, true);
    private final ReentrantLock lock = new ReentrantLock();
    private long bytes, gen;
    private int dirty;
    private volatile boolean closed;
    private Thread flusher;
    public final AtomicLong hits = new AtomicLong(), misses = new AtomicLong(), evictions = new AtomicLong(), flushed = new AtomicLong();

    public TieredStore(Engine backing, long maxBytes, long flushIntervalMs) {
        this.backing = backing; this.maxBytes = maxBytes;
        if (backing != null && maxBytes > 0 && flushIntervalMs > 0) {
            flusher = new Thread(() -> {
                while (!closed) {
                    try { Thread.sleep(flushIntervalMs); if (!closed) flushDirty(); } catch (InterruptedException e) { return; } catch (RuntimeException e) { /* keep going */ }
                }
            }, "tiered-flusher");
            flusher.setDaemon(true); flusher.start();
        }
    }

    private static long cost(byte[] v) { return v.length + OVERHEAD; }

    public void put(long id, byte[] v) {
        if (backing != null && maxBytes == 0) { backing.put(id, v); return; }
        lock.lock();
        try {
            Entry old = lru.put(id, new Entry(v, backing != null));
            if (old != null) { bytes -= cost(old.v); if (old.dirty) dirty--; }
            bytes += cost(v);
            if (backing != null) dirty++;
            evict();
        } finally { lock.unlock(); }
    }

    public byte[] get(long id) {
        if (backing != null && maxBytes == 0) return backing.get(id);
        long g;
        lock.lock();
        try {
            Entry e = lru.get(id);
            if (e != null) { hits.incrementAndGet(); return e.v; }
            misses.incrementAndGet();
            if (backing == null) return null;
            g = gen;
        } finally { lock.unlock(); }
        byte[] v = backing.get(id);
        if (v == null) return null;
        lock.lock();
        try {
            // only install if no delete happened meanwhile (avoids resurrecting a deleted entry in cache)
            if (g == gen && !lru.containsKey(id)) { lru.put(id, new Entry(v, false)); bytes += cost(v); evict(); }
        } finally { lock.unlock(); }
        return v;
    }

    public void delete(long id) {
        if (backing != null && maxBytes == 0) { backing.delete(id); return; }
        lock.lock();
        try {
            gen++;
            Entry e = lru.remove(id);
            if (e != null) { bytes -= cost(e.v); if (e.dirty) dirty--; }
            if (backing != null) backing.delete(id); // no-op if absent; needed when an older copy was flushed before a crash
        } finally { lock.unlock(); }
    }

    private void evict() {
        if (backing == null) return;
        while (bytes > maxBytes && !lru.isEmpty()) {
            Iterator<Map.Entry<Long, Entry>> it = lru.entrySet().iterator();
            Map.Entry<Long, Entry> e = it.next();
            if (e.getValue().dirty) { backing.put(e.getKey(), e.getValue().v); dirty--; flushed.incrementAndGet(); }
            bytes -= cost(e.getValue().v);
            it.remove();
            evictions.incrementAndGet();
        }
    }

    public void flushDirty() {
        if (backing == null) return;
        lock.lock();
        try {
            if (dirty == 0) return;
            for (Map.Entry<Long, Entry> e : lru.entrySet()) {
                Entry en = e.getValue();
                if (en.dirty) { backing.put(e.getKey(), en.v); en.dirty = false; flushed.incrementAndGet(); }
            }
            dirty = 0;
        } finally { lock.unlock(); }
    }

    /** Flush everything, then durably record that the engine reflects the log up to (at least) appliedIndex. */
    public void checkpoint(long appliedIndex) {
        if (backing == null) return;
        flushDirty();
        backing.put(META_KEY, ByteBuffer.allocate(8).putLong(appliedIndex).array());
        backing.sync();
    }

    public long loadCheckpoint() {
        if (backing == null) return -1;
        byte[] b = backing.get(META_KEY);
        return b == null ? -1 : ByteBuffer.wrap(b).getLong();
    }

    /** Visit all stored items (ids >= 0). */
    public void scan(BiConsumer<Long, byte[]> fn) {
        if (backing == null) { lock.lock(); try { lru.forEach((k, e) -> fn.accept(k, e.v)); } finally { lock.unlock(); } return; }
        flushDirty();
        backing.scan((k, v) -> { if (k >= 0) fn.accept(k, v); });
    }

    public void clear() {
        lock.lock();
        try { gen++; lru.clear(); bytes = 0; dirty = 0; if (backing != null) backing.clear(); } finally { lock.unlock(); }
    }

    public long cacheBytes() { return bytes; }
    public int cacheEntries() { lock.lock(); try { return lru.size(); } finally { lock.unlock(); } }
    public int dirtyEntries() { return dirty; }
    public long backingBytes() { return backing == null ? 0 : backing.approxBytes(); }

    /** Simulate a process kill: drop the dirty cache without flushing. */
    public void abandon() { closed = true; joinFlusher(); if (backing != null) backing.close(); }

    // never interrupt the flusher: an interrupt during FileChannel IO would close the engine's channel
    private void joinFlusher() { if (flusher != null) try { flusher.join(1000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } }

    @Override public void close() {
        closed = true;
        joinFlusher();
        flushDirty();
        lock.lock(); try { lru.clear(); bytes = 0; dirty = 0; } finally { lock.unlock(); } // release heap
        if (backing != null) backing.close();
    }
}
