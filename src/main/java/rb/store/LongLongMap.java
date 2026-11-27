package rb.store;

import java.util.Arrays;

/** Open-addressing long->long map (linear probing, backward-shift delete). ~32 B/entry vs ~100 B for HashMap<Long,Long>. Not thread-safe. */
public final class LongLongMap {
    public static final long EMPTY = Long.MIN_VALUE; // reserved key
    public static final long NONE = -1;              // returned for "absent"; stored values must be >= 0
    public interface Visitor { void visit(long key, long val); }
    private long[] k, v;
    private int size, mask;

    public LongLongMap() { alloc(1024); }
    private void alloc(int cap) { k = new long[cap]; Arrays.fill(k, EMPTY); v = new long[cap]; mask = cap - 1; size = 0; }
    private int home(long key) { return (int) ((key * 0x9E3779B97F4A7C15L) >>> 32) & mask; }

    public int size() { return size; }
    public void clear() { alloc(1024); }

    public long get(long key) {
        int i = home(key);
        while (k[i] != EMPTY) { if (k[i] == key) return v[i]; i = (i + 1) & mask; }
        return NONE;
    }

    public long put(long key, long val) {
        if (key == EMPTY) throw new IllegalArgumentException("reserved key");
        if ((size + 1) * 2 > k.length) grow();
        int i = home(key);
        while (k[i] != EMPTY) {
            if (k[i] == key) { long old = v[i]; v[i] = val; return old; }
            i = (i + 1) & mask;
        }
        k[i] = key; v[i] = val; size++;
        return NONE;
    }

    public long remove(long key) {
        int i = home(key);
        while (k[i] != EMPTY && k[i] != key) i = (i + 1) & mask;
        if (k[i] == EMPTY) return NONE;
        long old = v[i];
        int j = i;
        for (;;) {
            j = (j + 1) & mask;
            if (k[j] == EMPTY) break;
            int h = home(k[j]);
            boolean move = (i <= j) ? (h <= i || h > j) : (h <= i && h > j);
            if (move) { k[i] = k[j]; v[i] = v[j]; i = j; }
        }
        k[i] = EMPTY; size--;
        return old;
    }

    public void forEach(Visitor f) { for (int i = 0; i < k.length; i++) if (k[i] != EMPTY) f.visit(k[i], v[i]); }

    private void grow() {
        long[] ok = k, ov = v;
        alloc(ok.length * 2);
        for (int i = 0; i < ok.length; i++) if (ok[i] != EMPTY) put(ok[i], ov[i]);
    }
}
