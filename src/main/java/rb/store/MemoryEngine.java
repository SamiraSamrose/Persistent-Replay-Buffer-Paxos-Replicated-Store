package rb.store;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

public final class MemoryEngine implements Engine {
    private final Map<Long, byte[]> m = new ConcurrentHashMap<>();
    public void put(long k, byte[] v) { m.put(k, v); }
    public byte[] get(long k) { return m.get(k); }
    public void delete(long k) { m.remove(k); }
    public void scan(BiConsumer<Long, byte[]> fn) { m.forEach(fn); }
    public void clear() { m.clear(); }
    public void sync() {}
    public long approxBytes() { long s = 0; for (byte[] b : m.values()) s += b.length; return s; }
    public void close() {}
}
