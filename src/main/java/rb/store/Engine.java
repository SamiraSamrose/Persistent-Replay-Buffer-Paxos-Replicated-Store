package rb.store;

import java.util.function.BiConsumer;

/** Persistent (or in-memory) long-keyed blob store. Implementations are thread-safe and wrap IO errors in UncheckedIOException. */
public interface Engine extends AutoCloseable {
    void put(long key, byte[] value);
    byte[] get(long key);
    void delete(long key);
    /** Visit every live entry. */
    void scan(BiConsumer<Long, byte[]> fn);
    /** Drop everything. */
    void clear();
    /** Force data to stable storage. */
    void sync();
    long approxBytes();
    @Override void close();
}
