package rb.buffer;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/** Non-replicated single-node buffer over the same state machine: the baseline for benchmarks. */
public final class LocalBuffer implements Buffer {
    private final ReplayState sm;
    private final AtomicLong slot = new AtomicLong();
    private final int window;
    public LocalBuffer(ReplayState sm, int sampleWindow) { this.sm = sm; this.window = sampleWindow; }

    public CompletableFuture<Long> push(byte[] data, float priority) {
        Cmd c = Cmd.push(data, priority);
        synchronized (sm) { return CompletableFuture.completedFuture(sm.apply(slot.getAndIncrement(), c)); }
    }
    public CompletableFuture<byte[]> get(long id) { return CompletableFuture.completedFuture(sm.get(id)); }
    public CompletableFuture<List<Item>> sample(int n, Strategy s) { return CompletableFuture.completedFuture(sm.sample(n, s, window)); }
    public CompletableFuture<Boolean> delete(long id) {
        Cmd c = Cmd.delete(id);
        synchronized (sm) { return CompletableFuture.completedFuture(sm.apply(slot.getAndIncrement(), c) == 1); }
    }
    public long size() { return sm.size(); }
    public void close() { sm.store().close(); }
}
