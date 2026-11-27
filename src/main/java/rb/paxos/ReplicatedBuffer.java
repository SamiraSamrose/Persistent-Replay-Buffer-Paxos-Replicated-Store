package rb.paxos;

import rb.buffer.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

/**
 * Linearizable replay buffer: writes are Paxos commands; reads (get/sample) first commit a BARRIER through the log
 * (batched: all reads waiting while one barrier is in flight share the next one) and then read local state.
 */
public final class ReplicatedBuffer implements Buffer {
    private final PaxosNode node; private final ReplayState sm; private final int window;
    private final Executor io = Executors.newFixedThreadPool(32, r -> { Thread t = new Thread(r, "rb-read"); t.setDaemon(true); return t; });
    private final Object rl = new Object();
    private List<CompletableFuture<Void>> waiting = new ArrayList<>();
    private boolean inflight;

    public ReplicatedBuffer(PaxosNode node, ReplayState sm, int sampleWindow) { this.node = node; this.sm = sm; this.window = sampleWindow; }
    public PaxosNode node() { return node; }
    public ReplayState state() { return sm; }

    public CompletableFuture<Long> push(byte[] data, float priority) { return push(data, priority, UUID.randomUUID()); }
    public CompletableFuture<Boolean> delete(long id) { return delete(id, UUID.randomUUID()); }
    /** Idempotent variants: re-submitting the same requestId (client retry) yields the first application's result. */
    public CompletableFuture<Long> push(byte[] data, float priority, UUID requestId) { return node.submit(Cmd.push(data, priority, requestId)); }
    public CompletableFuture<Boolean> delete(long id, UUID requestId) { return node.submit(Cmd.delete(id, requestId)).thenApply(r -> r == 1); }
    public CompletableFuture<byte[]> get(long id) { return barrier().thenApplyAsync(v -> sm.get(id), io); }
    public CompletableFuture<List<Item>> sample(int n, Strategy s) { return barrier().thenApplyAsync(v -> sm.sample(n, s, window), io); }
    public long size() { return sm.size(); }

    private CompletableFuture<Void> barrier() {
        CompletableFuture<Void> f = new CompletableFuture<>();
        boolean start;
        synchronized (rl) { waiting.add(f); start = !inflight; if (start) inflight = true; }
        if (start) launch();
        return f;
    }

    private void launch() {
        List<CompletableFuture<Void>> batch;
        synchronized (rl) { batch = waiting; waiting = new ArrayList<>(); }
        node.submit(Cmd.barrier()).whenComplete((r, e) -> {
            for (CompletableFuture<Void> f : batch) { if (e == null) f.complete(null); else f.completeExceptionally(e); }
            boolean again;
            synchronized (rl) { again = !waiting.isEmpty(); if (!again) inflight = false; }
            if (again) launch();
        });
    }

    /** Graceful stop: flush the cache and close the engine. */
    public void close() { node.close(); sm.store().close(); }
    /** Crash stop: lose the dirty cache, no flush (kill -9). */
    public void kill() { node.kill(); sm.store().abandon(); }
}
