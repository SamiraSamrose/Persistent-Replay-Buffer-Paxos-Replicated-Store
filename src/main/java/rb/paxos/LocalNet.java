package rb.paxos;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/** In-process network with fault injection: node down, partitions, message drop/duplication/delay. Messages go through the real wire encoding. */
public final class LocalNet {
    private final Map<Integer, Function<Msg, Msg>> handlers = new ConcurrentHashMap<>();
    private final Set<Integer> down = ConcurrentHashMap.newKeySet();
    private volatile Map<Integer, Integer> group = Map.of();
    // Handlers run on these threads, never on the caller's: a real RPC never executes the callee on the caller's thread, and interrupting a
    // thread inside FileChannel IO closes the channel (that corrupted healthy nodes whenever a *different* node was killed).
    private final ExecutorService calleePool = Executors.newCachedThreadPool(r -> { Thread t = new Thread(r, "localnet-callee"); t.setDaemon(true); return t; });
    public volatile double drop, dup; public volatile int maxDelayMs;
    public final AtomicLong dropped = new AtomicLong(), duplicated = new AtomicLong(), partitionedCalls = new AtomicLong();

    public void register(int id, Function<Msg, Msg> h) { handlers.put(id, h); down.remove(id); }
    public void unregister(int id) { handlers.remove(id); down.add(id); }
    public Transport endpoint(int self) { return (to, m) -> deliver(self, to, m); }

    /** Nodes in different groups cannot talk; nodes absent from every group are isolated. */
    public void partition(List<Set<Integer>> groups) {
        Map<Integer, Integer> g = new HashMap<>();
        for (int i = 0; i < groups.size(); i++) for (int id : groups.get(i)) g.put(id, i);
        group = g;
    }
    public void heal() { group = Map.of(); drop = 0; dup = 0; maxDelayMs = 0; }

    private boolean connected(int a, int b) {
        Map<Integer, Integer> g = group;
        if (g.isEmpty()) return true;
        Integer ga = g.get(a), gb = g.get(b);
        return ga != null && ga.equals(gb);
    }

    private Msg deliver(int from, int to, Msg m) throws IOException {
        if (down.contains(from) || down.contains(to)) throw new IOException("node down");
        if (!connected(from, to)) { partitionedCalls.incrementAndGet(); throw new IOException("partitioned"); }
        ThreadLocalRandom r = ThreadLocalRandom.current();
        try {
            if (r.nextDouble() < drop) { dropped.incrementAndGet(); Thread.sleep(15); throw new IOException("dropped"); }
            if (maxDelayMs > 0) Thread.sleep(r.nextInt(maxDelayMs));
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
        Function<Msg, Msg> h = handlers.get(to);
        if (h == null) throw new IOException("no handler");
        byte[] wire = m.encode();
        boolean dupNow = r.nextDouble() < dup;
        Future<Msg> fut = calleePool.submit(() -> { Msg out = h.apply(Msg.decode(wire)); if (dupNow) { duplicated.incrementAndGet(); h.apply(Msg.decode(wire)); } return out; }); // duplicate delivery
        Msg resp;
        try { resp = fut.get(5, TimeUnit.SECONDS); }
        catch (ExecutionException e) { throw new IOException("handler failed: " + e.getCause()); }
        catch (TimeoutException e) { throw new IOException("timeout"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); } // caller gave up; callee keeps running undisturbed
        if (r.nextDouble() < drop) { dropped.incrementAndGet(); throw new IOException("response dropped"); }
        return Msg.decode(resp.encode());
    }
}
