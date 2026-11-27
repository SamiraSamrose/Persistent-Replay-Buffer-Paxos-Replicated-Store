package rb.bench;

import rb.buffer.*;
import rb.chaos.Cluster;
import rb.paxos.PaxosNode;
import rb.store.*;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Reproducible benchmark. One JSON line per run.
 *   --mode=inmem|hybrid|disk   storage tier (inmem = baseline heap-only, hybrid = write-back LRU + LogEngine, disk = write-through)
 *   --replicated=true|false    3-replica Paxos cluster (in-process, real wire encoding + real disks) vs single node
 *   --items=N --payload=BYTES --threads=T --cacheMb=M --reads=R
 * Run with a fixed heap (-Xmx) to see the OOM behaviour of the baseline.
 */
public final class Bench {
    public static void main(String[] argv) throws Exception {
        Map<String, String> a = new HashMap<>();
        for (String s : argv) if (s.startsWith("--")) { String[] kv = s.substring(2).split("=", 2); a.put(kv[0], kv.length > 1 ? kv[1] : "true"); }
        String mode = a.getOrDefault("mode", "hybrid"); boolean repl = Boolean.parseBoolean(a.getOrDefault("replicated", "false"));
        int items = Integer.parseInt(a.getOrDefault("items", "200000")), payload = Integer.parseInt(a.getOrDefault("payload", "1024"));
        int threads = Integer.parseInt(a.getOrDefault("threads", repl ? "64" : "8")), reads = Integer.parseInt(a.getOrDefault("reads", "100000"));
        long cacheBytes = Long.parseLong(a.getOrDefault("cacheMb", "64")) << 20;
        Path dir = Files.createTempDirectory("bench");

        Buffer buf; Cluster cluster = null;
        PaxosNode.Config cfg = new PaxosNode.Config(); cfg.snapEvery = 0; cfg.opTimeoutMs = 20_000;
        if (repl) {
            cluster = new Cluster(3, dir, mode.equals("inmem") ? "memory" : mode, cacheBytes, items + 10, Boolean.parseBoolean(a.getOrDefault("fsync", "false")), cfg);
            cluster.m[0].buf.push(new byte[1], 1).get(); // elect a leader before timing
            final Cluster cl = cluster; final AtomicInteger rr = new AtomicInteger();
            buf = new Buffer() { // clients spread round-robin over replicas (followers forward to the leader)
                Buffer pick() { return cl.m[Math.floorMod(rr.getAndIncrement(), 3)].buf; }
                public CompletableFuture<Long> push(byte[] d, float p) { return pick().push(d, p); }
                public CompletableFuture<byte[]> get(long id) { return pick().get(id); }
                public CompletableFuture<List<Item>> sample(int n, Strategy s) { return pick().sample(n, s); }
                public CompletableFuture<Boolean> delete(long id) { return pick().delete(id); }
                public long size() { return cl.m[0].buf.size(); }
                public void close() { }
            };
        } else {
            Engine eng = mode.equals("inmem") ? null : new LogEngine(dir.resolve("engine"), false, 64L << 20);
            long cb = mode.equals("inmem") ? Long.MAX_VALUE : mode.equals("disk") ? 0 : cacheBytes;
            buf = new LocalBuffer(new ReplayState(new TieredStore(eng, cb, 100), items + 10, 0.6), Math.max(1, items / 10));
        }

        long[] ids = new long[items]; AtomicInteger n = new AtomicInteger();
        String json;
        try {
            // ---- push phase ----
            long t0 = System.nanoTime();
            ExecutorService ex = Executors.newFixedThreadPool(threads);
            AtomicInteger next = new AtomicInteger(); List<Future<?>> fs = new ArrayList<>();
            for (int t = 0; t < threads; t++) fs.add(ex.submit(() -> {
                Random r = new Random();
                while (true) {
                    int i = next.getAndIncrement(); if (i >= items) return;
                    byte[] p = new byte[payload]; r.nextBytes(p);
                    try { ids[n.getAndIncrement()] = buf.push(p, 1 + r.nextInt(10)).get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
                }
            }));
            for (Future<?> f : fs) f.get();
            double pushSec = (System.nanoTime() - t0) / 1e9;

            // ---- random get phase ----
            long[] lat = new long[reads]; AtomicInteger ri = new AtomicInteger(); fs.clear();
            t0 = System.nanoTime();
            for (int t = 0; t < threads; t++) fs.add(ex.submit(() -> {
                Random r = new Random();
                while (true) {
                    int i = ri.getAndIncrement(); if (i >= reads) return;
                    long id = ids[r.nextInt(n.get())]; long s = System.nanoTime();
                    try { if (buf.get(id).get(60, TimeUnit.SECONDS) == null) throw new IllegalStateException("missing " + id); } catch (Exception e) { throw new RuntimeException(e); }
                    lat[i] = System.nanoTime() - s;
                }
            }));
            for (Future<?> f : fs) f.get();
            double getSec = (System.nanoTime() - t0) / 1e9;
            Arrays.sort(lat);

            // ---- sample phase (batch of 32) ----
            int sampleOps = Math.max(1, reads / 10); AtomicInteger si = new AtomicInteger(); fs.clear();
            t0 = System.nanoTime();
            for (int t = 0; t < threads; t++) fs.add(ex.submit(() -> {
                while (si.getAndIncrement() < sampleOps) { try { buf.sample(32, Strategy.PRIORITIZED).get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); } }
            }));
            for (Future<?> f : fs) f.get();
            double sampleSec = (System.nanoTime() - t0) / 1e9;
            ex.shutdown();
            Runtime rt = Runtime.getRuntime();
            json = String.format("{\"mode\":\"%s\",\"replicated\":%b,\"fsync\":%s,\"items\":%d,\"payloadBytes\":%d,\"threads\":%d,\"maxHeapMb\":%d,\"usedHeapMb\":%d,\"oom\":false,\"pushQps\":%.0f,\"getQps\":%.0f,\"getP50us\":%d,\"getP99us\":%d,\"sampleBatches32PerSec\":%.0f}",
                    mode, repl, a.getOrDefault("fsync", "false"), items, payload, threads, rt.maxMemory() >> 20, (rt.totalMemory() - rt.freeMemory()) >> 20, items / pushSec, reads / getSec, lat[reads / 2] / 1000, lat[(int) (reads * 0.99)] / 1000, sampleOps / sampleSec);
        } catch (Throwable e) {
            try { buf.close(); } catch (Throwable ignore) { }  // free the heap so we can still report the failure
            Throwable root = e; while (root.getCause() != null) root = root.getCause();
            boolean oom = root instanceof OutOfMemoryError;
            json = String.format("{\"mode\":\"%s\",\"replicated\":%b,\"items\":%d,\"payloadBytes\":%d,\"maxHeapMb\":%d,\"oom\":%b,\"pushedBeforeFailure\":%d,\"error\":\"%s\"}",
                    mode, repl, items, payload, Runtime.getRuntime().maxMemory() >> 20, oom, n.get(), root.getClass().getSimpleName());
        }
        System.out.println(json);
        System.exit(0);
    }
}
