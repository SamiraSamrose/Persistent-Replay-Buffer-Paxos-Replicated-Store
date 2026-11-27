package rb.chaos;

import rb.buffer.*;
import rb.paxos.PaxosNode;

import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Fault-injection harness: concurrent clients + a nemesis (node crash, leader kill, minority/leader partition, drop/duplicate/delay storms).
 * After healing and restarting every replica it verifies:
 *   1. the recorded history is linearizable (Wing & Gong per item, indeterminate timeouts treated as optional ops),
 *   2. sampled payloads are intact,
 *   3. no acknowledged-and-never-deleted item is missing on any replica, and no acknowledged-deleted item reappears,
 *   4. all replicas converge to the same state hash,
 *   5. no replica disagreed with another on the result of a first-time apply, and no apply failed fatally.
 * Usage: Chaos [--nodes=3] [--clients=8] [--seconds=20] [--cacheKb=64] [--seed=1] [--mode=hybrid]
 * System properties: -Dchaos.snapEvery=400 (0 disables snapshots), -Dchaos.nocrash=true (partitions/storms only).
 * Exit status 0 iff every check passes (used as a CI gate); the last line printed is one JSON object.
 */
public final class Chaos {
    static Map<String, String> args(String[] a) {
        Map<String, String> m = new HashMap<>();
        for (String s : a) if (s.startsWith("--")) { String[] kv = s.substring(2).split("=", 2); m.put(kv[0], kv.length > 1 ? kv[1] : "true"); }
        return m;
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = args(argv);
        Result r = run(Integer.parseInt(a.getOrDefault("nodes", "3")), Integer.parseInt(a.getOrDefault("clients", "8")), Integer.parseInt(a.getOrDefault("seconds", "20")),
                Long.parseLong(a.getOrDefault("seed", "1")), Long.parseLong(a.getOrDefault("cacheKb", "64")) * 1024, a.getOrDefault("mode", "hybrid"));
        System.out.println(r.toJson());
        System.exit(r.ok() ? 0 : 1);
    }

    public record Result(Map<String, Long> faults, Map<String, Long> ops, boolean linearizable, int idsChecked, boolean intact, boolean converged,
                         int divergences, long fatalApplyErrors, long snapshots, long restores, long p50us, long p99us, String details) {
        public boolean ok() { return linearizable && intact && converged && divergences == 0 && fatalApplyErrors == 0; }
        public long totalFaults() { return faults.values().stream().mapToLong(Long::longValue).sum(); }
        private static String obj(Map<String, Long> m) { StringBuilder sb = new StringBuilder("{"); boolean f = true; for (var e : m.entrySet()) { if (!f) sb.append(','); f = false; sb.append('"').append(e.getKey()).append("\":").append(e.getValue()); } return sb.append('}').toString(); }
        public String toJson() {
            return String.format("{\"ok\":%b,\"linearizable\":%b,\"idsChecked\":%d,\"payloadIntact\":%b,\"replicasConverged\":%b,\"divergences\":%d,\"fatalApplyErrors\":%d,\"faultsInjected\":%d,\"faults\":%s,\"ops\":%s,\"snapshots\":%d,\"snapshotRestores\":%d,\"p50us\":%d,\"p99us\":%d,\"details\":\"%s\"}",
                    ok(), linearizable, idsChecked, intact, converged, divergences, fatalApplyErrors, totalFaults(), obj(faults), obj(ops), snapshots, restores, p50us, p99us,
                    details.replace("\\", "\\\\").replace("\"", "'").replace("\n", " "));
        }
    }

    private static void bump(Map<String, AtomicLong> m, String k) { m.computeIfAbsent(k, x -> new AtomicLong()).incrementAndGet(); }
    private static void sleep(long ms) { try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } }

    public static Result run(int nodes, int clients, int seconds, long seed, long cacheBytes, String mode) throws Exception {
        Path dir = Files.createTempDirectory("chaos");
        PaxosNode.Config cfg = new PaxosNode.Config();
        cfg.snapEvery = Long.getLong("chaos.snapEvery", 400); cfg.retain = 100; cfg.opTimeoutMs = 3000; cfg.catchUpMs = 80;   // aggressive: exercises eviction, truncation, restore
        Cluster c = new Cluster(nodes, dir, mode, cacheBytes, 5_000_000, false, cfg);
        long deadline = System.nanoTime() + seconds * 1_000_000_000L;

        ConcurrentHashMap<Long, List<Lin.Op>> hist = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, Long> tagOf = new ConcurrentHashMap<>();
        ConcurrentHashMap<Long, AtomicInteger> opCount = new ConcurrentHashMap<>();
        List<Long> pool = Collections.synchronizedList(new ArrayList<>());
        AtomicLong tags = new AtomicLong();
        Map<String, AtomicLong> ops = new ConcurrentSkipListMap<>(), faults = new ConcurrentSkipListMap<>();
        AtomicBoolean badPayload = new AtomicBoolean();
        List<Long> lat = Collections.synchronizedList(new ArrayList<>());

        // ------------------------------------------------------------ clients
        List<Thread> workers = new ArrayList<>();
        for (int ci = 0; ci < clients; ci++) {
            final int cid = ci;
            Thread t = new Thread(() -> {
                Random r = new Random(seed * 1000 + cid);
                while (System.nanoTime() < deadline) {
                    int ni = c.anyUp(r);
                    if (ni < 0) { sleep(10); continue; }
                    Buffer b = c.m[ni].buf;
                    int dice = r.nextInt(100);
                    long inv = System.nanoTime();
                    try {
                        if (dice < 35 || pool.isEmpty()) {                                   // PUSH
                            long tag = tags.incrementAndGet();
                            byte[] pl = ByteBuffer.allocate(256).putLong(tag).array();
                            bump(ops, "push");
                            long id;
                            try { id = b.push(pl, 1 + r.nextInt(10)).get(4, TimeUnit.SECONDS); } catch (Exception e) { bump(ops, "pushFailed"); continue; }
                            long ret = System.nanoTime(); lat.add((ret - inv) / 1000);
                            tagOf.put(id, tag);
                            hist.computeIfAbsent(id, k -> Collections.synchronizedList(new ArrayList<>())).add(new Lin.Op(Lin.PUSH, inv, ret, tag, id, false));
                            opCount.computeIfAbsent(id, k -> new AtomicInteger()).incrementAndGet();
                            pool.add(id);
                        } else {
                            long id = pool.get(Math.max(0, pool.size() - 1 - r.nextInt(Math.min(pool.size(), 48))));
                            AtomicInteger cnt = opCount.computeIfAbsent(id, k -> new AtomicInteger());
                            if (cnt.get() >= 40) continue;                                   // keeps per-item histories small enough to check exhaustively
                            if (dice < 70) {                                                 // GET
                                cnt.incrementAndGet(); bump(ops, "get");
                                byte[] v; try { v = b.get(id).get(4, TimeUnit.SECONDS); } catch (Exception e) { bump(ops, "getFailed"); continue; }
                                long ret = System.nanoTime(); lat.add((ret - inv) / 1000);
                                hist.get(id).add(new Lin.Op(Lin.GET, inv, ret, 0, v == null ? -1 : ByteBuffer.wrap(v).getLong(), false));
                            } else if (dice < 85) {                                          // DELETE
                                cnt.incrementAndGet(); bump(ops, "delete");
                                try {
                                    boolean d = b.delete(id).get(4, TimeUnit.SECONDS); long ret = System.nanoTime(); lat.add((ret - inv) / 1000);
                                    hist.get(id).add(new Lin.Op(Lin.DEL, inv, ret, 0, d ? 1 : 0, false));
                                } catch (Exception e) {                                      // outcome unknown: may have taken effect at any time after invocation
                                    bump(ops, "deleteIndeterminate");
                                    hist.get(id).add(new Lin.Op(Lin.DEL, inv, Long.MAX_VALUE, 0, 0, true));
                                }
                            } else {                                                         // SAMPLE
                                bump(ops, "sample");
                                List<Item> items; try { items = b.sample(8, Strategy.values()[r.nextInt(3)]).get(4, TimeUnit.SECONDS); } catch (Exception e) { continue; }
                                for (Item it : items) { Long tg = tagOf.get(it.id()); if (tg != null && ByteBuffer.wrap(it.data()).getLong() != tg) badPayload.set(true); }
                            }
                        }
                    } catch (RuntimeException e) { /* node was killed mid-call */ }
                }
            }, "client-" + ci);
            t.start(); workers.add(t);
        }

        // ------------------------------------------------------------ nemesis
        Random nr = new Random(seed);
        int maxDown = (nodes - 1) / 2;
        boolean noCrash = Boolean.getBoolean("chaos.nocrash");
        while (System.nanoTime() < deadline - 1_500_000_000L) {
            sleep(150 + nr.nextInt(450));
            int act = nr.nextInt(5);
            if (noCrash && (act == 0 || act == 1)) act = 4;
            try {
                switch (act) {
                    case 0 -> {                                                             // crash a random node, restart later
                        if (nodes - c.upCount() >= maxDown) break;
                        int v = c.anyUp(nr); c.crash(v); bump(faults, "nodeCrash");
                        sleep(250 + nr.nextInt(700)); c.restart(v);
                    }
                    case 1 -> {                                                             // kill the current leader
                        if (nodes - c.upCount() >= maxDown) break;
                        int v = c.leader(); if (v < 0) break;
                        c.crash(v); bump(faults, "leaderKill");
                        sleep(300 + nr.nextInt(600)); c.restart(v);
                    }
                    case 2 -> {                                                             // isolate a minority
                        Set<Integer> minority = new HashSet<>(); while (minority.size() < maxDown) minority.add(nr.nextInt(nodes));
                        Set<Integer> rest = new HashSet<>(); for (int i = 0; i < nodes; i++) if (!minority.contains(i)) rest.add(i);
                        c.net.partition(List.of(minority, rest)); bump(faults, "partitionMinority");
                        sleep(400 + nr.nextInt(900)); c.net.heal();
                    }
                    case 3 -> {                                                             // isolate the leader
                        int v = c.leader(); if (v < 0) break;
                        Set<Integer> rest = new HashSet<>(); for (int i = 0; i < nodes; i++) if (i != v) rest.add(i);
                        c.net.partition(List.of(Set.of(v), rest)); bump(faults, "partitionLeader");
                        sleep(500 + nr.nextInt(900)); c.net.heal();
                    }
                    default -> {                                                            // lossy / duplicating / slow network
                        c.net.drop = 0.12; c.net.dup = 0.25; c.net.maxDelayMs = 25; bump(faults, "dropDupDelayStorm");
                        sleep(500 + nr.nextInt(700)); c.net.heal();
                    }
                }
            } catch (Exception e) { bump(faults, "harnessError"); }
        }
        c.net.heal();
        for (int i = 0; i < nodes; i++) c.restart(i);
        for (Thread t : workers) t.join();

        // ------------------------------------------------------------ convergence
        StringBuilder detail = new StringBuilder();
        boolean converged = false;
        try { c.m[0].buf.get(0).get(15, TimeUnit.SECONDS); } catch (Exception e) { detail.append("final barrier failed: ").append(e).append(' '); }
        long waitEnd = System.nanoTime() + 20_000_000_000L;
        while (System.nanoTime() < waitEnd) {
            long a0 = c.m[0].node.applied(); boolean same = true;
            for (int i = 1; i < nodes; i++) if (c.m[i].node.applied() != a0) same = false;
            if (same) {
                Set<String> hs = new HashSet<>(); for (int i = 0; i < nodes; i++) hs.add(c.m[i].sm.stateHash());
                converged = hs.size() == 1; if (converged) break;
            }
            sleep(100);
        }
        long snaps = 0, restores = 0;
        for (int i = 0; i < nodes; i++) { snaps += c.m[i].node.snapshots.get(); restores += c.m[i].node.restores.get(); }

        // ------------------------------------------------------------ linearizability + state-loss checks
        boolean lin = true; int checked = 0;
        for (Map.Entry<Long, List<Lin.Op>> e : hist.entrySet()) {
            checked++;
            if (!Lin.check(new ArrayList<>(e.getValue()))) { lin = false; detail.append("non-linearizable id=").append(e.getKey()).append(" ops=").append(e.getValue()).append(' '); break; }
        }
        int lost = 0, resurrected = 0; String example = "";
        for (Map.Entry<Long, List<Lin.Op>> e : hist.entrySet()) {
            boolean anyDel = false, ackedDel = false;
            for (Lin.Op op : e.getValue()) if (op.kind() == Lin.DEL) { anyDel = true; if (!op.indet() && op.res() == 1) ackedDel = true; }
            for (int i = 0; i < nodes; i++) {
                boolean present = c.m[i].sm.get(e.getKey()) != null;
                if (!anyDel && !present) { lost++; if (example.isEmpty()) example = "id=" + e.getKey() + " missing on node" + i; }
                if (ackedDel && present) { resurrected++; if (example.isEmpty()) example = "id=" + e.getKey() + " resurrected on node" + i; }
            }
        }
        if (lost + resurrected > 0) { lin = false; detail.append("state loss lost=").append(lost).append(" resurrected=").append(resurrected).append(" e.g. ").append(example).append(' '); }

        // ------------------------------------------------------------ cross-replica determinism diagnostics
        int div = c.divergences.size();
        if (div > 0) {
            String first = c.divergences.get(0);
            detail.append("replica divergence (").append(div).append("): ").append(c.divergences.subList(0, Math.min(5, div))).append(' ');
            java.util.regex.Matcher mm = java.util.regex.Pattern.compile("slot=(\\d+)").matcher(first);
            if (mm.find()) detail.append("window=[").append(c.dump(Math.max(0, Long.parseLong(mm.group(1)) - 12), Long.parseLong(mm.group(1)) + 1)).append("] ");
            detail.append(c.firstSizeMismatch());
        }
        long fatal = c.fatalApplyErrors.get();
        if (fatal > 0) detail.append("fatal apply errors=").append(fatal).append(' ');

        List<Long> sorted = new ArrayList<>(lat); Collections.sort(sorted);
        long p50 = sorted.isEmpty() ? 0 : sorted.get(sorted.size() / 2), p99 = sorted.isEmpty() ? 0 : sorted.get((int) (sorted.size() * 0.99));
        Map<String, Long> f = new TreeMap<>(), o = new TreeMap<>();
        faults.forEach((k, v) -> f.put(k, v.get())); ops.forEach((k, v) -> o.put(k, v.get()));
        c.close();
        return new Result(f, o, lin, checked, !badPayload.get(), converged, div, fatal, snaps, restores, p50, p99, detail.toString().trim());
    }
}
