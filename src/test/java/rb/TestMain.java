package rb;

import com.sun.net.httpserver.HttpServer;
import rb.buffer.*;
import rb.chaos.*;
import rb.client.ReplayClient;
import rb.server.NodeServer;
import rb.paxos.PaxosNode;
import rb.snap.*;
import rb.store.*;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Dependency-free test runner: `java -cp out:out-test rb.TestMain`. Exit code != 0 on failure. */
public final class TestMain {
    static int passed, failed;
    interface T { void run() throws Exception; }
    static void test(String name, T t) {
        long s = System.nanoTime();
        try { t.run(); passed++; System.out.printf("PASS %-52s %5d ms%n", name, (System.nanoTime() - s) / 1_000_000); }
        catch (Throwable e) { failed++; System.out.println("FAIL " + name + ": " + e); e.printStackTrace(System.out); }
    }
    static void check(boolean c, String m) { if (!c) throw new AssertionError(m); }
    static int freePort() throws Exception { try (ServerSocket ss = new ServerSocket(0)) { return ss.getLocalPort(); } }
    static Path tmp() throws Exception { return Files.createTempDirectory("rbtest"); }
    static byte[] bytes(long tag, int n) { return ByteBuffer.allocate(Math.max(8, n)).putLong(tag).array(); }
    static long tag(byte[] b) { return ByteBuffer.wrap(b).getLong(); }

    public static void main(String[] a) throws Exception {
        test("LongLongMap matches HashMap under random ops", () -> {
            LongLongMap m = new LongLongMap(); Map<Long, Long> ref = new HashMap<>(); Random r = new Random(7);
            for (int i = 0; i < 300_000; i++) {
                long k = r.nextInt(5000); int op = r.nextInt(3);
                if (op == 0) { long v = r.nextInt(1 << 20); long o = m.put(k, v); Long ro = ref.put(k, v); check(o == (ro == null ? -1 : ro), "put old"); }
                else if (op == 1) { long o = m.remove(k); Long ro = ref.remove(k); check(o == (ro == null ? -1 : ro), "remove"); }
                else { long o = m.get(k); Long ro = ref.get(k); check(o == (ro == null ? -1 : ro), "get"); }
            }
            check(m.size() == ref.size(), "size");
        });

        test("LogEngine: reopen, torn tail, compaction", () -> {
            Path d = tmp(); LogEngine e = new LogEngine(d, false, 1 << 10);
            for (int i = 0; i < 2000; i++) e.put(i, bytes(i, 200));
            for (int i = 0; i < 2000; i += 2) e.delete(i);
            for (int i = 1; i < 2000; i += 4) e.put(i, bytes(i + 1_000_000, 200));
            long sz = Files.size(d.resolve("data.log"));
            e.close();
            Files.write(d.resolve("data.log"), new byte[]{1, 2, 3, 4, 5, 6, 7}, StandardOpenOption.APPEND); // torn record
            e = new LogEngine(d, false, 1 << 30);
            check(e.get(0) == null && e.get(2) == null, "deleted stay deleted");
            check(tag(e.get(1)) == 1_000_001 && tag(e.get(3)) == 3, "latest value wins");
            int[] n = {0}; e.scan((k, v) -> n[0]++);
            check(n[0] == 1000, "live count " + n[0]);
            e.close();
            LogEngine c = new LogEngine(tmp(), false, 1 << 10);  // aggressive compaction
            for (int round = 0; round < 20; round++) for (int i = 0; i < 100; i++) c.put(i, bytes(round, 500));
            check(tag(c.get(5)) == 19, "post-compaction value");
            check(c.approxBytes() < 100 * 600, "compaction bounded size");
            c.close();
        });

        test("TieredStore: LRU byte budget, write-back flush, no resurrection", () -> {
            LogEngine e = new LogEngine(tmp(), false, 1 << 20);
            TieredStore t = new TieredStore(e, 32 * 1024, 0);
            for (int i = 0; i < 1000; i++) t.put(i, bytes(i, 1024));
            check(t.cacheBytes() <= 32 * 1024 + 2048, "budget respected: " + t.cacheBytes());
            check(t.evictions.get() > 800, "evicted to disk");
            for (int i = 0; i < 1000; i++) check(tag(t.get(i)) == i, "readable after eviction " + i);
            t.delete(10); check(t.get(10) == null, "deleted");
            t.put(5000, bytes(5000, 100)); check(t.dirtyEntries() > 0, "write-back leaves dirty");
            t.checkpoint(42); check(t.loadCheckpoint() == 42 && t.dirtyEntries() == 0, "checkpoint flushes");
            t.close();
        });

        test("ReplayState: FIFO capacity eviction + sampling strategies", () -> {
            ReplayState s = new ReplayState(new TieredStore(null, Long.MAX_VALUE, 0), 100, 1.0);
            for (int i = 0; i < 250; i++) s.apply(i, Cmd.push(bytes(i, 16), i < 125 ? 1f : 1f)); // overflow: oldest 150 evicted
            check(s.size() == 100, "size capped"); check(s.get(0) == null && s.get(149) == null && s.get(150) != null, "FIFO eviction");
            for (Item it : s.sample(500, Strategy.RECENT, 10)) check(it.id() >= 240, "recent window");
            Set<Long> seen = new HashSet<>(); for (Item it : s.sample(5000, Strategy.UNIFORM, 0)) seen.add(it.id());
            check(seen.size() > 90, "uniform covers buffer: " + seen.size());
            ReplayState p = new ReplayState(new TieredStore(null, Long.MAX_VALUE, 0), 1000, 1.0);
            for (int i = 0; i < 1000; i++) p.apply(i, Cmd.push(bytes(i, 8), i == 7 ? 1000f : 1f));
            int hot = 0; for (Item it : p.sample(2000, Strategy.PRIORITIZED, 0)) if (it.id() == 7) hot++;
            check(hot > 700 && hot < 1300, "prioritized ~50% on the hot item, got " + hot);   // 1000 / (1000 + 999)
            Cmd d = Cmd.push(bytes(1, 8), 1f); long id1 = p.apply(5000, d), id2 = p.apply(5001, d);
            check(id1 == id2 && p.size() == 1000, "duplicate command id applied once");  // capacity still 1000: one eviction
        });

        test("ReplayState: snapshot -> restore round trip", () -> {
            ReplayState s = new ReplayState(new TieredStore(new LogEngine(tmp(), false, 1 << 20), 8192, 0), 1000, 0.6);
            for (int i = 0; i < 500; i++) s.apply(i, Cmd.push(bytes(i, 300), 1 + i % 5));
            for (int i = 0; i < 500; i += 3) s.apply(500 + i, Cmd.delete(i));
            Path f = Files.createTempFile("snap", ".bin"); long idx = s.snapshotTo(f);
            ReplayState r = new ReplayState(new TieredStore(null, Long.MAX_VALUE, 0), 1000, 0.6);
            check(r.restoreFrom(f) == idx, "index"); check(r.stateHash().equals(s.stateHash()), "same state hash");
        });

        test("Paxos 3 nodes: ops via any replica, linearizable reads", () -> {
            try (Cluster c = new Cluster(3, tmp(), "hybrid", 64 * 1024, 100000, false, new PaxosNode.Config())) {
                long[] ids = new long[30];
                for (int i = 0; i < 30; i++) ids[i] = c.m[i % 3].buf.push(bytes(i, 100), 1).get(5, TimeUnit.SECONDS);
                for (int i = 0; i < 30; i++) for (int n = 0; n < 3; n++) check(tag(c.m[n].buf.get(ids[i]).get(5, TimeUnit.SECONDS)) == i, "read-your-write on node " + n);
                check(c.m[1].buf.delete(ids[3]).get(5, TimeUnit.SECONDS), "delete true");
                check(!c.m[2].buf.delete(ids[3]).get(5, TimeUnit.SECONDS), "delete again false");
                check(c.m[0].buf.get(ids[3]).get(5, TimeUnit.SECONDS) == null, "deleted visible everywhere");
                check(c.m[2].buf.sample(10, Strategy.UNIFORM).get(5, TimeUnit.SECONDS).size() == 10, "sample");
            }
        });

        test("Paxos: leader crash -> failover, restart replays from disk", () -> {
            PaxosNode.Config cfg = new PaxosNode.Config(); cfg.opTimeoutMs = 4000;
            try (Cluster c = new Cluster(3, tmp(), "hybrid", 16 * 1024, 100000, false, cfg)) {
                List<Long> ids = new ArrayList<>();
                for (int i = 0; i < 200; i++) ids.add(c.m[i % 3].buf.push(bytes(i, 200), 1).get(5, TimeUnit.SECONDS));
                int L = c.leader(); check(L >= 0, "has leader"); c.crash(L);
                int other = (L + 1) % 3;
                for (int i = 200; i < 260; i++) ids.add(c.m[other].buf.push(bytes(i, 200), 1).get(8, TimeUnit.SECONDS));
                c.restart(L);
                c.m[other].buf.get(ids.get(0)).get(5, TimeUnit.SECONDS);
                long end = System.nanoTime() + 10_000_000_000L;
                while (System.nanoTime() < end && c.m[L].node.applied() < c.m[other].node.applied()) Thread.sleep(50);
                check(c.m[L].sm.stateHash().equals(c.m[other].sm.stateHash()), "restarted replica converged");
                for (int i = 0; i < 260; i++) check(tag(c.m[L].sm.get(ids.get(i))) == i, "no acknowledged write lost " + i);
            }
        });

        test("Paxos: minority partition cannot commit, majority can, heal converges", () -> {
            PaxosNode.Config cfg = new PaxosNode.Config(); cfg.opTimeoutMs = 1500;
            try (Cluster c = new Cluster(3, tmp(), "memory", 0, 100000, false, cfg)) {
                c.m[0].buf.push(bytes(1, 50), 1).get(5, TimeUnit.SECONDS);
                c.net.partition(List.of(Set.of(2), Set.of(0, 1)));
                boolean minorityCommitted = true;
                try { c.m[2].buf.push(bytes(2, 50), 1).get(3, TimeUnit.SECONDS); } catch (Exception e) { minorityCommitted = false; }
                check(!minorityCommitted, "isolated node must not commit");
                long id = c.m[0].buf.push(bytes(3, 50), 1).get(8, TimeUnit.SECONDS);
                c.net.heal();
                long end = System.nanoTime() + 10_000_000_000L;
                while (System.nanoTime() < end && c.m[2].node.applied() < c.m[0].node.applied()) Thread.sleep(50);
                check(c.m[2].sm.get(id) != null, "isolated node caught up after heal");
                check(c.m[2].sm.size() == 2, "the minority write never took effect: " + c.m[2].sm.size());
            }
        });

        test("Paxos: duplicate + lossy delivery stays exactly-once", () -> {
            PaxosNode.Config cfg = new PaxosNode.Config(); cfg.opTimeoutMs = 6000;
            try (Cluster c = new Cluster(3, tmp(), "memory", 0, 100000, false, cfg)) {
                c.net.dup = 1.0; c.net.drop = 0.1;
                int ok = 0;
                for (int i = 0; i < 100; i++) { try { c.m[i % 3].buf.push(bytes(i, 50), 1).get(8, TimeUnit.SECONDS); ok++; } catch (Exception e) { /* may time out; effect is at most once */ } }
                c.net.heal(); c.m[0].buf.get(0).get(8, TimeUnit.SECONDS);
                Thread.sleep(500);
                check(c.m[0].sm.size() >= ok && c.m[0].sm.size() <= 100, "no double application: size=" + c.m[0].sm.size() + " acked=" + ok);
                check(c.net.duplicated.get() > 100, "duplicates were actually injected");
            }
        });

        test("Paxos: log truncation + lagging replica restores from snapshot", () -> {
            PaxosNode.Config cfg = new PaxosNode.Config(); cfg.snapEvery = 300; cfg.retain = 30; cfg.catchUpMs = 60;
            try (Cluster c = new Cluster(3, tmp(), "hybrid", 32 * 1024, 100000, false, cfg)) {
                c.net.partition(List.of(Set.of(2), Set.of(0, 1)));
                for (int i = 0; i < 1500; i++) c.m[i % 2].buf.push(bytes(i, 100), 1).get(8, TimeUnit.SECONDS);
                check(c.m[0].node.firstRetained() > 500, "log was truncated: first=" + c.m[0].node.firstRetained());
                check(c.m[0].node.retainedEntries() < 400, "bounded in-memory log: " + c.m[0].node.retainedEntries());
                c.net.heal();
                long end = System.nanoTime() + 15_000_000_000L;
                while (System.nanoTime() < end && c.m[2].node.applied() < c.m[0].node.applied()) Thread.sleep(50);
                check(c.m[2].node.restores.get() >= 1, "lagging node used a snapshot");
                check(c.m[2].sm.stateHash().equals(c.m[0].sm.stateHash()), "state equal after snapshot restore");
            }
        });

        test("WebHDFS snapshot store against fake namenode/datanode", () -> {
            Map<String, byte[]> files = new ConcurrentHashMap<>();
            HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            int port = srv.getAddress().getPort();
            srv.createContext("/webhdfs/v1/snaps", ex -> {
                String q = ex.getRequestURI().getQuery(), path = ex.getRequestURI().getPath(), name = path.substring(path.lastIndexOf('/') + 1);
                byte[] out = new byte[0]; int code = 200;
                if (q.contains("op=CREATE")) { ex.getResponseHeaders().add("Location", "http://127.0.0.1:" + port + "/data/" + name); code = 307; }
                else if (q.contains("op=LISTSTATUS")) {
                    StringBuilder sb = new StringBuilder("{\"FileStatuses\":{\"FileStatus\":[");
                    files.keySet().stream().sorted().forEach(k -> sb.append("{\"pathSuffix\":\"").append(k).append("\",\"type\":\"FILE\"},"));
                    out = sb.append("]}}").toString().getBytes();
                } else if (q.contains("op=OPEN")) out = files.get(name);
                else if (q.contains("op=DELETE")) files.remove(name);
                ex.sendResponseHeaders(code, code == 307 ? -1 : out.length == 0 ? -1 : out.length);
                if (out.length > 0) ex.getResponseBody().write(out);
                ex.close();
            });
            srv.createContext("/data", ex -> { files.put(ex.getRequestURI().getPath().substring(6), ex.getRequestBody().readAllBytes()); ex.sendResponseHeaders(201, -1); ex.close(); });
            srv.start();
            try {
                WebHdfsSnapshotStore s = new WebHdfsSnapshotStore("http://127.0.0.1:" + port + "/webhdfs/v1/snaps", "rb");
                for (int i = 1; i <= 4; i++) { Path f = Files.createTempFile("s", ".bin"); Files.write(f, ("payload" + i).getBytes()); s.save(i * 100L, f); }
                Path dst = Files.createTempFile("d", ".bin");
                check(s.fetchLatest(dst) == 400 && new String(Files.readAllBytes(dst)).equals("payload4"), "latest fetched over WebHDFS");
                s.prune(2); check(files.size() == 2, "pruned to 2: " + files.size());
            } finally { srv.stop(0); }
        });

        test("HTTP API: auth, validation, idempotent retries, client failover, metrics", () -> {
            int[] ports = {freePort(), freePort(), freePort()};
            String peers = "0=http://127.0.0.1:" + ports[0] + ",1=http://127.0.0.1:" + ports[1] + ",2=http://127.0.0.1:" + ports[2];
            List<NodeServer> servers = new ArrayList<>();
            try {
                for (int i = 0; i < 3; i++) {
                    Map<String, String> env = new HashMap<>();
                    env.put("NODE_ID", "" + i); env.put("PEERS", peers); env.put("PORT", "" + ports[i]); env.put("DATA_DIR", tmp().toString());
                    env.put("MODE", "hybrid"); env.put("CACHE_MB", "4"); env.put("FSYNC", "false"); env.put("CAPACITY", "10000"); env.put("SNAP_EVERY", "200");
                    env.put("AUTH_TOKEN", "s3cret"); env.put("CLUSTER_TOKEN", "cl-secret"); env.put("MAX_PAYLOAD_BYTES", "1000");
                    servers.add(NodeServer.start(NodeServer.Settings.fromEnv(env), () -> { }));
                }
                String base = "http://127.0.0.1:" + ports[1];
                ReplayClient.Options o = new ReplayClient.Options(URI.create("http://127.0.0.1:" + freePort()), URI.create(base), URI.create("http://127.0.0.1:" + ports[2]));
                o.token = "s3cret";                                      // first endpoint is dead: attempts must fail over
                ReplayClient client = new ReplayClient(o);
                long[] ids = new long[20];
                for (int i = 0; i < 20; i++) ids[i] = client.push(bytes(i, 64), 1 + i % 5).get(10, TimeUnit.SECONDS);
                check(new HashSet<>(Arrays.stream(ids).boxed().toList()).size() == 20, "distinct ids");
                for (int i = 0; i < 20; i++) check(tag(client.get(ids[i]).get(10, TimeUnit.SECONDS)) == i, "get " + i);
                check(client.sample(8, Strategy.PRIORITIZED).get(10, TimeUnit.SECONDS).size() == 8, "sample over HTTP");
                check(client.delete(ids[0]).get(10, TimeUnit.SECONDS), "delete true");
                check(!client.delete(ids[0]).get(10, TimeUnit.SECONDS) && client.get(ids[0]).get(10, TimeUnit.SECONDS) == null, "delete again false; get null");
                check(client.retries() >= 1, "client retried against the next endpoint: " + client.retries());

                HttpClient raw = HttpClient.newHttpClient();
                java.util.function.BiFunction<HttpRequest.Builder, String, HttpResponse<String>> go = (b, tok) -> {
                    try { if (tok != null) b.header("Authorization", "Bearer " + tok); return raw.send(b.build(), HttpResponse.BodyHandlers.ofString()); } catch (Exception e) { throw new RuntimeException(e); } };
                HttpRequest.Builder push = HttpRequest.newBuilder(URI.create(base + "/v1/push")).POST(HttpRequest.BodyPublishers.ofString("hello"));
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/push")).POST(HttpRequest.BodyPublishers.ofString("x")), null).statusCode() == 401, "401 without token");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/push?priority=abc")).POST(HttpRequest.BodyPublishers.ofString("x")), "s3cret").statusCode() == 400, "400 bad priority");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/sample?n=0")).GET(), "s3cret").statusCode() == 400, "400 n=0");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/sample?strategy=bogus")).GET(), "s3cret").statusCode() == 400, "400 strategy");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/push")).POST(HttpRequest.BodyPublishers.ofByteArray(new byte[2000])), "s3cret").statusCode() == 413, "413 oversize");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/push")).POST(HttpRequest.BodyPublishers.noBody()), "s3cret").statusCode() == 400, "400 empty");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/push")).GET(), "s3cret").statusCode() == 405, "405 wrong method");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/get/notanumber")).GET(), "s3cret").statusCode() == 400, "400 bad id");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/v1/get/987654321")).GET(), "s3cret").statusCode() == 404, "404 absent");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/paxos")).POST(HttpRequest.BodyPublishers.noBody()), null).statusCode() == 403, "403 /paxos without cluster token");

                String rid = UUID.randomUUID().toString();   // same X-Request-Id twice = the same command: applied once, same id returned
                HttpResponse<String> r1 = go.apply(push.copy().header("X-Request-Id", rid), "s3cret");
                HttpResponse<String> r2 = go.apply(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ports[2] + "/v1/push")).POST(HttpRequest.BodyPublishers.ofString("hello")).header("X-Request-Id", rid), "s3cret");
                check(r1.statusCode() == 200 && r1.body().equals(r2.body()), "idempotent retry returns the same id: " + r1.body() + " vs " + r2.body());

                String metrics = go.apply(HttpRequest.newBuilder(URI.create(base + "/metrics")).GET(), null).body();   // unauthenticated scrape
                check(metrics.contains("rb_requests_total{op=\"push\",outcome=\"ok\"}") && metrics.contains("rb_applied_index") && metrics.contains("rb_request_duration_ms_bucket"), "metrics exposed");
                check(go.apply(HttpRequest.newBuilder(URI.create(base + "/healthz")).GET(), null).statusCode() == 200, "healthz");
            } finally { for (NodeServer sv : servers) { try { sv.close(); } catch (Exception ignore) { } } }
        });

        test("Snapshot target outage: log retained, retries bounded by back-off", () -> {
            PaxosNode.Config cfg = new PaxosNode.Config(); cfg.snapEvery = 100; cfg.retain = 20; cfg.snapRetryMs = 60_000;
            SnapshotStore failing = new SnapshotStore() {
                public void save(long index, Path file) throws java.io.IOException { throw new java.io.IOException("target down"); }
                public long fetchLatest(Path dest) { return -1; }
                public void prune(int keep) { }
            };
            try (Cluster c = new Cluster(3, tmp(), "memory", 0, 100000, false, cfg, failing)) {
                for (int i = 0; i < 600; i++) c.m[i % 3].buf.push(bytes(i, 64), 1).get(8, TimeUnit.SECONDS);
                Thread.sleep(300);
                long fails = 0; for (int i = 0; i < 3; i++) fails += c.m[i].node.snapshotFailures.get();
                check(fails >= 1 && fails <= 3, "bounded snapshot retries (one attempt per replica per back-off window): " + fails);
                check(c.m[0].node.firstRetained() == 0 && c.m[0].node.retainedEntries() >= 500, "log not truncated while snapshots fail");
            }
        });

        test("Engines factory and settings validation", () -> {
            check(Engines.open("log", tmp()) != null, "log engine");
            try { Engines.open("rocksdb", tmp()); throw new AssertionError("expected failure without rocksdbjni"); }
            catch (IllegalStateException e) { check(e.getMessage().toLowerCase().contains("rocksdb"), "clear message: " + e.getMessage()); }
            try { Engines.open("bogus", tmp()); throw new AssertionError("expected failure"); } catch (IllegalArgumentException expected) { }
            Map<String, String> env = new HashMap<>(); env.put("NODE_ID", "5"); env.put("PEERS", "0=http://a:1,1=http://b:1,2=http://c:1");
            try { NodeServer.Settings.fromEnv(env); throw new AssertionError("expected failure"); } catch (IllegalArgumentException expected) { }
            env.put("NODE_ID", "1"); env.put("MODE", "weird");
            try { NodeServer.Settings.fromEnv(env); throw new AssertionError("expected failure"); } catch (IllegalArgumentException expected) { }
            env.put("MODE", "hybrid"); env.put("HOSTNAME", "rb-2"); env.remove("NODE_ID");
            check(NodeServer.Settings.fromEnv(env).id() == 2, "NODE_ID defaults to the StatefulSet ordinal");
        });

        test("Chaos (8s): linearizable, intact, converged under faults", () -> {
            Chaos.Result r = Chaos.run(3, 6, 8, 11, 64 * 1024, "hybrid");
            check(r.ok(), r.toJson()); check(r.totalFaults() >= 5, "faults injected: " + r.totalFaults());
        });

        System.out.printf("%n%d passed, %d failed%n", passed, failed);
        System.exit(failed == 0 ? 0 : 1);
    }
}
