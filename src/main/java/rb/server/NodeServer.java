package rb.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import rb.buffer.Item;
import rb.buffer.ReplayState;
import rb.buffer.Strategy;
import rb.paxos.*;
import rb.snap.*;
import rb.store.*;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

/**
 * One replica: storage + Paxos + HTTP API. Embeddable (tests start several in one JVM); {@link NodeMain} launches one from the environment.
 *
 * Client API (all JSON unless noted; Authorization: Bearer AUTH_TOKEN when configured):
 *   POST   /v1/push?priority=<float 0..1e6, default 1>   body = raw bytes (1..MAX_PAYLOAD_BYTES), optional X-Request-Id: <uuid> for idempotent retries
 *   GET    /v1/get/{id}                                   200 octet-stream | 404
 *   DELETE /v1/delete/{id}                                {"deleted":bool}
 *   POST|GET /v1/sample?n=<1..1024, default 32>&strategy=uniform|prioritized|recent
 * Ops: GET /healthz /readyz /metrics /v1/status.   Internal: POST /paxos (X-RB-Token when CLUSTER_TOKEN is configured).
 * Status codes: 400 invalid input, 401 bad/missing bearer token, 403 bad cluster token, 404 absent item, 405 wrong method,
 *               413 payload too large, 503 no quorum / timeout.
 */
public final class NodeServer implements AutoCloseable {
    public static final int MAX_SAMPLE = 1024;
    public static final int MAX_VALUE_BYTES = (1 << 24) - 16;   // LogEngine limit (16 MiB) minus headers

    /** Validated configuration; see {@link #fromEnv}. */
    public record Settings(int id, Map<Integer, URI> peers, int port, Path dataDir, String mode, String engine, long cacheBytes, int capacity,
                           boolean fsync, long snapEvery, String snapshotUrl, String snapshotDir, String hdfsUser, int httpThreads,
                           long opTimeoutMs, long rpcTimeoutMs, long forwardTimeoutMs, long quorumTimeoutMs,
                           String authToken, String clusterToken, int maxPayloadBytes) {
        public Settings {
            if (!peers.containsKey(id)) throw new IllegalArgumentException("NODE_ID " + id + " is not in PEERS " + peers.keySet());
            if (id < 0 || id >= 1024) throw new IllegalArgumentException("NODE_ID must be in [0,1024)");
            if (!Set.of("hybrid", "disk", "memory").contains(mode)) throw new IllegalArgumentException("MODE must be hybrid|disk|memory, got " + mode);
            if (!Set.of("log", "rocksdb").contains(engine)) throw new IllegalArgumentException("ENGINE must be log|rocksdb, got " + engine);
            if (capacity < 1) throw new IllegalArgumentException("CAPACITY must be >= 1");
            if (cacheBytes < 0) throw new IllegalArgumentException("CACHE_MB must be >= 0");
            if (opTimeoutMs < 100) throw new IllegalArgumentException("OP_TIMEOUT_MS must be >= 100");
            if (maxPayloadBytes < 1 || maxPayloadBytes > MAX_VALUE_BYTES) throw new IllegalArgumentException("MAX_PAYLOAD_BYTES must be in [1," + MAX_VALUE_BYTES + "]");
        }

        private static String get(Map<String, String> e, String k, String d) { String v = e.get(k); return v == null || v.isBlank() ? d : v.trim(); }

        /** Environment: NODE_ID PEERS PORT DATA_DIR MODE ENGINE CACHE_MB CAPACITY FSYNC SNAP_EVERY SNAPSHOT_URL SNAPSHOT_DIR HDFS_USER HTTP_THREADS
         *  OP_TIMEOUT_MS RPC_TIMEOUT_MS FORWARD_TIMEOUT_MS QUORUM_TIMEOUT_MS AUTH_TOKEN CLUSTER_TOKEN MAX_PAYLOAD_BYTES (HOSTNAME used for default NODE_ID). */
        public static Settings fromEnv(Map<String, String> e) {
            String host = get(e, "HOSTNAME", "rb-0"); int ord = 0;
            try { ord = Integer.parseInt(host.substring(host.lastIndexOf('-') + 1)); } catch (RuntimeException ignore) { }
            int id = Integer.parseInt(get(e, "NODE_ID", String.valueOf(ord)));
            Map<Integer, URI> peers = new TreeMap<>();
            for (String p : get(e, "PEERS", "0=http://localhost:8080").split(",")) {
                String[] kv = p.split("=", 2);
                if (kv.length != 2) throw new IllegalArgumentException("PEERS entries must look like id=http://host:port, got '" + p + "'");
                peers.put(Integer.parseInt(kv[0].trim()), URI.create(kv[1].trim()));
            }
            String at = get(e, "AUTH_TOKEN", ""), ct = get(e, "CLUSTER_TOKEN", "");
            return new Settings(id, peers, Integer.parseInt(get(e, "PORT", "8080")), Paths.get(get(e, "DATA_DIR", "./data")),
                    get(e, "MODE", "hybrid").toLowerCase(), get(e, "ENGINE", "log").toLowerCase(), Long.parseLong(get(e, "CACHE_MB", "256")) << 20,
                    Integer.parseInt(get(e, "CAPACITY", "1000000")), Boolean.parseBoolean(get(e, "FSYNC", "true")), Long.parseLong(get(e, "SNAP_EVERY", "50000")),
                    get(e, "SNAPSHOT_URL", ""), get(e, "SNAPSHOT_DIR", ""), get(e, "HDFS_USER", "rb"), Integer.parseInt(get(e, "HTTP_THREADS", "128")),
                    Long.parseLong(get(e, "OP_TIMEOUT_MS", "5000")), Long.parseLong(get(e, "RPC_TIMEOUT_MS", "1000")),
                    Long.parseLong(get(e, "FORWARD_TIMEOUT_MS", "6000")), Long.parseLong(get(e, "QUORUM_TIMEOUT_MS", "2000")),
                    at.isEmpty() ? null : at, ct.isEmpty() ? null : ct, Integer.parseInt(get(e, "MAX_PAYLOAD_BYTES", String.valueOf(MAX_VALUE_BYTES))));
        }
    }

    // ---- response plumbing ----
    private record Reply(int code, String contentType, byte[] body) { }
    private static final class HttpError extends RuntimeException { final int code; HttpError(int code, String msg) { super(msg); this.code = code; } }
    private interface Handler { Reply handle(HttpExchange ex) throws Exception; }

    private final Settings s;
    private final PaxosNode node;
    private final ReplicatedBuffer buf;
    private final ReplayState sm;
    private final Metrics met = new Metrics();
    private final HttpServer srv;
    private final ExecutorService httpPool;
    private final Thread monitor;
    private volatile boolean stopping;

    public static NodeServer start(Settings s, Runnable onFatalExit) throws IOException { return new NodeServer(s, onFatalExit); }

    private NodeServer(Settings s, Runnable onFatalExit) throws IOException {
        this.s = s;
        Engine eng = s.mode().equals("memory") ? null : Engines.open(s.engine(), s.dataDir());
        long cb = s.mode().equals("memory") ? Long.MAX_VALUE : s.mode().equals("disk") ? 0 : s.cacheBytes();
        this.sm = new ReplayState(new TieredStore(eng, cb, 250), s.capacity(), 0.6);

        SnapshotStore snaps = s.snapshotUrl().isEmpty()
                ? new LocalSnapshotStore(s.snapshotDir().isEmpty() ? s.dataDir().resolve("snapshots") : Paths.get(s.snapshotDir()))
                : new WebHdfsSnapshotStore(s.snapshotUrl(), s.hdfsUser());
        PaxosNode.Config cfg = new PaxosNode.Config();
        cfg.snapEvery = s.snapEvery(); cfg.opTimeoutMs = s.opTimeoutMs(); cfg.quorumTimeoutMs = s.quorumTimeoutMs();

        Log.info("starting", "node", s.id(), "mode", s.mode(), "engine", s.engine(), "peers", s.peers().size(), "cacheMb", s.cacheBytes() >> 20,
                "capacity", s.capacity(), "snapshots", s.snapshotUrl().isEmpty() ? "local" : s.snapshotUrl(), "auth", s.authToken() != null, "clusterToken", s.clusterToken() != null);
        HttpTransport tx = new HttpTransport(s.peers(), s.clusterToken(), 400, s.rpcTimeoutMs(), s.forwardTimeoutMs());
        this.node = new PaxosNode(s.id(), new ArrayList<>(s.peers().keySet()), tx, s.dataDir().resolve("paxos"), s.fsync(), sm, snaps, cfg);
        node.logSink = m -> Log.warn("paxos_event", "detail", m);
        node.onFatal = () -> { Log.error("fatal_apply_failure_exiting"); onFatalExit.run(); };   // crash-only: restart recovers from the log
        this.buf = new ReplicatedBuffer(node, sm, Math.max(1, s.capacity() / 10));
        Log.info("recovered", "applied", node.applied(), "items", sm.size(), "firstRetainedSlot", node.firstRetained());

        srv = HttpServer.create(new InetSocketAddress(s.port()), 1024);
        httpPool = Executors.newFixedThreadPool(s.httpThreads(), r -> { Thread t = new Thread(r, "http"); t.setDaemon(true); return t; });
        srv.setExecutor(httpPool);
        routes();
        srv.start();
        Log.info("listening", "port", port());

        monitor = new Thread(this::monitorLoop, "monitor");
        monitor.setDaemon(true); monitor.start();
    }

    public int port() { return srv.getAddress().getPort(); }
    public PaxosNode node() { return node; }
    public ReplicatedBuffer buffer() { return buf; }
    public ReplayState state() { return sm; }

    // ---- routing ----
    private long waitMs() { return s.opTimeoutMs() + 1000; }

    private void routes() {
        reg("/v1/push", "push", true, ex -> {
            method(ex, "POST");
            float pr = parsePriority(query(ex, "priority", "1"));
            UUID rid = requestId(ex);
            byte[] body = ex.getRequestBody().readNBytes(s.maxPayloadBytes() + 1);
            if (body.length > s.maxPayloadBytes()) throw new HttpError(413, "payload exceeds " + s.maxPayloadBytes() + " bytes");
            if (body.length == 0) throw new HttpError(400, "empty payload");
            long id = buf.push(body, pr, rid).get(waitMs(), TimeUnit.MILLISECONDS);
            return json(200, "{\"id\":" + id + "}");
        });
        reg("/v1/get/", "get", true, ex -> {
            method(ex, "GET");
            byte[] v = buf.get(parseId(ex)).get(waitMs(), TimeUnit.MILLISECONDS);
            return v == null ? json(404, "{\"error\":\"not found\"}") : new Reply(200, "application/octet-stream", v);
        });
        reg("/v1/delete/", "delete", true, ex -> {
            method(ex, "DELETE");
            return json(200, "{\"deleted\":" + buf.delete(parseId(ex), requestId(ex)).get(waitMs(), TimeUnit.MILLISECONDS) + "}");
        });
        reg("/v1/sample", "sample", true, ex -> {
            method(ex, "GET", "POST");
            int n = parseInt(query(ex, "n", "32"), "n", 1, MAX_SAMPLE);
            String st = query(ex, "strategy", "uniform").toLowerCase();
            if (!Set.of("uniform", "prioritized", "recent").contains(st)) throw new HttpError(400, "strategy must be uniform|prioritized|recent");
            List<Item> items = buf.sample(n, Strategy.parse(st)).get(waitMs(), TimeUnit.MILLISECONDS);
            StringBuilder sb = new StringBuilder("{\"items\":[");
            for (int i = 0; i < items.size(); i++) {
                Item it = items.get(i);
                if (i > 0) sb.append(',');
                sb.append("{\"id\":").append(it.id()).append(",\"priority\":").append(it.priority()).append(",\"data\":\"").append(Base64.getEncoder().encodeToString(it.data())).append("\"}");
            }
            return json(200, sb.append("]}").toString());
        });
        reg("/v1/status", "status", true, ex -> json(200, String.format(
                "{\"node\":%d,\"leader\":%b,\"applied\":%d,\"items\":%d,\"firstRetainedSlot\":%d,\"retainedLogEntries\":%d,\"logBytes\":%d,\"snapshotFailures\":%d,\"stateHash\":\"%s\"}",
                s.id(), node.isLeading(), node.applied(), sm.size(), node.firstRetained(), node.retainedEntries(), node.logBytes(), node.snapshotFailures.get(), sm.stateHash())));
        reg("/healthz", "healthz", false, ex -> new Reply(200, "text/plain", "ok".getBytes()));
        reg("/readyz", "readyz", false, ex -> {
            boolean ready = node.applied() >= 0 || s.peers().size() == 1;
            return new Reply(ready ? 200 : 503, "text/plain", (ready ? "ready" : "catching-up").getBytes());
        });
        reg("/metrics", "metrics", false, ex -> new Reply(200, "text/plain; version=0.0.4", met.render(gauges()).getBytes(StandardCharsets.UTF_8)));

        srv.createContext("/paxos", ex -> {   // internal replica RPC (binary)
            try {
                if (s.clusterToken() != null && !safeEq(s.clusterToken(), ex.getRequestHeaders().getFirst(HttpTransport.TOKEN_HEADER))) { ex.sendResponseHeaders(403, -1); return; }
                byte[] out = node.handle(Msg.decode(ex.getRequestBody().readAllBytes())).encode();
                ex.sendResponseHeaders(200, out.length); ex.getResponseBody().write(out);
            } catch (Exception e) { try { ex.sendResponseHeaders(500, -1); } catch (IOException ignore) { } }
            finally { ex.close(); }
        });
    }

    private void reg(String path, String op, boolean clientAuth, Handler h) {
        srv.createContext(path, ex -> {
            long t0 = System.nanoTime(); String outcome = "ok";
            try {
                if (clientAuth && s.authToken() != null && !safeEq("Bearer " + s.authToken(), ex.getRequestHeaders().getFirst("Authorization"))) {
                    ex.getResponseHeaders().add("WWW-Authenticate", "Bearer");
                    throw new HttpError(401, "missing or invalid bearer token");
                }
                write(ex, h.handle(ex));
            } catch (HttpError e) {
                outcome = "http_" + e.code; write(ex, json(e.code, "{\"error\":\"" + esc(e.getMessage()) + "\"}"));
            } catch (TimeoutException | ExecutionException e) {
                outcome = "unavailable";
                Log.warn("request_failed", "op", op, "err", String.valueOf(e.getCause() != null ? e.getCause() : e));
                write(ex, json(503, "{\"error\":\"unavailable\"}"));
            } catch (Exception e) {
                outcome = "error"; Log.error("request_error", "op", op, "err", e.toString());
                write(ex, json(500, "{\"error\":\"internal\"}"));
            } finally { met.observe(op, outcome, System.nanoTime() - t0); ex.close(); }
        });
    }

    private static void write(HttpExchange ex, Reply r) {
        try { ex.getResponseHeaders().set("Content-Type", r.contentType()); ex.sendResponseHeaders(r.code(), r.body().length == 0 ? -1 : r.body().length); if (r.body().length > 0) ex.getResponseBody().write(r.body()); }
        catch (IOException ignore) { /* client went away */ }
    }
    private static Reply json(int code, String body) { return new Reply(code, "application/json", body.getBytes(StandardCharsets.UTF_8)); }
    private static String esc(String m) { return m == null ? "" : m.replace("\\", "\\\\").replace("\"", "'"); }
    private static boolean safeEq(String a, String b) { return b != null && MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8)); }

    // ---- request validation helpers ----
    private static void method(HttpExchange ex, String... allowed) {
        for (String m : allowed) if (m.equals(ex.getRequestMethod())) return;
        throw new HttpError(405, "method " + ex.getRequestMethod() + " not allowed; use " + String.join("|", allowed));
    }
    private static String query(HttpExchange ex, String k, String d) {
        String qs = ex.getRequestURI().getRawQuery(); if (qs == null) return d;
        for (String kv : qs.split("&")) { String[] p = kv.split("=", 2); if (p[0].equals(k) && p.length > 1) return p[1]; }
        return d;
    }
    private static int parseInt(String v, String name, int lo, int hi) {
        try { int n = Integer.parseInt(v); if (n < lo || n > hi) throw new HttpError(400, name + " must be in [" + lo + "," + hi + "]"); return n; }
        catch (NumberFormatException e) { throw new HttpError(400, name + " must be an integer"); }
    }
    private static float parsePriority(String v) {
        try { float p = Float.parseFloat(v); if (!Float.isFinite(p) || p < 0 || p > 1e6f) throw new HttpError(400, "priority must be a finite number in [0,1e6]"); return p; }
        catch (NumberFormatException e) { throw new HttpError(400, "priority must be a number"); }
    }
    private static long parseId(HttpExchange ex) {
        String p = ex.getRequestURI().getPath();
        try { long id = Long.parseLong(p.substring(p.lastIndexOf('/') + 1)); if (id < 0) throw new HttpError(400, "id must be >= 0"); return id; }
        catch (NumberFormatException e) { throw new HttpError(400, "id must be an integer"); }
    }
    private static UUID requestId(HttpExchange ex) {
        String h = ex.getRequestHeaders().getFirst("X-Request-Id");
        if (h == null || h.isBlank()) return UUID.randomUUID();
        try { return UUID.fromString(h.trim()); } catch (IllegalArgumentException e) { throw new HttpError(400, "X-Request-Id must be a UUID"); }
    }

    // ---- observability ----
    private Map<String, Double> gauges() {
        TieredStore ts = sm.store(); Map<String, Double> g = new LinkedHashMap<>(); Runtime rt = Runtime.getRuntime();
        g.put("rb_is_leader", node.isLeading() ? 1.0 : 0.0); g.put("rb_applied_index", (double) node.applied()); g.put("rb_items", (double) sm.size());
        g.put("rb_cache_bytes", (double) ts.cacheBytes()); g.put("rb_cache_dirty_entries", (double) ts.dirtyEntries()); g.put("rb_backing_bytes", (double) ts.backingBytes());
        g.put("rb_cache_hits_total", (double) ts.hits.get()); g.put("rb_cache_misses_total", (double) ts.misses.get()); g.put("rb_cache_evictions_total", (double) ts.evictions.get());
        g.put("rb_paxos_phase1_total", (double) node.phase1Count.get()); g.put("rb_paxos_forwards_total", (double) node.forwards.get());
        g.put("rb_snapshots_total", (double) node.snapshots.get()); g.put("rb_snapshot_failures_total", (double) node.snapshotFailures.get());
        g.put("rb_snapshot_restores_total", (double) node.restores.get()); g.put("rb_snapshot_missing_payloads_total", (double) ReplayState.NULL_LIVE.get());
        g.put("rb_log_bytes", (double) node.logBytes()); g.put("rb_log_first_retained_slot", (double) node.firstRetained());
        g.put("rb_jvm_heap_used_bytes", (double) (rt.totalMemory() - rt.freeMemory())); g.put("rb_jvm_heap_max_bytes", (double) rt.maxMemory());
        return g;
    }

    private void monitorLoop() {   // structured events for state transitions (alerts / runbook consume these)
        boolean lead = false; long snaps0 = 0, restores0 = 0, fails0 = 0;
        while (!stopping) {
            try { Thread.sleep(500); } catch (InterruptedException e) { return; }
            if (node.isLeading() != lead) { lead = node.isLeading(); Log.info("leadership_change", "node", s.id(), "leader", lead, "ballot", node.ballot()); }
            if (node.snapshots.get() != snaps0) { snaps0 = node.snapshots.get(); Log.info("snapshot_saved", "count", snaps0, "firstRetainedSlot", node.firstRetained()); }
            if (node.restores.get() != restores0) { restores0 = node.restores.get(); Log.warn("snapshot_restore", "count", restores0, "applied", node.applied()); }
            if (node.snapshotFailures.get() != fails0) { fails0 = node.snapshotFailures.get(); Log.warn("snapshot_failed", "count", fails0, "err", node.lastSnapshotError); }
        }
    }

    /** Graceful stop: stop accepting requests, flush the cache, close files. */
    @Override public void close() {
        if (stopping) return;
        stopping = true;
        srv.stop(1); httpPool.shutdown();
        buf.close();
    }
}
