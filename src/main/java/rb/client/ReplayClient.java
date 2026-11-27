package rb.client;

import rb.buffer.Buffer;
import rb.buffer.Item;
import rb.buffer.Strategy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * HTTP implementation of {@link Buffer} for services that talk to a replica group (any replica serves any request).
 * Client policy (matches the operating targets in the specification):
 *  - 5 s overall deadline per operation, at most 3 attempts, exponential backoff 50 ms x 2^n with jitter;
 *  - retry budget: retries never exceed ~10 % of requests (plus a small floor), preventing retry storms;
 *  - retryable: I/O errors, timeouts, HTTP 429/502/503/504; not retryable: 400/401/403/413 (reported as {@link ApiException});
 *  - push/delete carry an X-Request-Id (UUID) reused across attempts, so a retried request is applied exactly once server-side;
 *  - attempts rotate across the configured endpoints (failover).
 */
public final class ReplayClient implements Buffer {
    public static final class Options {
        public List<URI> endpoints;
        public String token;                 // AUTH_TOKEN (bearer), optional
        public long timeoutMs = 5000;
        public int maxAttempts = 3;
        public long backoffBaseMs = 50;
        public double retryBudget = 0.10;
        public int retryFloor = 10;
        public Options(URI... endpoints) { this.endpoints = List.of(endpoints); }
    }

    public static final class ApiException extends RuntimeException {
        public final int status;
        public ApiException(int status, String body) { super("HTTP " + status + ": " + body); this.status = status; }
    }

    private record Reply(int status, byte[] body) { String text() { return new String(body, StandardCharsets.UTF_8); } }

    private static final Pattern ID = Pattern.compile("\"id\"\\s*:\\s*(\\d+)");
    private static final Pattern DELETED = Pattern.compile("\"deleted\"\\s*:\\s*(true|false)");
    private static final Pattern ITEMS = Pattern.compile("\\{\"id\":(\\d+),\"priority\":([-0-9.eE+]+),\"data\":\"([A-Za-z0-9+/=]*)\"\\}");
    private static final Pattern ITEM_COUNT = Pattern.compile("\"items\"\\s*:\\s*(\\d+)");

    private final Options o;
    private final HttpClient http;
    private final AtomicInteger rr = new AtomicInteger();
    private final AtomicLong requests = new AtomicLong(), retries = new AtomicLong();

    public ReplayClient(Options o) {
        if (o.endpoints == null || o.endpoints.isEmpty()) throw new IllegalArgumentException("at least one endpoint");
        this.o = o;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(Math.min(o.timeoutMs, 1000))).version(HttpClient.Version.HTTP_1_1).build();
    }

    public long requests() { return requests.get(); }
    public long retries() { return retries.get(); }

    // ---- Buffer API ----
    @Override public CompletableFuture<Long> push(byte[] data, float priority) {
        return send("POST", "/v1/push?priority=" + priority, data, UUID.randomUUID()).thenApply(r -> need(r, ID));
    }
    @Override public CompletableFuture<byte[]> get(long id) {
        return send("GET", "/v1/get/" + id, null, null).thenApply(r -> r.status() == 404 ? null : r.body());
    }
    @Override public CompletableFuture<Boolean> delete(long id) {
        return send("DELETE", "/v1/delete/" + id, null, UUID.randomUUID()).thenApply(r -> {
            Matcher m = DELETED.matcher(r.text()); if (!m.find()) throw new ApiException(r.status(), r.text()); return Boolean.parseBoolean(m.group(1)); });
    }
    @Override public CompletableFuture<List<Item>> sample(int n, Strategy s) {
        return send("POST", "/v1/sample?n=" + n + "&strategy=" + s.name().toLowerCase(), new byte[0], null).thenApply(r -> {
            List<Item> out = new ArrayList<>(); Matcher m = ITEMS.matcher(r.text());
            while (m.find()) out.add(new Item(Long.parseLong(m.group(1)), Float.parseFloat(m.group(2)), Base64.getDecoder().decode(m.group(3))));
            return out; });
    }
    /** Items currently held by the replica that answers (blocking convenience). */
    @Override public long size() {
        Reply r = send("GET", "/v1/status", null, null).join();
        Matcher m = ITEM_COUNT.matcher(r.text()); return m.find() ? Long.parseLong(m.group(1)) : -1;
    }
    @Override public void close() { }

    private static long need(Reply r, Pattern p) { Matcher m = p.matcher(r.text()); if (!m.find()) throw new ApiException(r.status(), r.text()); return Long.parseLong(m.group(1)); }

    // ---- transport with retry policy ----
    private CompletableFuture<Reply> send(String method, String path, byte[] body, UUID requestId) {
        requests.incrementAndGet();
        int start = Math.floorMod(rr.getAndIncrement(), o.endpoints.size());
        return attempt(method, path, body, requestId, start, 0, System.nanoTime() + o.timeoutMs * 1_000_000L);
    }

    private CompletableFuture<Reply> attempt(String method, String path, byte[] body, UUID rid, int start, int n, long deadlineNanos) {
        long remainingMs = Math.max(1, (deadlineNanos - System.nanoTime()) / 1_000_000);
        long perAttempt = Math.max(250, remainingMs / Math.max(1, o.maxAttempts - n));   // share the deadline across the attempts left
        URI base = o.endpoints.get((start + n) % o.endpoints.size());
        HttpRequest.Builder b = HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofMillis(Math.min(perAttempt, remainingMs)))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofByteArray(body));
        if (o.token != null) b.header("Authorization", "Bearer " + o.token);
        if (rid != null) b.header("X-Request-Id", rid.toString());

        return http.sendAsync(b.build(), HttpResponse.BodyHandlers.ofByteArray()).handle((resp, err) -> {
            boolean retryable; Reply reply = null; Throwable failure = err;
            if (err == null) {
                int st = resp.statusCode();
                reply = new Reply(st, resp.body());
                if ((st >= 200 && st < 300) || st == 404) return CompletableFuture.completedFuture(reply);
                retryable = st == 429 || st == 502 || st == 503 || st == 504;
                failure = new ApiException(st, reply.text());
            } else retryable = true;

            long left = (deadlineNanos - System.nanoTime()) / 1_000_000;
            if (retryable && n + 1 < o.maxAttempts && left > 50 && budgetAllows()) {
                retries.incrementAndGet();
                long cap = o.backoffBaseMs << n;                                         // 50, 100, 200 ms ...
                long delay = Math.min(left - 1, ThreadLocalRandom.current().nextLong(cap / 2, cap + 1));   // jittered
                return CompletableFuture.runAsync(() -> { }, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS))
                        .thenCompose(v -> attempt(method, path, body, rid, start, n + 1, deadlineNanos));
            }
            CompletableFuture<Reply> f = new CompletableFuture<>();
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
            f.completeExceptionally(cause instanceof ApiException ? cause : new ApiException(503, "request failed: " + cause));
            return f;
        }).thenCompose(f -> f);
    }

    private boolean budgetAllows() { return retries.get() < requests.get() * o.retryBudget + o.retryFloor; }
}
