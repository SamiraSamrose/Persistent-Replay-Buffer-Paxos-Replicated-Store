package rb.paxos;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.Map;

/** Paxos RPC over HTTP/1.1 (keep-alive). Timeouts: connect 400 ms, RPC 1 s, FORWARD 6 s by default. Optional shared secret in X-RB-Token. */
public final class HttpTransport implements Transport {
    public static final String TOKEN_HEADER = "X-RB-Token";
    private final Map<Integer, URI> peers; private final String token; private final Duration rpc, forward;
    private final HttpClient client;

    public HttpTransport(Map<Integer, URI> peers) { this(peers, null, 400, 1000, 6000); }

    public HttpTransport(Map<Integer, URI> peers, String token, long connectMs, long rpcMs, long forwardMs) {
        this.peers = peers; this.token = token; this.rpc = Duration.ofMillis(rpcMs); this.forward = Duration.ofMillis(forwardMs);
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(connectMs)).version(HttpClient.Version.HTTP_1_1).build();
    }

    public Msg call(int to, Msg m) throws IOException {
        URI u = peers.get(to);
        if (u == null) throw new IOException("unknown peer " + to);
        try {
            HttpRequest.Builder b = HttpRequest.newBuilder(u.resolve("/paxos")).timeout(m.type == Msg.FORWARD ? forward : rpc)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(m.encode()));
            if (token != null) b.header(TOKEN_HEADER, token);
            HttpResponse<byte[]> r = client.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
            if (r.statusCode() != 200) throw new IOException("peer " + to + " status " + r.statusCode());
            return Msg.decode(r.body());
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
    }
}
