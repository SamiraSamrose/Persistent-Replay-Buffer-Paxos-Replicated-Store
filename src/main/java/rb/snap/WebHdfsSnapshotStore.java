package rb.snap;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.regex.*;

/**
 * Snapshots on HDFS through the WebHDFS REST API (no Hadoop client dependency).
 * base example: http://namenode:9870/webhdfs/v1/replay-snapshots
 * CREATE is the documented two-step protocol: PUT to the namenode (no body) -> 307 -> PUT the data to the datanode.
 */
public final class WebHdfsSnapshotStore implements SnapshotStore {
    private final String base, user;
    private final HttpClient noRedirect = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(Duration.ofSeconds(5)).build();
    private final HttpClient follow = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).connectTimeout(Duration.ofSeconds(5)).build();
    private static final Pattern SUFFIX = Pattern.compile("\"pathSuffix\"\\s*:\\s*\"(snap-\\d{20}\\.bin)\"");

    public WebHdfsSnapshotStore(String base, String user) { this.base = base.replaceAll("/+$", ""); this.user = user; }

    private URI url(String file, String op, String extra) {
        return URI.create(base + (file.isEmpty() ? "" : "/" + file) + "?op=" + op + "&user.name=" + user + extra);
    }

    public void save(long index, Path file) throws IOException {
        try {
            String name = LocalSnapshotStore.name(index);
            HttpResponse<Void> r1 = noRedirect.send(HttpRequest.newBuilder(url(name, "CREATE", "&overwrite=true"))
                    .PUT(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.discarding());
            if (r1.statusCode() != 307 && r1.statusCode() != 201) throw new IOException("webhdfs CREATE step1: " + r1.statusCode());
            URI target = r1.statusCode() == 307 ? URI.create(r1.headers().firstValue("Location").orElseThrow()) : url(name, "CREATE", "&overwrite=true");
            HttpResponse<Void> r2 = noRedirect.send(HttpRequest.newBuilder(target).PUT(HttpRequest.BodyPublishers.ofFile(file)).build(), HttpResponse.BodyHandlers.discarding());
            if (r2.statusCode() != 201) throw new IOException("webhdfs CREATE step2: " + r2.statusCode());
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
    }

    private List<String> list() throws IOException, InterruptedException {
        HttpResponse<String> r = follow.send(HttpRequest.newBuilder(url("", "LISTSTATUS", "")).GET().build(), HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() == 404) return List.of();
        if (r.statusCode() != 200) throw new IOException("webhdfs LISTSTATUS: " + r.statusCode());
        List<String> out = new ArrayList<>();
        Matcher m = SUFFIX.matcher(r.body());
        while (m.find()) out.add(m.group(1));
        Collections.sort(out);
        return out;
    }

    public long fetchLatest(Path dest) throws IOException {
        try {
            List<String> ns = list();
            if (ns.isEmpty()) return -1;
            String last = ns.get(ns.size() - 1);
            HttpResponse<Path> r = follow.send(HttpRequest.newBuilder(url(last, "OPEN", "")).GET().build(),
                    HttpResponse.BodyHandlers.ofFile(dest, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE));
            if (r.statusCode() != 200) throw new IOException("webhdfs OPEN: " + r.statusCode());
            return LocalSnapshotStore.parse(last);
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
    }

    public void prune(int keep) throws IOException {
        try {
            List<String> ns = list();
            for (int i = 0; i < ns.size() - keep; i++)
                follow.send(HttpRequest.newBuilder(url(ns.get(i), "DELETE", "")).DELETE().build(), HttpResponse.BodyHandlers.discarding());
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IOException(e); }
    }
}
