package rb.server;

import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/** Minimal Prometheus-format metrics (counters + latency histograms); scraped by Prometheus/Grafana or Datadog's OpenMetrics check. */
public final class Metrics {
    private static final double[] BUCKETS_MS = {1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000};
    private static final class Hist { final AtomicLong[] b = new AtomicLong[BUCKETS_MS.length + 1]; final AtomicLong count = new AtomicLong(), sumUs = new AtomicLong(); Hist() { for (int i = 0; i < b.length; i++) b[i] = new AtomicLong(); } }
    private final Map<String, Hist> hist = new ConcurrentSkipListMap<>();
    private final Map<String, AtomicLong> counters = new ConcurrentSkipListMap<>();

    public void inc(String name) { counters.computeIfAbsent(name, k -> new AtomicLong()).incrementAndGet(); }
    public void observe(String op, String outcome, long nanos) {
        Hist h = hist.computeIfAbsent(op, k -> new Hist());
        double ms = nanos / 1e6; int i = 0;
        while (i < BUCKETS_MS.length && ms > BUCKETS_MS[i]) i++;
        h.b[i].incrementAndGet(); h.count.incrementAndGet(); h.sumUs.addAndGet(nanos / 1000);
        inc("rb_requests_total{op=\"" + op + "\",outcome=\"" + outcome + "\"}");
    }

    public String render(Map<String, Double> gauges) {
        StringBuilder sb = new StringBuilder();
        counters.forEach((k, v) -> sb.append(k.contains("{") ? k : k).append(' ').append(v.get()).append('\n'));
        hist.forEach((op, h) -> {
            long cum = 0;
            for (int i = 0; i < BUCKETS_MS.length; i++) { cum += h.b[i].get(); sb.append("rb_request_duration_ms_bucket{op=\"").append(op).append("\",le=\"").append(BUCKETS_MS[i]).append("\"} ").append(cum).append('\n'); }
            cum += h.b[BUCKETS_MS.length].get();
            sb.append("rb_request_duration_ms_bucket{op=\"").append(op).append("\",le=\"+Inf\"} ").append(cum).append('\n');
            sb.append("rb_request_duration_ms_count{op=\"").append(op).append("\"} ").append(h.count.get()).append('\n');
            sb.append("rb_request_duration_ms_sum{op=\"").append(op).append("\"} ").append(h.sumUs.get() / 1000.0).append('\n');
        });
        gauges.forEach((k, v) -> sb.append(k).append(' ').append(v).append('\n'));
        return sb.toString();
    }
}
