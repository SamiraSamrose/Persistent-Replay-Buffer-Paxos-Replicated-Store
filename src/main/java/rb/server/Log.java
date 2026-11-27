package rb.server;

import java.time.Instant;

/** Structured (JSON-lines) logging to stdout: `Log.info("event", "k", v, ...)`. */
public final class Log {
    private static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "'").replace("\n", " "); }
    public static void log(String level, String event, Object... kv) {
        StringBuilder sb = new StringBuilder("{\"ts\":\"").append(Instant.now()).append("\",\"level\":\"").append(level).append("\",\"event\":\"").append(event).append('"');
        for (int i = 0; i + 1 < kv.length; i += 2) {
            Object v = kv[i + 1];
            sb.append(",\"").append(kv[i]).append("\":");
            if (v instanceof Number || v instanceof Boolean) sb.append(v); else sb.append('"').append(esc(String.valueOf(v))).append('"');
        }
        System.out.println(sb.append('}'));
    }
    public static void info(String e, Object... kv) { log("info", e, kv); }
    public static void warn(String e, Object... kv) { log("warn", e, kv); }
    public static void error(String e, Object... kv) { log("error", e, kv); }
}
