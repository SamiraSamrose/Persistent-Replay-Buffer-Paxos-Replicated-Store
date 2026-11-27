package rb.buffer;

import java.nio.ByteBuffer;
import java.util.UUID;

/**
 * Replicated state-machine command. BARRIER and NOOP never change state (BARRIER is the linearizable-read fence).
 * Wire: type(1) uuidHi(8) uuidLo(8) priority(4) target(8) payloadLen(4) payload.
 * The UUID is the exactly-once key: callers (e.g. HTTP clients via X-Request-Id) may supply it so retries are de-duplicated.
 */
public final class Cmd {
    public static final byte NOOP = 0, PUSH = 1, DELETE = 2, BARRIER = 3;
    public final byte type; public final long hi, lo; public final float priority; public final long target; public final byte[] payload;

    private Cmd(byte t, long hi, long lo, float p, long target, byte[] payload) { this.type = t; this.hi = hi; this.lo = lo; this.priority = p; this.target = target; this.payload = payload; }

    private static Cmd make(byte t, float p, long target, byte[] payload, UUID u) {
        return new Cmd(t, u.getMostSignificantBits(), u.getLeastSignificantBits(), p, target, payload);
    }
    public static Cmd push(byte[] data, float priority) { return push(data, priority, UUID.randomUUID()); }
    public static Cmd push(byte[] data, float priority, UUID requestId) { return make(PUSH, priority, 0, data, requestId); }
    public static Cmd delete(long id) { return delete(id, UUID.randomUUID()); }
    public static Cmd delete(long id, UUID requestId) { return make(DELETE, 0, id, new byte[0], requestId); }
    public static Cmd barrier() { return make(BARRIER, 0, 0, new byte[0], UUID.randomUUID()); }
    public static Cmd noop() { return new Cmd(NOOP, 0, 0, 0, 0, new byte[0]); }

    public byte[] encode() {
        ByteBuffer b = ByteBuffer.allocate(1 + 16 + 4 + 8 + 4 + payload.length);
        b.put(type).putLong(hi).putLong(lo).putFloat(priority).putLong(target).putInt(payload.length).put(payload);
        return b.array();
    }
    public static Cmd decode(byte[] d) {
        ByteBuffer b = ByteBuffer.wrap(d);
        byte t = b.get(); long hi = b.getLong(), lo = b.getLong(); float p = b.getFloat(); long tg = b.getLong();
        byte[] pl = new byte[b.getInt()]; b.get(pl);
        return new Cmd(t, hi, lo, p, tg, pl);
    }
}
