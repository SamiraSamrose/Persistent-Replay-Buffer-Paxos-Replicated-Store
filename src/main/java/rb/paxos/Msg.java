package rb.paxos;

import java.io.*;
import java.util.ArrayList;
import java.util.List;

/** Single wire message type for all Paxos RPCs (compact binary). */
public final class Msg {
    public static final byte PREPARE = 1, PROMISE = 2, ACCEPT = 3, ACCEPTED = 4, COMMIT = 5, FETCH = 6, CHUNK = 7, FORWARD = 8, REPLY = 9;
    public record Ent(long slot, long ballot, byte[] data) {}

    public byte type; public int from; public long ballot, slot, extra; public boolean ok; public byte[] data; public List<Ent> ents = List.of();

    public Msg(byte type, int from) { this.type = type; this.from = from; }

    public byte[] encode() {
        try {
            ByteArrayOutputStream bo = new ByteArrayOutputStream(64 + (data == null ? 0 : data.length));
            DataOutputStream o = new DataOutputStream(bo);
            o.writeByte(type); o.writeInt(from); o.writeLong(ballot); o.writeLong(slot); o.writeLong(extra); o.writeBoolean(ok);
            writeBytes(o, data);
            o.writeInt(ents.size());
            for (Ent e : ents) { o.writeLong(e.slot()); o.writeLong(e.ballot()); writeBytes(o, e.data()); }
            return bo.toByteArray();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public static Msg decode(byte[] b) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(b));
            Msg m = new Msg(in.readByte(), in.readInt());
            m.ballot = in.readLong(); m.slot = in.readLong(); m.extra = in.readLong(); m.ok = in.readBoolean();
            m.data = readBytes(in);
            int n = in.readInt();
            if (n > 0) { List<Ent> l = new ArrayList<>(n); for (int i = 0; i < n; i++) l.add(new Ent(in.readLong(), in.readLong(), readBytes(in))); m.ents = l; }
            return m;
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private static void writeBytes(DataOutputStream o, byte[] d) throws IOException { if (d == null) o.writeInt(-1); else { o.writeInt(d.length); o.write(d); } }
    private static byte[] readBytes(DataInputStream in) throws IOException { int n = in.readInt(); if (n < 0) return null; byte[] d = new byte[n]; in.readFully(d); return d; }
}
