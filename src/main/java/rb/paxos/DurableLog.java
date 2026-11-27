package rb.paxos;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.CRC32;

/** Append-only, CRC-framed durable record of acceptor state (promises, accepts) and learned (chosen) values. */
final class DurableLog implements Closeable {
    static final class State {
        long promised = -1, first = 0;
        final TreeMap<Long, PaxosNode.Acc> accepted = new TreeMap<>();
        final TreeMap<Long, byte[]> chosen = new TreeMap<>();
    }
    private static final byte PROMISE = 1, ACCEPT = 2, CHOSEN = 3, FIRST = 4;
    private final Path file; private final boolean fsync; private FileChannel ch; private long end; private volatile boolean closedFlag;

    DurableLog(Path dir, boolean fsync) throws IOException {
        Files.createDirectories(dir);
        this.file = dir.resolve("paxos.log"); this.fsync = fsync;
    }

    State load() throws IOException {
        ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        State s = new State();
        long size = ch.size(), pos = 0;
        ByteBuffer h = ByteBuffer.allocate(8);
        while (pos + 8 <= size) {
            h.clear(); readFully(h, pos); h.flip();
            int len = h.getInt(), crc = h.getInt();
            if (len < 1 || pos + 8 + len > size) break;
            byte[] body = new byte[len]; readFully(ByteBuffer.wrap(body), pos + 8);
            CRC32 c = new CRC32(); c.update(body);
            if ((int) c.getValue() != crc) break;
            ByteBuffer b = ByteBuffer.wrap(body);
            switch (b.get()) {
                case PROMISE -> s.promised = Math.max(s.promised, b.getLong());
                case ACCEPT -> { long slot = b.getLong(), bal = b.getLong(); byte[] d = new byte[b.getInt()]; b.get(d); s.accepted.put(slot, new PaxosNode.Acc(bal, d)); }
                case CHOSEN -> { long slot = b.getLong(); byte[] d = new byte[b.getInt()]; b.get(d); s.chosen.put(slot, d); s.accepted.remove(slot); }
                case FIRST -> s.first = Math.max(s.first, b.getLong());
                default -> { }
            }
            pos += 8 + len;
        }
        if (pos < size) ch.truncate(pos);
        end = pos;
        s.accepted.headMap(s.first).clear(); s.chosen.headMap(s.first).clear();
        return s;
    }

    private void readFully(ByteBuffer b, long pos) throws IOException {
        while (b.hasRemaining()) { int r = ch.read(b, pos + b.position()); if (r < 0) throw new EOFException(); }
    }

    private void write(FileChannel c, long at, byte[] body) throws IOException {
        CRC32 crc = new CRC32(); crc.update(body);
        ByteBuffer b = ByteBuffer.allocate(8 + body.length);
        b.putInt(body.length).putInt((int) crc.getValue()).put(body); b.flip();
        long p = at; while (b.hasRemaining()) p += c.write(b, p);
    }

    private synchronized void append(byte[] body) {
        if (closedFlag) throw new IllegalStateException("log closed");
        try { write(ch, end, body); end += 8 + body.length; if (fsync) ch.force(false); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }

    void promise(long ballot) { append(ByteBuffer.allocate(9).put(PROMISE).putLong(ballot).array()); }
    void accept(long slot, long ballot, byte[] d) { append(ByteBuffer.allocate(1 + 8 + 8 + 4 + d.length).put(ACCEPT).putLong(slot).putLong(ballot).putInt(d.length).put(d).array()); }
    void chosen(long slot, byte[] d) { append(ByteBuffer.allocate(1 + 8 + 4 + d.length).put(CHOSEN).putLong(slot).putInt(d.length).put(d).array()); }

    /** Rewrite the log keeping only state at/after s.first (called after a durable snapshot covers everything before it). */
    synchronized void rewrite(State s) {
        if (closedFlag) throw new IllegalStateException("log closed");
        Path tmp = file.resolveSibling("paxos.log.new");
        try {
            try (FileChannel nc = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                long at = 0;
                java.util.List<byte[]> recs = new java.util.ArrayList<>();
                recs.add(ByteBuffer.allocate(9).put(FIRST).putLong(s.first).array());
                recs.add(ByteBuffer.allocate(9).put(PROMISE).putLong(s.promised).array());
                for (Map.Entry<Long, PaxosNode.Acc> e : s.accepted.entrySet()) { byte[] d = e.getValue().data(); recs.add(ByteBuffer.allocate(1 + 8 + 8 + 4 + d.length).put(ACCEPT).putLong(e.getKey()).putLong(e.getValue().ballot()).putInt(d.length).put(d).array()); }
                for (Map.Entry<Long, byte[]> e : s.chosen.entrySet()) { byte[] d = e.getValue(); recs.add(ByteBuffer.allocate(1 + 8 + 4 + d.length).put(CHOSEN).putLong(e.getKey()).putInt(d.length).put(d).array()); }
                for (byte[] r : recs) { write(nc, at, r); at += 8 + r.length; }
                nc.force(true);
                ch.close();
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                ch = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
                end = at;
            }
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    public synchronized void close() throws IOException { closedFlag = true; if (ch != null) ch.close(); }
    synchronized long size() { return end; }
}
