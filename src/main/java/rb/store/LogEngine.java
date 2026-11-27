package rb.store;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Pure-Java persistent engine: Bitcask-style append-only log + in-memory offset index (keys in RAM, values on disk),
 * CRC-protected records, torn-tail recovery and compaction. Default engine so the project runs with zero native deps;
 * RocksEngine (src/optional) is a drop-in for the same interface.
 * Record: [crc32 int][key long][vlen int (-1 = tombstone)][value]. Value size limit 16 MiB.
 */
public final class LogEngine implements Engine {
    private static final int HDR = 16;
    private final Path file;
    private final boolean fsyncEveryWrite;
    private final long compactMinGarbage;
    private FileChannel ch;
    private long end, garbage;
    private LongLongMap idx = new LongLongMap();
    private final ReentrantReadWriteLock rw = new ReentrantReadWriteLock();
    private volatile boolean closed;
    private void ensureOpen() { if (closed) throw new IllegalStateException("engine closed"); }

    public LogEngine(Path dir, boolean fsyncEveryWrite, long compactMinGarbage) {
        try {
            Files.createDirectories(dir);
            this.file = dir.resolve("data.log");
            this.fsyncEveryWrite = fsyncEveryWrite;
            this.compactMinGarbage = compactMinGarbage;
            ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            recover();
        } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private static long pack(long off, int len) { return (off << 24) | len; }
    private static long off(long p) { return p >>> 24; }
    private static int len(long p) { return (int) (p & 0xFFFFFF); }

    private static int crc(long key, int vlen, byte[] val) {
        CRC32 c = new CRC32();
        ByteBuffer b = ByteBuffer.allocate(12); b.putLong(key).putInt(vlen);
        c.update(b.array());
        if (val != null) c.update(val);
        return (int) c.getValue();
    }

    private void readFully(ByteBuffer b, long pos) throws IOException {
        while (b.hasRemaining()) { int r = ch.read(b, pos + b.position()); if (r < 0) throw new IOException("eof"); }
    }

    private void recover() throws IOException {
        long size = ch.size(), pos = 0;
        ByteBuffer h = ByteBuffer.allocate(HDR);
        while (pos + HDR <= size) {
            h.clear(); readFully(h, pos); h.flip();
            int crc = h.getInt(); long key = h.getLong(); int vlen = h.getInt();
            if (vlen < -1 || vlen >= (1 << 24)) break;
            int body = Math.max(vlen, 0);
            if (pos + HDR + body > size) break;
            byte[] val = new byte[body];
            if (body > 0) readFully(ByteBuffer.wrap(val), pos + HDR);
            if (crc(key, vlen, vlen < 0 ? null : val) != crc) break;
            long rec = HDR + body;
            if (vlen < 0) { long old = idx.remove(key); if (old != LongLongMap.NONE) garbage += HDR + len(old); garbage += rec; }
            else { long old = idx.put(key, pack(pos, body)); if (old != LongLongMap.NONE) garbage += HDR + len(old); }
            pos += rec;
        }
        if (pos < size) ch.truncate(pos);
        end = pos;
    }

    private long append(FileChannel c, long at, long key, byte[] val) throws IOException {
        int vlen = val == null ? -1 : val.length;
        ByteBuffer b = ByteBuffer.allocate(HDR + Math.max(vlen, 0));
        b.putInt(crc(key, vlen, val)).putLong(key).putInt(vlen);
        if (val != null) b.put(val);
        b.flip();
        long p = at;
        while (b.hasRemaining()) p += c.write(b, p);
        return p - at;
    }

    @Override public void put(long key, byte[] val) {
        if (val.length >= (1 << 24)) throw new IllegalArgumentException("value too large");
        rw.writeLock().lock();
        try {
            ensureOpen();
            long start = end;
            end += append(ch, end, key, val);
            long old = idx.put(key, pack(start, val.length));
            if (old != LongLongMap.NONE) garbage += HDR + len(old);
            if (fsyncEveryWrite) ch.force(false);
            maybeCompact();
        } catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.writeLock().unlock(); }
    }

    @Override public byte[] get(long key) {
        rw.readLock().lock();
        try {
            ensureOpen();
            long p = idx.get(key);
            if (p == LongLongMap.NONE) return null;
            byte[] v = new byte[len(p)];
            readFully(ByteBuffer.wrap(v), off(p) + HDR);
            return v;
        } catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.readLock().unlock(); }
    }

    @Override public void delete(long key) {
        rw.writeLock().lock();
        try {
            ensureOpen();
            long old = idx.remove(key);
            if (old == LongLongMap.NONE) return;
            garbage += HDR + len(old);
            long n = append(ch, end, key, null);
            end += n; garbage += n;
            maybeCompact();
        } catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.writeLock().unlock(); }
    }

    @Override public void scan(BiConsumer<Long, byte[]> fn) {
        List<long[]> entries = new ArrayList<>();
        rw.readLock().lock();
        try {
            idx.forEach((k, p) -> entries.add(new long[]{k, p}));
            entries.sort((a, b) -> Long.compare(off(a[1]), off(b[1]))); // sequential disk order
            for (long[] e : entries) {
                byte[] v = new byte[len(e[1])];
                readFully(ByteBuffer.wrap(v), off(e[1]) + HDR);
                fn.accept(e[0], v);
            }
        } catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.readLock().unlock(); }
    }

    private void maybeCompact() throws IOException {
        if (garbage > compactMinGarbage && garbage > end / 2) compact();
    }

    /** Rewrite live records into a fresh file and atomically swap. Caller holds the write lock. */
    private void compact() throws IOException {
        Path tmp = file.resolveSibling("data.log.compact");
        LongLongMap ni = new LongLongMap();
        long pos = 0;
        try (FileChannel nc = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            List<long[]> entries = new ArrayList<>();
            idx.forEach((k, p) -> entries.add(new long[]{k, p}));
            entries.sort((a, b) -> Long.compare(off(a[1]), off(b[1])));
            for (long[] e : entries) {
                byte[] v = new byte[len(e[1])];
                readFully(ByteBuffer.wrap(v), off(e[1]) + HDR);
                long n = append(nc, pos, e[0], v);
                ni.put(e[0], pack(pos, v.length));
                pos += n;
            }
            nc.force(true);
        }
        ch.close();
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        ch = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
        idx = ni; end = pos; garbage = 0;
    }

    @Override public void clear() {
        rw.writeLock().lock();
        try { ch.truncate(0); idx.clear(); end = 0; garbage = 0; }
        catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.writeLock().unlock(); }
    }

    @Override public void sync() { try { ensureOpen(); ch.force(true); } catch (IOException e) { throw new UncheckedIOException(e); } }
    @Override public long approxBytes() { return end - garbage; }
    /** Waits for any in-flight write/compaction (write lock) so a closed engine can never swap files under a successor that reopened the directory. */
    @Override public void close() {
        rw.writeLock().lock();
        try { if (closed) return; closed = true; ch.close(); } catch (IOException e) { throw new UncheckedIOException(e); }
        finally { rw.writeLock().unlock(); }
    }
}
