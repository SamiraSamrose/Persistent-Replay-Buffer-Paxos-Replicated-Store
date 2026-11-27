package rb.store;

import org.rocksdb.*;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.function.BiConsumer;

/**
 * RocksDB-backed Engine (drop-in for LogEngine). Compiled only with the `rocksdb` Maven profile (needs org.rocksdb:rocksdbjni).
 * NOTE: written against the RocksJava API but NOT compiled or run in the environment this repo was authored in (no network
 * to fetch rocksdbjni) -- run `mvn -Procksdb test` and the Chaos harness with ENGINE=rocksdb before relying on it.
 */
public final class RocksEngine implements Engine {
    static { RocksDB.loadLibrary(); }
    private final Options opts; private final RocksDB db; private final FlushOptions flush = new FlushOptions().setWaitForFlush(true);

    public RocksEngine(Path dir) throws RocksDBException {
        opts = new Options().setCreateIfMissing(true).setWriteBufferSize(64L << 20).setMaxWriteBufferNumber(3)
                .setCompressionType(CompressionType.LZ4_COMPRESSION).setTargetFileSizeBase(64L << 20);
        db = RocksDB.open(opts, dir.toString());
    }
    private static byte[] k(long key) { return ByteBuffer.allocate(8).putLong(key ^ Long.MIN_VALUE).array(); } // order-preserving for signed keys
    private static long unk(byte[] b) { return ByteBuffer.wrap(b).getLong() ^ Long.MIN_VALUE; }

    public void put(long key, byte[] v) { try { db.put(k(key), v); } catch (RocksDBException e) { throw new RuntimeException(e); } }
    public byte[] get(long key) { try { return db.get(k(key)); } catch (RocksDBException e) { throw new RuntimeException(e); } }
    public void delete(long key) { try { db.delete(k(key)); } catch (RocksDBException e) { throw new RuntimeException(e); } }
    public void scan(BiConsumer<Long, byte[]> fn) { try (RocksIterator it = db.newIterator()) { for (it.seekToFirst(); it.isValid(); it.next()) fn.accept(unk(it.key()), it.value()); } }
    public void clear() { try (RocksIterator it = db.newIterator()) { for (it.seekToFirst(); it.isValid(); it.next()) db.delete(it.key()); } catch (RocksDBException e) { throw new RuntimeException(e); } }
    public void sync() { try { db.flush(flush); db.flushWal(true); } catch (RocksDBException e) { throw new RuntimeException(e); } }
    public long approxBytes() { try { return db.getLongProperty("rocksdb.estimate-live-data-size"); } catch (RocksDBException e) { return 0; } }
    public void close() { flush.close(); db.close(); opts.close(); }
}
