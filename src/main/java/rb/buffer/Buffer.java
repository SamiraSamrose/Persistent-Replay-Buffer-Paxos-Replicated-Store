package rb.buffer;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Async replay-buffer API. */
public interface Buffer extends AutoCloseable {
    CompletableFuture<Long> push(byte[] data, float priority);
    CompletableFuture<byte[]> get(long id);
    CompletableFuture<List<Item>> sample(int n, Strategy s);
    CompletableFuture<Boolean> delete(long id);
    long size();
    @Override void close();
}
