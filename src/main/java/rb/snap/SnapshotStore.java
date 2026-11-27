package rb.snap;

import java.io.IOException;
import java.nio.file.Path;

/** Durable, shared home for state-machine snapshots (local dir, or HDFS via WebHDFS). */
public interface SnapshotStore {
    void save(long index, Path file) throws IOException;
    /** Download the newest snapshot to dest; returns its index or -1 if none exist. */
    long fetchLatest(Path dest) throws IOException;
    void prune(int keep) throws IOException;
}
