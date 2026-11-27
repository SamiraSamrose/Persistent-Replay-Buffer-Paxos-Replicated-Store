package rb.snap;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

public final class LocalSnapshotStore implements SnapshotStore {
    private final Path dir;
    public LocalSnapshotStore(Path dir) throws IOException { this.dir = dir; Files.createDirectories(dir); }

    static String name(long idx) { return String.format("snap-%020d.bin", idx); }
    static long parse(String n) { return Long.parseLong(n.substring(5, 25)); }

    public void save(long index, Path file) throws IOException {
        Path tmp = dir.resolve(name(index) + "." + System.nanoTime() + ".tmp");
        Files.copy(file, tmp, StandardCopyOption.REPLACE_EXISTING);
        Files.move(tmp, dir.resolve(name(index)), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private List<String> names() throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            return s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("snap-") && n.endsWith(".bin")).sorted().toList();
        }
    }

    public long fetchLatest(Path dest) throws IOException {
        List<String> ns = names();
        if (ns.isEmpty()) return -1;
        String last = ns.get(ns.size() - 1);
        Files.copy(dir.resolve(last), dest, StandardCopyOption.REPLACE_EXISTING);
        return parse(last);
    }

    public void prune(int keep) throws IOException {
        List<String> ns = names();
        for (int i = 0; i < ns.size() - keep; i++) Files.deleteIfExists(dir.resolve(ns.get(i)));
    }
}
