package rb.store;

import java.nio.file.Path;

/** Engine factory: ENGINE=log (default, pure Java) | rocksdb (requires the optional rocksdbjni build, see pom.xml profile `rocksdb`). */
public final class Engines {
    private Engines() { }

    public static Engine open(String kind, Path dataDir) {
        switch (kind == null ? "log" : kind.toLowerCase()) {
            case "log":
                return new LogEngine(dataDir.resolve("engine"), false, 64L << 20);
            case "rocksdb":
                try {
                    Class<?> c = Class.forName("rb.store.RocksEngine");
                    return (Engine) c.getConstructor(Path.class).newInstance(dataDir.resolve("rocks"));
                } catch (ClassNotFoundException e) {
                    throw new IllegalStateException("ENGINE=rocksdb requires building with the `rocksdb` profile (mvn -Procksdb package) so that org.rocksdb:rocksdbjni and rb.store.RocksEngine are on the classpath");
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException("failed to open RocksDB engine: " + (e.getCause() != null ? e.getCause() : e), e);
                }
            default:
                throw new IllegalArgumentException("unknown ENGINE '" + kind + "' (expected log|rocksdb)");
        }
    }
}
