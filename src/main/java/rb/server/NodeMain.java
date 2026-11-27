package rb.server;

/**
 * Process entry point for one replica; configuration comes from the environment (see {@link NodeServer.Settings#fromEnv}
 * and docs/CONFIGURATION.md). An apply failure exits with status 70 so the orchestrator restarts the replica, which then recovers
 * from its engine checkpoint + Paxos log (crash-only design).
 */
public final class NodeMain {
    public static void main(String[] args) throws Exception {
        NodeServer.Settings settings;
        try { settings = NodeServer.Settings.fromEnv(System.getenv()); }
        catch (RuntimeException e) { Log.error("invalid_configuration", "err", e.getMessage()); System.exit(64); return; }
        NodeServer server = NodeServer.start(settings, () -> Runtime.getRuntime().halt(70));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> { Log.info("shutdown"); server.close(); }, "shutdown"));
        Thread.currentThread().join();
    }
}
