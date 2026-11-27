package rb.buffer;

public enum Strategy {
    UNIFORM, PRIORITIZED, RECENT;
    public static Strategy parse(String s) {
        if (s == null) return UNIFORM;
        return switch (s.toLowerCase()) { case "prioritized", "per" -> PRIORITIZED; case "recent", "fifo" -> RECENT; default -> UNIFORM; };
    }
}
