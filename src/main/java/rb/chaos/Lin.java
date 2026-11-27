package rb.chaos;

import java.util.*;

/**
 * Linearizability checker (Wing & Gong search with memoization) for the per-item register model of the replay buffer:
 *   PUSH(tag): absent -> present(tag);  GET -> tag | null;  DELETE -> true (was present) | false.
 * Items are independent (ids are unique), so each id's history is checked separately.
 * Indeterminate ops (timeouts) have ret = +inf and may be linearized anywhere after their invocation or never.
 */
public final class Lin {
    public static final int PUSH = 0, GET = 1, DEL = 2;
    public static final long ABSENT = -2, DELETED = -3;
    public record Op(int kind, long inv, long ret, long arg, long res, boolean indet) {}
    private record K(long mask, long state) {}

    public static boolean check(List<Op> ops) {
        ops = new ArrayList<>(ops);
        ops.sort(Comparator.comparingLong(Op::inv));
        if (ops.size() > 62) throw new IllegalArgumentException("too many ops for one id: " + ops.size());
        return dfs(ops, 0, ABSENT, new HashSet<>());
    }

    private static boolean dfs(List<Op> ops, long mask, long state, Set<K> seen) {
        int n = ops.size();
        long minRet = Long.MAX_VALUE; boolean any = false;
        for (int i = 0; i < n; i++) if ((mask >> i & 1) == 0 && !ops.get(i).indet()) { any = true; minRet = Math.min(minRet, ops.get(i).ret()); }
        if (!any) return true;
        if (!seen.add(new K(mask, state))) return false;
        for (int i = 0; i < n; i++) {
            if ((mask >> i & 1) != 0) continue;
            Op o = ops.get(i);
            if (o.inv() > minRet) continue; // some other op finished before this one started
            long ns = step(o, state);
            if (ns != Long.MIN_VALUE && dfs(ops, mask | 1L << i, ns, seen)) return true;
        }
        return false;
    }

    /** returns next state, or MIN_VALUE if the op's observed result is impossible in this state */
    private static long step(Op o, long s) {
        switch (o.kind()) {
            case PUSH: return s == ABSENT ? o.arg() : Long.MIN_VALUE;
            case GET:
                if (o.res() >= 0) return s == o.res() ? s : Long.MIN_VALUE;
                return (s == DELETED || s == ABSENT) ? s : Long.MIN_VALUE;
            default:
                boolean present = s >= 0;
                if (o.indet()) return present ? DELETED : s;
                if (o.res() == 1) return present ? DELETED : Long.MIN_VALUE;
                return present ? Long.MIN_VALUE : s;
        }
    }
}
