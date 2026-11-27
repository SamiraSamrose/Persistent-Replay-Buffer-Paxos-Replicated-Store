package rb.paxos;

import java.io.IOException;

public interface Transport {
    /** Blocking RPC; throws IOException if the peer is unreachable or the call times out. */
    Msg call(int to, Msg m) throws IOException;
}
