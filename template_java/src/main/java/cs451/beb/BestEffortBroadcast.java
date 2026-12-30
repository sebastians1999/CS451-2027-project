package cs451.beb;

import java.net.SocketException;
import java.util.List;

import cs451.Deliverer;
import cs451.Host;
import cs451.perfectlinks.LinkConfig;
import cs451.perfectlinks.Message;
import cs451.perfectlinks.PerfectLink;

public final class BestEffortBroadcast implements Deliverer {
    private final int myId;
    private final Deliverer upper;
    private final PerfectLink pl;

    public BestEffortBroadcast(int myId, List<Host> hosts, LinkConfig config, Deliverer upper)
            throws SocketException {
        this.myId = myId;
        this.upper = upper;
        this.pl = new PerfectLink(myId, hosts, config, this);
    }

    public Message broadcast(int seq, byte[] payload) {
        return broadcast(myId, seq, payload);
    }

    public Message broadcast(int origin, int seq, byte[] payload) {
        // Self is included: a send to our own id is a normal datagram.
        // No flush: the stubborn link batches up to 8, and its retransmit
        // thread sends anything still sitting in the batch.
        return pl.announce(origin, seq, payload);
    }

    public Message broadcastToOthers(int seq, byte[] payload) {
        return pl.announceToOthers(seq, payload);
    }

    public void send(int dest, int seq, byte[] payload) {
        pl.send(dest, seq, payload);
    }

    public void stop() {
        pl.stop();
    }

    @Override
    public boolean deliver(int relayer, int origin, int seq, byte[] payload) {
        return upper.deliver(relayer, origin, seq, payload);
    }
}
