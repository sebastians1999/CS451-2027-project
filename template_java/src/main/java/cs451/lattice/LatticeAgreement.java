package cs451.lattice;

import java.net.SocketException;
import java.util.List;
import java.util.Set;

import cs451.Deliverer;
import cs451.Host;
import cs451.beb.BestEffortBroadcast;
import cs451.perfectlinks.LinkConfig;

public final class LatticeAgreement implements Deliverer {
    private final int myId;
    private final ValueIndex index;
    private final BestEffortBroadcast beb;
    private final Acceptor acceptor;
    private final Proposer proposer;
    private volatile boolean ready = false;

    public LatticeAgreement(int myId, List<Host> hosts, int distinctValues, LinkConfig config,
            DecisionListener listener) throws SocketException {
        this.myId = myId;
        this.index = new ValueIndex(distinctValues);
        this.beb = new BestEffortBroadcast(myId, hosts, config, this);
        this.acceptor = new Acceptor(beb, index, myId, hosts.size());
        this.proposer = new Proposer(beb, acceptor, index, hosts.size(), distinctValues, listener);
        this.ready = true;
    }

    public void propose(int slot, Set<Integer> proposal) throws InterruptedException {
        proposer.propose(slot, proposal);
    }

    @Override
    public boolean deliver(int sender, int origin, int slot, byte[] payload) {
        if (!ready) {
            return false;
        }
        LatticeMessage message = LatticeMessage.decode(payload, index);
        acceptor.onDecidedUpTo(myId, proposer.decidedUpTo());
        acceptor.onDecidedUpTo(sender, message.decidedUpTo);
        switch (message.kind) {
            case LatticeMessage.PROPOSAL:
                acceptor.onProposal(sender, slot, message.proposalNumber, message.values);
                break;
            case LatticeMessage.ACK:
                proposer.onAck(slot, message.proposalNumber);
                break;
            case LatticeMessage.NACK:
                proposer.onNack(slot, message.proposalNumber, message.values);
                break;
        }
        return true;
    }

    public void stop() {
        beb.stop();
    }
}
