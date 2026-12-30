package cs451.lattice;

import java.util.BitSet;
import java.util.Set;
import java.util.TreeMap;

import cs451.beb.BestEffortBroadcast;
import cs451.perfectlinks.Message;

// synchronized: the main thread (propose) and the receive thread (onAck, onNack) share the active map,
// so only one of them may use it at a time. wait() and notifyAll() also require holding this lock.
final class Proposer {
    private static final int MAX_ACTIVE_SLOTS = 32;

    private static final class Proposal {
        final BitSet proposedValue;
        int proposalNumber = 0;
        int ackCount = 0;
        int nackCount = 0;
        Message broadcast = null;

        Proposal(BitSet initialValue) {
            this.proposedValue = initialValue;
        }

        void cancelBroadcast() {
            if (broadcast != null) {
                broadcast.cancel();
            }
        }
    }

    private final BestEffortBroadcast beb;
    private final Acceptor acceptor;
    private final ValueIndex index;
    private final int majority;
    private final int distinctValues;
    private final DecisionListener listener;
    private final TreeMap<Integer, Proposal> active = new TreeMap<>();
    private int lastProposedSlot = 0;
    private volatile int decidedUpTo = 0;   // no gaps: every slot up to this one is decided

    Proposer(BestEffortBroadcast beb, Acceptor acceptor, ValueIndex index, int n, int distinctValues,
            DecisionListener listener) {
        this.beb = beb;
        this.acceptor = acceptor;
        this.index = index;
        this.majority = n / 2 + 1;
        this.distinctValues = distinctValues;
        this.listener = listener;
    }

    synchronized void propose(int slot, Set<Integer> initialValue) throws InterruptedException {
        while (active.size() >= MAX_ACTIVE_SLOTS) {
            wait();
        }
        Proposal proposal = new Proposal(index.toBits(initialValue));
        active.put(slot, proposal);
        lastProposedSlot = slot;
        if (hasAllValues(proposal)) {      //as soon as we reach the # of distinct values we can stop (set cannot grow bigger)
            decide(slot, proposal);
        } else {
            broadcastProposal(slot, proposal);
        }
    }

    synchronized void onAck(int slot, int proposalNumber) {
        Proposal proposal = active.get(slot);
        if (proposal == null || proposalNumber != proposal.proposalNumber) {
            return;
        }
        proposal.ackCount++;
        retryOrDecide(slot, proposal);
    }

    synchronized void onNack(int slot, int proposalNumber, BitSet missing) {
        Proposal proposal = active.get(slot);
        if (proposal == null || proposalNumber != proposal.proposalNumber) {
            return;
        }
        proposal.proposedValue.or(missing);
        proposal.nackCount++;
        retryOrDecide(slot, proposal);
    }

    int decidedUpTo() {
        return decidedUpTo;
    }

    private void retryOrDecide(int slot, Proposal proposal) {
        if (hasAllValues(proposal)) {
            decide(slot, proposal);
        } else if (proposal.nackCount > 0 && proposal.ackCount + proposal.nackCount >= majority) {
            broadcastProposal(slot, proposal);          //retry with a bigger set
        } else if (proposal.ackCount >= majority) {
            decide(slot, proposal);
        }
    }

    private boolean hasAllValues(Proposal proposal) {
        return proposal.proposedValue.cardinality() == distinctValues;
    }

    private void decide(int slot, Proposal proposal) {
        active.remove(slot);
        proposal.cancelBroadcast();
        decidedUpTo = active.isEmpty() ? lastProposedSlot : active.firstKey() - 1;
        notifyAll(); //wakes up main thread again (only 32 slots at a time)
        listener.decide(slot, index.toValues(proposal.proposedValue)); //report results up (goes into main)
    }

    private void broadcastProposal(int slot, Proposal proposal) {
        proposal.cancelBroadcast();
        proposal.proposalNumber++;
        proposal.nackCount = 0;
        acceptor.acceptOwn(slot, proposal.proposedValue);
        proposal.ackCount = 1;      //our own acceptor
        if (hasAllValues(proposal) || proposal.ackCount >= majority) {
            decide(slot, proposal);
            return;
        }
        proposal.broadcast = beb.broadcastToOthers(slot,
                LatticeMessage.proposal(decidedUpTo, proposal.proposalNumber, proposal.proposedValue).encode(index));
    }
}
