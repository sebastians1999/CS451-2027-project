package cs451.lattice;

import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

import cs451.beb.BestEffortBroadcast;

// synchronized: the receive thread handles proposals from others, but our own proposals also come from the main thread.
final class Acceptor {
    private final BestEffortBroadcast beb;
    private final ValueIndex index;
    private final Map<Integer, BitSet> acceptedValues = new HashMap<>();
    private final int myId;
    private final int[] decidedUpTo;   // per process: it has decided every slot up to this one
    private int deletedUpTo = 0;

    Acceptor(BestEffortBroadcast beb, ValueIndex index, int myId, int n) {
        this.beb = beb;
        this.index = index;
        this.myId = myId;
        this.decidedUpTo = new int[n + 1];
    }

    synchronized void onDecidedUpTo(int process, int slot) {
        if (slot <= decidedUpTo[process]) {
            return;
        }
        decidedUpTo[process] = slot;
        int decidedByAll = Integer.MAX_VALUE;
        for (int id = 1; id < decidedUpTo.length; id++) {
            decidedByAll = Math.min(decidedByAll, decidedUpTo[id]);
        }
        while (deletedUpTo < decidedByAll) {
            deletedUpTo++;
            acceptedValues.remove(deletedUpTo);
        }
    }

    // Our own proposal takes over everything we have accepted so far, so our own acceptor can always ack it.
    synchronized void acceptOwn(int slot, BitSet proposedValue) {
        BitSet acceptedValue = acceptedValues.computeIfAbsent(slot, s -> index.emptySet());
        proposedValue.or(acceptedValue);
        acceptedValue.or(proposedValue);
    }

    synchronized void onProposal(int proposer, int slot, int proposalNumber, BitSet proposedValue) {
        if (slot <= deletedUpTo) {   // late copy: the proposer has already decided this slot
            return;
        }
        BitSet acceptedValue = acceptedValues.computeIfAbsent(slot, s -> index.emptySet());
        BitSet missing = (BitSet) acceptedValue.clone();
        missing.andNot(proposedValue);
        acceptedValue.or(proposedValue);
        if (missing.isEmpty()) {
            reply(proposer, slot, LatticeMessage.ack(decidedUpTo[myId], proposalNumber));
        } else {
            reply(proposer, slot, LatticeMessage.nack(decidedUpTo[myId], proposalNumber, missing));
        }
    }

    private void reply(int proposer, int slot, LatticeMessage message) {
        beb.send(proposer, slot, message.encode(index));
    }
}
