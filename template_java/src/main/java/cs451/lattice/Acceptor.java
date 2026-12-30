package cs451.lattice;

import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

import cs451.beb.BestEffortBroadcast;

final class Acceptor {
    private final BestEffortBroadcast beb;
    private final ValueIndex index;
    private final Map<Integer, BitSet> acceptedValues = new HashMap<>();

    Acceptor(BestEffortBroadcast beb, ValueIndex index) {
        this.beb = beb;
        this.index = index;
    }

    void onProposal(int proposer, int slot, int proposalNumber, BitSet proposedValue) {
        BitSet acceptedValue = acceptedValues.computeIfAbsent(slot, s -> index.emptySet());
        BitSet missing = (BitSet) acceptedValue.clone();
        missing.andNot(proposedValue);
        acceptedValue.or(proposedValue);
        if (missing.isEmpty()) {
            reply(proposer, slot, LatticeMessage.ack(proposalNumber));
        } else {
            reply(proposer, slot, LatticeMessage.nack(proposalNumber, missing));
        }
    }

    private void reply(int proposer, int slot, LatticeMessage message) {
        beb.send(proposer, slot, message.encode(index));
    }
}
