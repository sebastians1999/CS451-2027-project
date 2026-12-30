package cs451.lattice;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import cs451.beb.BestEffortBroadcast;

final class Acceptor {
    private final BestEffortBroadcast beb;
    private final Map<Integer, Set<Integer>> acceptedValues = new HashMap<>(); 
    //TODO: staying very close to pseudo-code here with HashMap. Might implement something more efficient later.
    
    Acceptor(BestEffortBroadcast beb) {
        this.beb = beb;
    }

    void onProposal(int proposer, int slot, int proposalNumber, Set<Integer> proposedValue) {
        Set<Integer> acceptedValue = acceptedValues.computeIfAbsent(slot, s -> new HashSet<>());
        if (proposedValue.containsAll(acceptedValue)) {
            acceptedValue.addAll(proposedValue);
            reply(proposer, slot, LatticeMessage.ack(proposalNumber));
        } else {
            acceptedValue.addAll(proposedValue);
            reply(proposer, slot, LatticeMessage.nack(proposalNumber, acceptedValue));
        }
    }

    private void reply(int proposer, int slot, LatticeMessage message) {
        beb.send(proposer, slot, message.encode());
    }
}
