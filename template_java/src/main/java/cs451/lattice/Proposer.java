package cs451.lattice;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import cs451.beb.BestEffortBroadcast;

// synchronized: the main thread (propose) and the receive thread (onAck, onNack) share the active map,
// so only one of them may use it at a time. wait() and notifyAll() also require holding this lock.
final class Proposer {
    private static final int MAX_ACTIVE_SLOTS = 64;

    private static final class Proposal {
        final Set<Integer> proposedValue;
        int proposalNumber = 0;
        int ackCount = 0;
        int nackCount = 0;

        Proposal(Set<Integer> initialValue) {
            this.proposedValue = new HashSet<>(initialValue);
        }
    }

    private final BestEffortBroadcast beb;
    private final int majority;
    private final int distinctValues;
    private final DecisionListener listener;
    private final Map<Integer, Proposal> active = new HashMap<>();

    Proposer(BestEffortBroadcast beb, int n, int distinctValues, DecisionListener listener) {
        this.beb = beb;
        this.majority = n / 2 + 1;
        this.distinctValues = distinctValues;
        this.listener = listener;
    }

    synchronized void propose(int slot, Set<Integer> initialValue) throws InterruptedException {
        while (active.size() >= MAX_ACTIVE_SLOTS) {
            wait();
        }
        Proposal proposal = new Proposal(initialValue);
        active.put(slot, proposal);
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

    synchronized void onNack(int slot, int proposalNumber, Set<Integer> acceptedValue) {
        Proposal proposal = active.get(slot);
        if (proposal == null || proposalNumber != proposal.proposalNumber) {
            return;
        }
        proposal.proposedValue.addAll(acceptedValue);
        proposal.nackCount++;
        retryOrDecide(slot, proposal);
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
        return proposal.proposedValue.size() == distinctValues;
    }

    private void decide(int slot, Proposal proposal) {
        active.remove(slot);
        notifyAll(); //wakes up main thread again (only 64 slots at a time)
        listener.decide(slot, proposal.proposedValue); //report results up (goes into main)
    }

    private void broadcastProposal(int slot, Proposal proposal) {
        proposal.proposalNumber++;
        proposal.ackCount = 0;
        proposal.nackCount = 0;
        beb.broadcast(slot, LatticeMessage.proposal(proposal.proposalNumber, proposal.proposedValue).encode());
    }
}
