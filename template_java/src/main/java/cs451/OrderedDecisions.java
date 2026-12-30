package cs451;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import cs451.lattice.DecisionListener;

final class OrderedDecisions implements DecisionListener {
    private final OutputLog log;
    private final Map<Integer, Set<Integer>> waiting = new HashMap<>();
    private int nextSlot = 1;

    OrderedDecisions(OutputLog log) {
        this.log = log;
    }

    @Override
    public void decide(int slot, Set<Integer> decision) {
        waiting.put(slot, decision);
        while (waiting.containsKey(nextSlot)) {
            log.decided(waiting.remove(nextSlot));
            nextSlot++;
        }
    }
}
