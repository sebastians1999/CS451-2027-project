package cs451;

import java.util.HashMap;
import java.util.Map;

import cs451.lattice.DecisionListener;

final class OrderedDecisions implements DecisionListener {
    private final OutputLog log;
    private final Map<Integer, int[]> waiting = new HashMap<>();
    private int nextSlot = 1;

    OrderedDecisions(OutputLog log) {
        this.log = log;
    }

    @Override
    public void decide(int slot, int[] decision) {
        waiting.put(slot, decision);
        while (waiting.containsKey(nextSlot)) {
            log.decided(waiting.remove(nextSlot));
            nextSlot++;
        }
    }
}
