package cs451.urb;

import java.util.concurrent.atomic.AtomicIntegerArray;

import cs451.beb.BestEffortBroadcast;
import cs451.perfectlinks.PermitListener;

final class RelayCursors implements PermitListener {
    private final int numHosts;
    private final BestEffortBroadcast beb;
    private final int[][] nextToSend;
    private final int[] availableUpTo;
    private final int[] roundRobinOrigin;
    private final AtomicIntegerArray dirty;

    RelayCursors(int numHosts, BestEffortBroadcast beb) {
        this.numHosts = numHosts;
        this.beb = beb;
        this.nextToSend = new int[numHosts + 1][numHosts + 1];
        this.availableUpTo = new int[numHosts + 1];
        this.roundRobinOrigin = new int[numHosts + 1];
        this.dirty = new AtomicIntegerArray(numHosts + 1);
        for (int dest = 1; dest <= numHosts; dest++) {
            roundRobinOrigin[dest] = 1;
            for (int origin = 1; origin <= numHosts; origin++) {
                nextToSend[dest][origin] = 1;
            }
        }
        beb.setPermitListener(this);
    }

    void announce(int origin, int seq) {
        if (origin < 1 || origin > numHosts) {
            throw new IllegalArgumentException("origin out of range: " + origin);
        }
        int expected = availableUpTo[origin] + 1;
        if (seq != expected) {
            throw new IllegalArgumentException(
                    "origin " + origin + " announced seq " + seq + ", expected " + expected);
        }
        availableUpTo[origin] = seq;
    }

    void drain() {
        for (int dest = 1; dest <= numHosts; dest++) {
            serve(dest);
        }
    }

    void drainDirty() {
        for (int dest = 1; dest <= numHosts; dest++) {
            if (dirty.compareAndSet(dest, 1, 0)) {
                serve(dest);
            }
        }
    }

    @Override
    public void permitFreed(int dest) {
        dirty.set(dest, 1);
    }

    private static int payloadFor(int seq) {
        return seq;
    }

    private void serve(int dest) {
        int start = roundRobinOrigin[dest];
        while (true) {
            boolean sentAny = false;
            for (int step = 0; step < numHosts; step++) {
                int origin = (start + step - 1) % numHosts + 1;
                int seq = nextToSend[dest][origin];
                if (seq > availableUpTo[origin]) {
                    continue;
                }
                if (!beb.trySend(dest, origin, seq, payloadFor(seq))) {
                    roundRobinOrigin[dest] = nextOrigin(start);
                    return;
                }
                nextToSend[dest][origin] = seq + 1;
                sentAny = true;
            }
            if (!sentAny) {
                roundRobinOrigin[dest] = start;
                return;
            }
            start = nextOrigin(start);
        }
    }

    private int nextOrigin(int origin) {
        return origin == numHosts ? 1 : origin + 1;
    }
}
