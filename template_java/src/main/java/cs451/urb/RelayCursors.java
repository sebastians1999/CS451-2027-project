package cs451.urb;

import java.util.concurrent.atomic.AtomicIntegerArray;

import cs451.beb.BestEffortBroadcast;
import cs451.perfectlinks.PermitListener;

/*
 * Why this class exists: the postman and the mailboxes.
 *
 * We are a postman with letters for every house (destination). Each house has
 * a mailbox (the window of 16 in StubbornLink) that holds a limited number of
 * unopened letters. If house 3 is dead, its mailbox fills up and never empties.
 *
 * The old way (a blocking send in a loop) was a postman who waits at house 3's
 * door until there is room. Houses 4 and 5 never get their letters, and no new
 * round of letters ever starts.
 *
 * The way here: when a mailbox is full, the postman does NOT wait. He writes
 * "house 3 is next at letter 17" on his list (nextToSend) and walks on to the
 * other houses. When house 3 opens a letter (an ack frees a permit), a note is
 * left for him (permitFreed sets dirty[dest]), and on his next round
 * (drainDirty) he goes back to house 3 and carries on at letter 17.
 *
 * Why a list of numbers and not a pile of letters (a buffer): the letters are
 * consecutive per author and the payload can be regenerated from the seq, so
 * one int per (destination, author) is enough. A dead house costs no memory,
 * whereas a queue would grow without limit (m can be MAX_INT).
 *
 * "origin" is the author of a message, not the process we send to. In URB we
 * also relay other authors' messages, so each destination needs one cursor per
 * author. "dest" is the house we are delivering to.
 *
 * Within one destination the authors are served in a circle, and the circle
 * start moves on, so with a window smaller than the number of authors no
 * author with a low id can use up the whole mailbox.
 *
 * Only one owner thread may call announce, drain and drainDirty (the link's
 * batch list has no lock). permitFreed runs on the receive thread and only
 * sets a flag.
 */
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
