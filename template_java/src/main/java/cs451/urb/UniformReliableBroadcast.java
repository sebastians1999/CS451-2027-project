package cs451.urb;

import java.net.SocketException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;

import cs451.Deliverer;
import cs451.Host;
import cs451.beb.BestEffortBroadcast;
import cs451.perfectlinks.LinkConfig;

public final class UniformReliableBroadcast implements Deliverer {
    private static final int MAX_WINDOW = 1024;
    private static final int MIN_WINDOW = 32;
    private static final int WINDOW_BUDGET = 16384;   // roughly n * window messages can be outstanding, so keep that product bounded

    private final int myId;
    private final int n;
    private final int window;
    private final FifoDeliverer upper;
    private final int[] base;
    private final List<HashMap<Integer, BitSet>> slots;
    private final BestEffortBroadcast beb;

    public UniformReliableBroadcast(int myId, List<Host> hosts, LinkConfig config, FifoDeliverer upper)
            throws SocketException {
        synchronized (this) {
            this.myId = myId;
            this.n = hosts.size();
            this.window = readWindow(n);
            this.upper = upper;
            this.base = new int[n + 1]; //next sequence to deliver for origin o
            this.slots = new ArrayList<>(n + 1); //list indexed by origin, holds the ids of processes that have relayed the message to us. Each entry is a map seq -> BitSet
            for (int id = 0; id <= n; id++) {
                slots.add(new HashMap<>());
            }
            for (int id = 1; id <= n; id++) { 
                base[id] = 1;
            }
            System.out.println("URB window: " + window);
            this.beb = new BestEffortBroadcast(myId, hosts, config, this);
        }
    }

    private static int readWindow(int n) {
        String raw = System.getenv("URB_WINDOW");
        if (raw == null || raw.trim().isEmpty()) {
            return Math.max(MIN_WINDOW, Math.min(MAX_WINDOW, WINDOW_BUDGET / n));
        }
        int value = Integer.parseInt(raw.trim());
        if (value < 1) {
            throw new IllegalArgumentException("URB_WINDOW must be >= 1, got " + value);
        }
        return value;
    }

    @Override
    public synchronized boolean deliver(int relayer, int origin, int seq, int payload) {
        int baseSeq = base[origin];
        if (seq < baseSeq) { //already delivered
            return true;
        }
        if (seq - baseSeq >= window) { //no room, reject and let the process retransmit later
            return false;
        }
        accept(relayer, origin, seq, payload);
        return true;
    }

    public synchronized void broadcast(int seq, int payload) throws InterruptedException {
        while (seq - base[myId] >= window) { //check moving window
            wait();
        }
        if (seq < base[myId]) {
            return;
        }
        accept(myId, myId, seq, payload);
    }

    private void accept(int relayer, int origin, int seq, int payload) {
        HashMap<Integer, BitSet> originSlots = slots.get(origin);
        BitSet acks = originSlots.get(seq);
        if (acks == null) {    //create a new bit set per sequence that we broadcast to keep track who ack the message
            acks = new BitSet();
            originSlots.put(seq, acks);
            acks.set(myId); //give own ack that we have seen the message
            beb.broadcast(origin, seq, payload);
        }
        acks.set(relayer); //acknowledge 
        deliverInOrder(origin);
    }

    private void deliverInOrder(int origin) {
        HashMap<Integer, BitSet> originSlots = slots.get(origin);
        boolean advanced = false;
        while (true) {
            BitSet acks = originSlots.get(base[origin]); //which sequence to deliver is next
            if (acks == null || !isMajority(acks)) { // if not majority yet do nothing
                break;
            }
            int seq = base[origin];
            originSlots.remove(seq); //remove seq from set (free up memory)
            base[origin]++;
            upper.deliver(origin, seq);
            advanced = true;
        }
        if (advanced) {
            notifyAll(); //wake thread up once a message got delivered(base moved on)
        }
    }

    private boolean isMajority(BitSet acks) {
        return acks.cardinality() * 2 > n;
    }

    public void stop() {
        beb.stop();
    }
}
