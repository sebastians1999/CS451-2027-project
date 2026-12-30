package cs451.perfectlinks;

import java.net.SocketException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

import cs451.Host;

final class StubbornLink implements PacketHandler {
    private static final int MIN_CLEANUP_SIZE = 256;
    private static final int FLUSH_MS = 2;       // a packet that is not full waits at most this long for more messages

    private final long timeoutMs;
    private final PerfectLink upper;
    private final ConcurrentHashMap<Integer, Message>[] pending; // keyed by link seq, so a relay cannot collide with our own seq
    private final List<Message>[] batch;
    private final ArrayDeque<Message>[] queue;   // shared templates with linkSeq 0; the link seq is stamped when a message enters the window
    private final int[] cleanupSize;             // queue length at which cancelled messages are removed, guarded by lock[dest]
    private final int[] nextLinkSeq;             // per destination, guarded by lock[dest]; first value handed out is 1
    private final Object[] lock;
    private final Semaphore[] window;                //array otherwise a dead process (receiver) could take up all the slots, Semaphore for threadsafety
    private final Transport transport;
    private final Thread retransmitter;
    private volatile boolean running = true;

    @SuppressWarnings("unchecked")
    StubbornLink(int myId, List<Host> hosts, LinkConfig config, PerfectLink upper) throws SocketException {
        int numHosts = hosts.size();
        this.timeoutMs = config.timeoutMs;
        this.upper = upper;
        this.pending = new ConcurrentHashMap[numHosts + 1];
        this.batch = new ArrayList[numHosts + 1];
        this.queue = new ArrayDeque[numHosts + 1];
        this.cleanupSize = new int[numHosts + 1];
        this.nextLinkSeq = new int[numHosts + 1];
        this.lock = new Object[numHosts + 1];
        this.window = new Semaphore[numHosts + 1];

        for (int id = 1; id <= numHosts; id++) {
            pending[id] = new ConcurrentHashMap<>();
            batch[id] = new ArrayList<>(Transport.MAX_BATCH);
            queue[id] = new ArrayDeque<>();
            cleanupSize[id] = MIN_CLEANUP_SIZE;
            lock[id] = new Object();
            window[id] = new Semaphore(config.window);   //for memory safety
        }

        this.transport = new UdpTransport(myId, hosts, this);

        this.retransmitter = new Thread(this::retransmitLoop, "retransmit");
        retransmitter.start();
        // Last: once receiving starts, onData/onAck can run and need every field above.
        transport.start();
    }

    void send(int dest, int origin, int seq, byte[] payload) {
        enqueue(dest, new Message(0, origin, seq, payload));
    }

    // One template is shared by every destination's queue instead of one copy per destination.
    // skip: this destination gets no copy, 0 for none.
    Message announce(int origin, int seq, byte[] payload, int skip) {
        Message template = new Message(0, origin, seq, payload);
        for (int dest = 1; dest < lock.length; dest++) {
            if (dest != skip) {
                enqueue(dest, template);
            }
        }
        return template;
    }

    private void enqueue(int dest, Message message) {
        if (message.payload.length > Transport.MAX_PAYLOAD) {
            throw new IllegalArgumentException("payload of " + message.payload.length + " bytes exceeds " + Transport.MAX_PAYLOAD);
        }
        synchronized (lock[dest]) {
            ArrayDeque<Message> waiting = queue[dest];
            if (waiting.isEmpty() && window[dest].tryAcquire()) {
                admit(dest, message);
            } else {
                waiting.addLast(message);
                if (waiting.size() >= cleanupSize[dest]) {
                    waiting.removeIf(Message::isCancelled);
                    cleanupSize[dest] = Math.max(MIN_CLEANUP_SIZE, 2 * waiting.size());
                }
                drain(dest);
            }
        }
    }

    void flush(int dest) {
        synchronized (lock[dest]) {
            flushUnlocked(dest);
        }
    }

    private void admit(int dest, Message template) {
        Message message = new Message(++nextLinkSeq[dest], template.origin, template.seq, template.payload);
        pending[dest].put(message.linkSeq, message);
        batch[dest].add(message);
        if (batch[dest].size() == Transport.MAX_BATCH) {
            flushUnlocked(dest);
        }
    }

    private void drain(int dest) {
        ArrayDeque<Message> waiting = queue[dest];
        while (!waiting.isEmpty()) {
            if (waiting.peekFirst().isCancelled()) {
                waiting.removeFirst();
            } else if (window[dest].tryAcquire()) {
                admit(dest, waiting.removeFirst());
            } else {
                break;
            }
        }
    }

    private void flushUnlocked(int dest) {
        List<Message> buf = batch[dest];
        if (buf.isEmpty()) {
            return;
        }
        transport.sendData(dest, buf);
        buf.clear();
    }

    @Override
    public void onData(int src, List<Message> received) {
        int[] linkSeqs = new int[received.size()];
        int accepted = 0;
        for (int i = 0; i < received.size(); i++) {
            Message message = received.get(i);
            if (upper.deliver(src, message.linkSeq, message.origin, message.seq, message.payload)) {
                linkSeqs[accepted++] = message.linkSeq;
            }
        }
        // No ACK at all when every message was refused: the sender must keep retransmitting.
        if (accepted == 0) {
            return;
        }
        if (accepted < linkSeqs.length) {
            int[] exact = new int[accepted];
            System.arraycopy(linkSeqs, 0, exact, 0, accepted);
            linkSeqs = exact;
        }
        transport.sendAck(src, linkSeqs);
    }

    @Override
    public void onAck(int src, int[] linkSeqs) {
        for (int linkSeq : linkSeqs) {
            if (pending[src].remove(linkSeq) != null) { // removes it AND checks it was there, if already have been removed it will return null
                window[src].release();
            }
        }
        synchronized (lock[src]) {
            drain(src);
        }
    }

    private void retransmitLoop() {
        long timeoutNanos = timeoutMs * 1_000_000;
        long lastResend = System.nanoTime();
        while (running) {
            try {
                Thread.sleep(Math.min(FLUSH_MS, timeoutMs));
            } catch (InterruptedException e) {
                return;
            }
            for (int dest = 1; dest < pending.length; dest++) {
                flush(dest);
            }
            if (System.nanoTime() - lastResend >= timeoutNanos) {
                resendPending();
                lastResend = System.nanoTime();
            }
        }
    }

    private void resendPending() {
        List<Message> chunk = new ArrayList<>(Transport.MAX_BATCH);
        for (int dest = 1; dest < pending.length; dest++) {
            for (Message message : pending[dest].values()) {
                chunk.add(message);
                if (chunk.size() == Transport.MAX_BATCH) {
                    transport.sendData(dest, chunk);
                    chunk.clear();
                }
            }
            if (!chunk.isEmpty()) {
                transport.sendData(dest, chunk);
                chunk.clear();
            }
        }
    }

    void stop() {
        running = false;
        transport.close();
        retransmitter.interrupt();
    }
}
