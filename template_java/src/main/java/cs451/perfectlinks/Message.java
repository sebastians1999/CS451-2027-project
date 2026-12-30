package cs451.perfectlinks;

public final class Message {
    final int linkSeq;
    final int origin;
    final int seq;
    final byte[] payload;
    private volatile boolean cancelled = false;

    Message(int linkSeq, int origin, int seq, byte[] payload) {
        this.linkSeq = linkSeq;
        this.origin = origin;
        this.seq = seq;
        this.payload = payload;
    }

    // Only stops copies that still wait in a queue. Copies in the window already have a link seq and are sent as usual.
    public void cancel() {
        cancelled = true;
    }

    boolean isCancelled() {
        return cancelled;
    }
}
