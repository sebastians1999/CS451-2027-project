package cs451.perfectlinks;

final class Message {
    final int linkSeq;
    final int origin;
    final int seq;
    final byte[] payload;

    Message(int linkSeq, int origin, int seq, byte[] payload) {
        this.linkSeq = linkSeq;
        this.origin = origin;
        this.seq = seq;
        this.payload = payload;
    }
}
