package cs451.lattice;

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.Set;

final class LatticeMessage {
    static final byte PROPOSAL = 0;
    static final byte ACK = 1;
    static final byte NACK = 2;
    private static final int HEADER_SIZE = 5;

    final byte kind;
    final int proposalNumber;
    final Set<Integer> values;

    private LatticeMessage(byte kind, int proposalNumber, Set<Integer> values) {
        this.kind = kind;
        this.proposalNumber = proposalNumber;
        this.values = values;
    }

    static LatticeMessage proposal(int proposalNumber, Set<Integer> values) {
        return new LatticeMessage(PROPOSAL, proposalNumber, values);
    }

    static LatticeMessage ack(int proposalNumber) {
        return new LatticeMessage(ACK, proposalNumber, Set.of());
    }

    static LatticeMessage nack(int proposalNumber, Set<Integer> values) {
        return new LatticeMessage(NACK, proposalNumber, values);
    }

    byte[] encode() {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + values.size() * Integer.BYTES);
        buf.put(kind).putInt(proposalNumber);
        for (int value : values) {
            buf.putInt(value);
        }
        return buf.array();
    }

    static LatticeMessage decode(byte[] payload) {
        ByteBuffer buf = ByteBuffer.wrap(payload);
        byte kind = buf.get();
        int proposalNumber = buf.getInt();
        Set<Integer> values = new HashSet<>();
        while (buf.hasRemaining()) {
            values.add(buf.getInt());
        }
        return new LatticeMessage(kind, proposalNumber, values);
    }
}
