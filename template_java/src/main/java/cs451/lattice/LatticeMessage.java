package cs451.lattice;

import java.nio.ByteBuffer;
import java.util.BitSet;

final class LatticeMessage {
    static final byte PROPOSAL = 0;
    static final byte ACK = 1;
    static final byte NACK = 2;
    private static final int HEADER_SIZE = 9;

    final byte kind;
    final int decidedUpTo;
    final int proposalNumber;
    final BitSet values;

    private LatticeMessage(byte kind, int decidedUpTo, int proposalNumber, BitSet values) {
        this.kind = kind;
        this.decidedUpTo = decidedUpTo;
        this.proposalNumber = proposalNumber;
        this.values = values;
    }

    static LatticeMessage proposal(int decidedUpTo, int proposalNumber, BitSet values) {
        return new LatticeMessage(PROPOSAL, decidedUpTo, proposalNumber, values);
    }

    static LatticeMessage ack(int decidedUpTo, int proposalNumber) {
        return new LatticeMessage(ACK, decidedUpTo, proposalNumber, new BitSet(0));
    }

    static LatticeMessage nack(int decidedUpTo, int proposalNumber, BitSet values) {
        return new LatticeMessage(NACK, decidedUpTo, proposalNumber, values);
    }

    byte[] encode(ValueIndex index) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + values.cardinality() * Integer.BYTES);
        buf.put(kind).putInt(decidedUpTo).putInt(proposalNumber);
        index.write(values, buf);
        return buf.array();
    }

    static LatticeMessage decode(byte[] payload, ValueIndex index) {
        ByteBuffer buf = ByteBuffer.wrap(payload);
        byte kind = buf.get();
        int decidedUpTo = buf.getInt();
        int proposalNumber = buf.getInt();
        return new LatticeMessage(kind, decidedUpTo, proposalNumber, index.read(buf));
    }
}
