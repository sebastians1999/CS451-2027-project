package cs451.lattice;

import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

// Numbers every distinct value in the order this process first sees it, so a set fits in ds bits.
// The numbering is private: other processes see the values in a different order, so real values go on the wire.
// synchronized: the main thread (propose) and the receive thread (decode) both add new values.
final class ValueIndex {
    private final int distinctValues;
    private final Map<Integer, Integer> indexOf = new HashMap<>();
    private final int[] valueAt;

    ValueIndex(int distinctValues) {
        this.distinctValues = distinctValues;
        this.valueAt = new int[distinctValues];
    }

    BitSet emptySet() {
        return new BitSet(distinctValues);
    }

    synchronized BitSet toBits(Set<Integer> values) {
        BitSet bits = emptySet();
        for (int value : values) {
            bits.set(index(value));
        }
        return bits;
    }

    synchronized int[] toValues(BitSet bits) {
        int[] values = new int[bits.cardinality()];
        int count = 0;
        for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
            values[count++] = valueAt[i];
        }
        return values;
    }

    synchronized void write(BitSet bits, ByteBuffer out) {
        for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
            out.putInt(valueAt[i]);
        }
    }

    synchronized BitSet read(ByteBuffer in) {
        BitSet bits = emptySet();
        while (in.hasRemaining()) {
            bits.set(index(in.getInt()));
        }
        return bits;
    }

    private int index(int value) {
        Integer known = indexOf.get(value);
        if (known != null) {
            return known;
        }
        int next = indexOf.size();
        valueAt[next] = value;
        indexOf.put(value, next);
        return next;
    }
}
