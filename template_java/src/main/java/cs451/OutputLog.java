package cs451;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Set;

// one per process. All methods are synchronized so a line is always appended whole,
// and the shutdown hook's close() can never write half a line or interleave with an append.
final class OutputLog {
    private static final int BUFFER_SIZE = 1 << 16;
    private static final int MAX_LINE = 2 + 10 + 1 + 10 + 1;   // "d " + src + ' ' + seq + '\n'
    private static final int MAX_VALUE = 10 + 1;               // digits + separator

    private final OutputStream out;
    private final byte[] buffer = new byte[BUFFER_SIZE];
    private int length = 0;
    private boolean closed = false;

    OutputLog(String path) throws IOException {
        this.out = new FileOutputStream(path);
    }

    // call before the message goes on the wire, so a crash never leaves a "d" without its "b".
    synchronized void sent(int seq) {
        if (closed) {
            return;
        }
        makeRoom(MAX_LINE);
        buffer[length++] = 'b';
        buffer[length++] = ' ';
        putInt(seq);
        buffer[length++] = '\n';
    }

    synchronized void delivered(int src, int seq) {
        if (closed) {
            return;
        }
        makeRoom(MAX_LINE);
        buffer[length++] = 'd';
        buffer[length++] = ' ';
        putInt(src);
        buffer[length++] = ' ';
        putInt(seq);
        buffer[length++] = '\n';
    }

    synchronized void decided(Set<Integer> decision) {
        if (closed) {
            return;
        }
        makeRoom(decision.size() * MAX_VALUE);
        for (int value : decision) {
            putInt(value);
            buffer[length++] = ' ';
        }
        buffer[length - 1] = '\n';
    }

    // after this, sent(), delivered() and decided() are ignored: events after shutdown must not be logged.
    synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            writeBuffer();
            out.close();
        } catch (IOException e) {
            System.err.println("Writing output failed: " + e);
        }
    }

    private void makeRoom(int needed) {
        if (BUFFER_SIZE - length >= needed) {
            return;
        }
        try {
            writeBuffer();
        } catch (IOException e) {
            System.err.println("Writing output failed: " + e);
            length = 0;
        }
    }

    // Ids and sequence numbers are positive.
    private void putInt(int value) {
        int digits = 1;
        for (int rest = value; rest >= 10; rest /= 10) {
            digits++;
        }
        for (int i = length + digits - 1; i >= length; i--) {
            buffer[i] = (byte) ('0' + value % 10);
            value /= 10;
        }
        length += digits;
    }

    private void writeBuffer() throws IOException {
        out.write(buffer, 0, length);
        length = 0;
    }
}
