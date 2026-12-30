package cs451.perfectlinks;

import java.util.List;

interface Transport {
    int MAX_BATCH = 8;
    int MAX_PAYLOAD = 4096;

    void sendData(int dest, List<Message> batch);

    void sendAck(int dest, int[] linkSeqs);

    void start();

    void close();
}
