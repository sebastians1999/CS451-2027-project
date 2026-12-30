package cs451;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.function.IntSupplier;

import cs451.lattice.LatticeAgreement;
import cs451.perfectlinks.LinkConfig;
import cs451.perfectlinks.PerfectLink;
import cs451.urb.UniformReliableBroadcast;

public class Main {

    // Submitted defaults; env vars WINDOW / TIMEOUT_MS override them for local tuning only.
    private static final int DEFAULT_WINDOW = 16;
    private static final int GC_INTERVAL_MS = 5000;

    private static volatile PerfectLink pl;
    private static volatile UniformReliableBroadcast urb;
    private static volatile LatticeAgreement la;
    private static volatile OutputLog log;

    private static void handleSignal() {
        //immediately stop network packet processing
        System.out.println("Immediately stopping network packet processing.");
        if (pl != null) {
            pl.stop();
        }
        if (urb != null) {
            urb.stop();
        }
        if (la != null) {
            la.stop();
        }

        //write/flush output file if necessary
        System.out.println("Writing output.");
        if (log != null) {
            log.close();
        }
    }

    private static void initSignalHandlers() { // triggered during SIGINT or SIGTERM
        Runtime.getRuntime().addShutdownHook(new Thread() {  // tells the JVM to run the given thread during an orderly shutdown 
            @Override //overwrites the run mehtod
            public void run() {
                handleSignal();
            }
        });
    }

    public static void main(String[] args) throws InterruptedException {
        Parser parser = new Parser(args);
        parser.parse();

        initSignalHandlers(); //registers shutdown hook

        // example
        long pid = ProcessHandle.current().pid();
        System.out.println("My PID: " + pid + "\n");
        System.out.println("From a new terminal type `kill -SIGINT " + pid + "` or `kill -SIGTERM " + pid + "` to stop processing packets\n");

        System.out.println("My ID: " + parser.myId() + "\n");
        System.out.println("List of resolved hosts is:");
        System.out.println("==========================");
        for (Host host: parser.hosts()) {
            System.out.println(host.getId());
            System.out.println("Human-readable IP: " + host.getIp());
            System.out.println("Human-readable Port: " + host.getPort());
            System.out.println();
        }
        System.out.println();

        System.out.println("Path to output:");
        System.out.println("===============");
        System.out.println(parser.output() + "\n");

        System.out.println("Path to config:");
        System.out.println("===============");
        System.out.println(parser.config() + "\n");

        System.out.println("Doing some initialization\n");

        int m;
        int receiverId = 0;
        boolean fifo;
        boolean lattice;
        try {
            int[] config = readConfig(parser.config());
            m = config[0];
            fifo = config.length == 1;
            lattice = config.length == 3;
            if (!fifo && !lattice) {
                receiverId = config[1];
            }
            LinkConfig linkConfig = new LinkConfig(
                    envOrDefault("WINDOW", DEFAULT_WINDOW),
                    envOrDefault("TIMEOUT_MS", () -> {
                        if (lattice) {
                            // More processes share the same CPU, so replies take longer.
                            return Math.max(100, 10 * parser.hosts().size());
                        }
                        // One host is the receiver; every other host sends.
                        int senders = parser.hosts().size() - 1;
                        return Math.max(4, (int) Math.round(1.2 * senders * 16 * 0.136));
                    }));
            System.out.println("Link config: " + linkConfig + "\n");
            log = new OutputLog(parser.output());
            if (fifo) {
                urb = new UniformReliableBroadcast(parser.myId(), parser.hosts(), linkConfig,
                        (origin, seq) -> log.delivered(origin, seq));
            } else if (lattice) {
                la = new LatticeAgreement(parser.myId(), parser.hosts(), config[2], linkConfig,
                        new OrderedDecisions(log));
                startMemoryCleanup();
            } else {
                pl = new PerfectLink(parser.myId(), parser.hosts(), linkConfig, (relayer, origin, seq, payload) -> {
                    log.delivered(origin, seq);
                    return true;
                });
            }
        } catch (IOException | RuntimeException e) {
            System.err.println("Initialization failed: " + e);
            System.exit(1);
            return;
        }

        System.out.println("Broadcasting and delivering messages...\n");

        if (fifo) {
            int seq = 0;
            while (seq < m) {
                seq++;
                log.sent(seq);
                urb.broadcast(seq, encodeInt(seq));
            }
        } else if (lattice) {
            try (ProposalReader proposals = new ProposalReader(parser.config())) {
                int slot = 0;
                Set<Integer> proposal;
                while (slot < m && (proposal = proposals.next()) != null) {
                    slot++;
                    la.propose(slot, proposal);
                }
            } catch (IOException e) {
                System.err.println("Reading proposals failed: " + e);
            }
        } else if (parser.myId() != receiverId) {
            int seq = 0;
            while (seq < m) {
                seq++;
                log.sent(seq);
                pl.send(receiverId, seq, encodeInt(seq));
            }
            // A full batch is sent inside send. This sends a shorter tail immediately.
            pl.flush(receiverId);
        }

        // After a process finishes broadcasting,
        // it waits forever for the delivery of messages.
        while (true) {
            // Sleep for 1 hour
            Thread.sleep(60 * 60 * 1000);
        }
    }

    // The JVM keeps memory it no longer needs, which starves the other processes on the same machine.
    // A full collection every few seconds gives it back.
    private static void startMemoryCleanup() {
        Thread cleaner = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(GC_INTERVAL_MS);
                } catch (InterruptedException e) {
                    return;
                }
                System.gc();
            }
        }, "memory-cleanup");
        cleaner.setDaemon(true);
        cleaner.start();
    }

    private static byte[] encodeInt(int value) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(value).array();
    }

    private static int envOrDefault(String name, int defaultValue) {
        String value = System.getenv(name);
        return value == null ? defaultValue : Integer.parseInt(value.trim());
    }

    private static int envOrDefault(String name, IntSupplier defaultValue) {
        String value = System.getenv(name);
        return value == null ? defaultValue.getAsInt() : Integer.parseInt(value.trim());
    }

    private static int[] readConfig(String path) throws IOException {
        try (BufferedReader reader = new BufferedReader(new FileReader(path))) {
            String line = reader.readLine();
            if (line == null) {
                throw new IOException("config is empty");
            }
            String[] parts = line.trim().split(" ");
            int[] config = new int[parts.length];
            for (int i = 0; i < parts.length; i++) {
                config[i] = (int) Math.min(Long.parseLong(parts[i]), Integer.MAX_VALUE);
            }
            return config;
        }
    }
}
// 20-30ms
